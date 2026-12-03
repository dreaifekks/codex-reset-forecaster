import assert from "node:assert/strict";
import { execFile } from "node:child_process";
import crypto from "node:crypto";
import fs from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import test from "node:test";
import { promisify } from "node:util";
import { loadConfig, projectRoot } from "../src/core/config.mjs";
import { extractorContract } from "../src/core/extractor-contract.mjs";
import { sha256, stableStringify } from "../src/core/hash.mjs";
import { createRecord, producer } from "../src/core/records.mjs";
import { addHours } from "../src/core/time.mjs";
import { generateDemoHistory } from "../src/demo/history.mjs";
import { exportTrainingBundle } from "../src/model/dataset-export.mjs";
import { trainModelBundleFromDataset } from "../src/model/batch-train.mjs";
import { publishModelBundle } from "../src/model/batch-publish.mjs";
import { modelContractHash } from "../src/model/contract.mjs";
import { migrateV2ToSqlite } from "../src/operators/migrate-v2.mjs";
import { collectAndProject } from "../src/pipeline/collect-and-project.mjs";
import { normalizationVersionKey } from "../src/pipeline/extract.mjs";
import { processRecords } from "../src/pipeline/run.mjs";
import { FixtureProvider } from "../src/providers/fixture-provider.mjs";
import { rawObservationFromItem } from "../src/providers/raw.mjs";
import { SqliteStore } from "../src/store/sqlite-store.mjs";

const execFileAsync = promisify(execFile);
const CLI_PATH = path.join(projectRoot, "src", "cli.mjs");

async function writeJson(filePath, value) {
  await fs.mkdir(path.dirname(filePath), { recursive: true });
  await fs.writeFile(filePath, `${JSON.stringify(value, null, 2)}\n`, "utf8");
}

async function writeJsonl(filePath, records) {
  await fs.mkdir(path.dirname(filePath), { recursive: true });
  await fs.writeFile(
    filePath,
    records.map((rec) => `${JSON.stringify(rec)}\n`).join(""),
    "utf8",
  );
}

async function copyDir(src, dst) {
  let entries;
  try {
    entries = await fs.readdir(src, { withFileTypes: true });
  } catch (error) {
    if (error.code === "ENOENT") return;
    throw error;
  }
  await fs.mkdir(dst, { recursive: true });
  for (const entry of entries) {
    const s = path.join(src, entry.name);
    const d = path.join(dst, entry.name);
    if (entry.isDirectory()) await copyDir(s, d);
    else if (entry.isFile()) await fs.copyFile(s, d);
  }
}

async function snapshotDirHashes(rootDir) {
  const out = {};
  async function walk(dir) {
    const entries = await fs.readdir(dir, { withFileTypes: true });
    for (const entry of entries.sort((a, b) => a.name.localeCompare(b.name))) {
      const full = path.join(dir, entry.name);
      const rel = path.relative(rootDir, full);
      if (entry.isDirectory()) await walk(full);
      else if (entry.isFile()) {
        const buf = await fs.readFile(full);
        out[rel] = crypto.createHash("sha256").update(buf).digest("hex");
      }
    }
  }
  await walk(rootDir);
  return out;
}

/**
 * Builds a realistic v0.8.0 JSONL v2 data directory populated from a real trained
 * pipeline plus production-like bloat:
 * - provider health probe raw_observations + health blobs
 * - retired-extractor dead normalized_signals (both unreferenced and referenced)
 * - retired deduplication_version event_candidates (both unreferenced and referenced)
 * - bloated impact_episode.jsonl
 * - multi-generation state/normalization.json + state/corrupt-tails/
 * - transitive nested coverage evidence blobs + orphan blobs
 * - active model + published/ + delivery/
 */
async function buildRealisticLegacyV2Dir(t, { enableLiveGuard = false } = {}) {
  const workDir = await fs.mkdtemp(path.join(os.tmpdir(), "reset-v2-seed-"));
  t.after(() => fs.rm(workDir, { recursive: true, force: true }));

  const seedDir = path.join(workDir, "seed");
  const legacyDir = path.join(workDir, "legacy-v2");
  const now = new Date("2026-07-22T18:00:00.000Z");
  const seedConfig = await loadConfig({
    overrides: {
      runtime: {
        data_dir: seedDir,
        publication: { enabled: true },
        provisional_bootstrap: { enabled: true, minimum_outcomes: 3 },
      },
      model: {
        outcome_coverage_providers: ["demo"],
        ...(enableLiveGuard
          ? { live_forecast_promotion_guard: { enabled: true } }
          : {}),
      },
    },
  });

  // Seed canonical history, train & publish active model, project notifications
  const seedStore = await new SqliteStore(seedDir).init();
  await new FixtureProvider({
    items: generateDemoHistory({ now, days: 42 }),
    name: "demo",
    now: () => now,
  }).collect(seedStore);
  await processRecords(seedStore, seedConfig, { now });

  const datasetDir = path.join(workDir, "dataset");
  const bundleDir = path.join(workDir, "bundle");
  await exportTrainingBundle(seedStore, seedConfig, {
    outputDir: datasetDir,
    now,
  });
  await trainModelBundleFromDataset({
    datasetDir,
    outputDir: bundleDir,
    now,
  });
  await publishModelBundle(seedStore, seedConfig, {
    bundleDir,
    now,
    forceProvisional: true,
    skipLiveGuard: true,
  });
  await collectAndProject(seedStore, seedConfig, {
    now,
    collect: false,
    process: false,
    projectNotifications: true,
    s3Sync: false,
  });

  // Extract real canonical records to reconstruct v0.8.0 JSONL layout
  const rawRecords = await seedStore.all("raw_observation", { latestOnly: false });
  const signalRecords = await seedStore.all("normalized_signal", { latestOnly: false });
  const candidateRecords = await seedStore.all("event_candidate", { latestOnly: false });
  const outcomeRecords = await seedStore.all("reset_outcome", { latestOnly: false });
  const coverageRecords = await seedStore.allAudit("coverage_assertion");
  const activeModel = await seedStore.readActiveModel();
  seedStore.close();

  // Copy blobs, models, published, delivery, state into legacyDir
  await copyDir(path.join(seedDir, "canonical", "blobs"), path.join(legacyDir, "canonical", "blobs"));
  await copyDir(path.join(seedDir, "models"), path.join(legacyDir, "models"));
  await copyDir(path.join(seedDir, "published"), path.join(legacyDir, "published"));
  await copyDir(path.join(seedDir, "delivery"), path.join(legacyDir, "delivery"));
  await copyDir(path.join(seedDir, "state"), path.join(legacyDir, "state"));

  // Add realistic v0.8.0 bloat:
  // 1) Health probe observations + health blobs
  const healthBlobName = `${sha256("health-probe-1")}.json`;
  await writeJson(
    path.join(legacyDir, "canonical", "blobs", "rsshub-health", healthBlobName),
    { ok: true, delay_seconds: 12 },
  );
  const healthObs = [];
  for (let i = 0; i < 12; i += 1) {
    const ts = addHours(now, -i).toISOString();
    healthObs.push(
      rawObservationFromItem(
        {
          provider_item_id: `health-probe-${i}`,
          canonical_url: `https://rsshub.example/health/${i}`,
          published_at: ts,
          content: {
            media_type: "application/vnd.reset-provider-health+json",
            text: JSON.stringify({ ok: true, seq: i }),
          },
        },
        {
          providerName: "rsshub_x_timeline",
          providerVersion: "0.8.0",
          config: { test: true },
          firstSeenAt: ts,
          fetchedAt: ts,
          rawPayloadRef: `blob://rsshub-health/${healthBlobName}`,
        },
      ),
    );
  }

  // 2) Orphan unreferenced archive blobs
  const orphanBlobName = `${sha256("orphan-archive-html")}.json`;
  await writeJson(
    path.join(legacyDir, "canonical", "blobs", "historical-archive", orphanBlobName),
    { html: "x".repeat(4096), fetched_at: "2026-07-01T00:00:00Z" },
  );

  // 3) Transitive nested coverage evidence blob (coverage -> outer blob -> inner blob)
  const innerSnapshotName = `${sha256("nested-inner-snapshot")}.json`;
  await writeJson(
    path.join(legacyDir, "canonical", "blobs", "historical-archive", innerSnapshotName),
    { html: "<html>nested authoritative archive</html>" },
  );
  const outerCoverageName = `${sha256("outer-coverage-evidence")}.json`;
  await writeJson(
    path.join(legacyDir, "canonical", "blobs", "coverage-evidence", outerCoverageName),
    {
      schema_version: "coverage-evidence/1",
      archive_snapshot_ref: `blob://historical-archive/${innerSnapshotName}`,
    },
  );
  const extraCoverage = {
    assertion_id: "cov_nested_test",
    revision: 1,
    supersedes: null,
    created_at: "2026-07-21T00:00:00.000Z",
    provider_id: "archive_reference",
    adequacy: "outcome_only",
    revoked: false,
    evidence_ref: `blob://coverage-evidence/${outerCoverageName}`,
  };

  // 4) Retired-extractor signals:
  //    - 4 dead unreferenced signals (must be pruned)
  //    - 1 retired signal referenced by published/publication-events.jsonl (must be retained!)
  //    - 1 retired signal referenced by a retired event_candidate which is referenced by a reset_outcome (both must be retained!)
  const sampleSignal = signalRecords[0];
  const makeRetiredSignal = (id) => ({
    ...structuredClone(sampleSignal),
    record_id: id,
    revision: 1,
    supersedes: null,
    producer: { name: "rule-claim-extractor", version: "0.0.1-retired" },
    data: {
      ...structuredClone(sampleSignal.data),
      extraction: {
        ...structuredClone(sampleSignal.data.extraction),
        model_version: "0.0.1-retired",
        prompt_version: "rules-retired",
        semantic_policy_hash: `sha256:${"9".repeat(64)}`,
      },
    },
  });
  const deadRetiredSignals = [
    makeRetiredSignal("sig_retired_dead_1"),
    makeRetiredSignal("sig_retired_dead_2"),
    makeRetiredSignal("sig_retired_dead_3"),
    makeRetiredSignal("sig_retired_dead_4"),
  ];
  const pubRefRetiredSignal = makeRetiredSignal("sig_retired_pub_ref");
  const outcomeRefRetiredSignal = makeRetiredSignal("sig_retired_outcome_ref");

  // Reference pubRefRetiredSignal via reset-review.json and pubOnlyRetiredSignal via a valid publication-event/1 row
  await writeJson(path.join(legacyDir, "state", "reset-review.json"), {
    reviews: {
      "sig_retired_pub_ref@1": {
        decision: "rejected",
        signal_ref: { record_id: pubRefRetiredSignal.record_id, revision: 1 },
      },
    },
  });
  const pubOnlyRetiredSignal = makeRetiredSignal("sig_retired_pub_only");
  const pubEventsPath = path.join(legacyDir, "published", "publication-events.jsonl");
  const pubMetaPath = path.join(legacyDir, "published", "publication-events-meta.json");
  const existingPubLines = await fs.readFile(pubEventsPath, "utf8").catch(() => "");
  const examplePubEvent = JSON.parse(
    await fs.readFile(path.join(projectRoot, "examples", "publication-event.json"), "utf8"),
  );
  if (existingPubLines.trim().length > 0) {
    const parsedLines = existingPubLines
      .trim()
      .split("\n")
      .map((line) => JSON.parse(line));
    parsedLines[0].source = {
      ...(parsedLines[0].source ?? {}),
      signal_ref: { record_id: pubOnlyRetiredSignal.record_id, revision: 1 },
    };
    await writeJsonl(pubEventsPath, parsedLines);
  } else {
    const validEvent = {
      ...examplePubEvent,
      sequence: 1,
      source: {
        ...examplePubEvent.source,
        signal_ref: { record_id: pubOnlyRetiredSignal.record_id, revision: 1 },
      },
    };
    await writeJsonl(pubEventsPath, [validEvent]);
    await writeJson(pubMetaPath, {
      schema_version: "publication-events-meta/1",
      cursor: 1,
      count: 1,
      updated_at: now.toISOString(),
    });
  }

  // 5) Retired deduplication_version candidates:
  //    - 1 unreferenced retired candidate (must be pruned)
  //    - 1 retired candidate referenced by an outcome (must be retained along with its signal!)
  const sampleCandidate = candidateRecords[0];
  const retiredProducer = producer("event-linker", "0.3.1", {
    deduplication_version: "dedup-retired-0.1",
  });
  const deadRetiredCandidate = {
    ...structuredClone(sampleCandidate),
    record_id: "cand_retired_dead_1",
    revision: 1,
    supersedes: null,
    producer: retiredProducer,
    data: {
      ...structuredClone(sampleCandidate.data),
      evidence: [],
    },
  };
  const outcomeRefRetiredCandidate = {
    ...structuredClone(sampleCandidate),
    record_id: "cand_retired_outcome_ref",
    revision: 1,
    supersedes: null,
    producer: retiredProducer,
    data: {
      ...structuredClone(sampleCandidate.data),
      evidence: [
        {
          signal_ref: { record_id: outcomeRefRetiredSignal.record_id, revision: 1 },
          role: "supporting",
        },
      ],
    },
  };
  // Link an existing outcome revision to outcomeRefRetiredCandidate (or add a historical rejected outcome referencing it)
  const extraOutcome = createRecord({
    recordType: "reset_outcome",
    naturalKey: "legacy-retired-outcome-check",
    createdAt: "2026-07-10T00:00:00.000Z",
    producer: outcomeRecords[0].producer,
    data: {
      ...structuredClone(outcomeRecords[0].data),
      status: "rejected",
      event_identity: "evt_legacy_retired_check",
      occurred_time_range: null,
      known_at: "2026-07-10T00:00:00.000Z",
      replay_available_at: null,
      candidate_refs: [{ record_id: outcomeRefRetiredCandidate.record_id, revision: 1 }],
    },
  });

  // Write canonical/*.jsonl
  await writeJsonl(path.join(legacyDir, "canonical", "raw_observation.jsonl"), [
    ...rawRecords,
    ...healthObs,
  ]);
  await writeJsonl(path.join(legacyDir, "canonical", "normalized_signal.jsonl"), [
    ...signalRecords,
    ...deadRetiredSignals,
    pubRefRetiredSignal,
    pubOnlyRetiredSignal,
    outcomeRefRetiredSignal,
  ]);
  await writeJsonl(path.join(legacyDir, "canonical", "event_candidate.jsonl"), [
    ...candidateRecords,
    deadRetiredCandidate,
    outcomeRefRetiredCandidate,
  ]);
  await writeJsonl(path.join(legacyDir, "canonical", "reset_outcome.jsonl"), [
    ...outcomeRecords,
    extraOutcome,
  ]);
  await writeJsonl(path.join(legacyDir, "canonical", "audit", "coverage_assertion.jsonl"), [
    ...coverageRecords,
    extraCoverage,
  ]);

  // 6) Large legacy impact_episode.jsonl (must be ignored!)
  await fs.writeFile(
    path.join(legacyDir, "canonical", "impact_episode.jsonl"),
    `${JSON.stringify({ record_type: "impact_episode", pad: "z".repeat(8192) })}\n`.repeat(10),
    "utf8",
  );

  // 7) Multi-generation state/normalization.json + state/corrupt-tails/
  const versionKey = normalizationVersionKey(seedConfig);
  const processedCurrent = Object.fromEntries(
    [...rawRecords, ...healthObs].map((r) => [`${r.record_id}@${r.revision}`, true]),
  );
  const sigsCurrent = Object.fromEntries(
    rawRecords.map((r) => [`${r.record_id}@${r.revision}`, "resolved"]),
  );
  await writeJson(path.join(legacyDir, "state", "normalization.json"), {
    versions: {
      "old-gen-1": { processed: processedCurrent, context_signatures: sigsCurrent },
      "old-gen-2": { processed: processedCurrent, context_signatures: sigsCurrent },
      [versionKey]: {
        processed: processedCurrent,
        context_signatures: sigsCurrent,
        updated_at: now.toISOString(),
      },
    },
  });
  await writeJson(path.join(legacyDir, "state", "corrupt-tails", "old-tail.json"), {
    corrupt: true,
  });
  await writeJson(path.join(legacyDir, "delivery", "web-push-subscriptions.json"), {
    subscriptions: [],
  });

  return {
    workDir,
    legacyDir,
    now,
    seedConfig,
    expectedCounts: {
      raw: rawRecords.length,
      health: healthObs.length,
      currentSignals: signalRecords.length,
      deadSignals: deadRetiredSignals.length,
      retainedSignals: signalRecords.length + 3,
      currentCandidates: candidateRecords.length,
      retainedCandidates: candidateRecords.length + 1,
      outcomes: outcomeRecords.length + 1,
      coverage: coverageRecords.length + 1,
      activeModelHash: activeModel.artifact_hash,
      activeModelContractHash: activeModel.model_contract_hash,
    },
    specialIds: {
      pubRefRetiredSignal: pubRefRetiredSignal.record_id,
      pubOnlyRetiredSignal: pubOnlyRetiredSignal.record_id,
      outcomeRefRetiredSignal: outcomeRefRetiredSignal.record_id,
      outcomeRefRetiredCandidate: outcomeRefRetiredCandidate.record_id,
      innerSnapshotName,
      outerCoverageName,
      healthBlobName,
      orphanBlobName,
    },
  };
}

test("migrate-v2 slims v0.8.0 JSONL into SQLite read-only, preserves referential integrity and model contract, and emits zero duplicate notifications", async (t) => {
  const fixture = await buildRealisticLegacyV2Dir(t);
  const targetDir = path.join(fixture.workDir, "migrated-sqlite");
  const targetConfig = await loadConfig({
    overrides: {
      runtime: {
        data_dir: targetDir,
        publication: { enabled: true },
        provisional_bootstrap: { enabled: true, minimum_outcomes: 3 },
      },
      model: { outcome_coverage_providers: ["demo"] },
    },
  });

  const sourceBefore = await snapshotDirHashes(fixture.legacyDir);

  const report = await migrateV2ToSqlite({
    sourceDir: fixture.legacyDir,
    targetDir,
    config: targetConfig,
    now: fixture.now,
    logger: { info() {}, warn() {}, error() {} },
  });

  // 1. Source directory strictly untouched
  const sourceAfter = await snapshotDirHashes(fixture.legacyDir);
  assert.deepEqual(sourceAfter, sourceBefore, "migrate-v2 must never mutate sourceDir");

  // 2. Slimming and exact retention counts
  assert.equal(report.schema_version, "migration-v2-to-sqlite-report/1");
  assert.equal(report.canonical.raw_observation.dropped_health, fixture.expectedCounts.health);
  assert.equal(report.canonical.raw_observation.migrated, fixture.expectedCounts.raw);
  assert.equal(report.canonical.normalized_signal.dropped_obsolete, fixture.expectedCounts.deadSignals);
  assert.equal(report.canonical.normalized_signal.migrated, fixture.expectedCounts.retainedSignals);
  assert.equal(report.canonical.event_candidate.dropped_obsolete, 1);
  assert.equal(report.canonical.event_candidate.migrated, fixture.expectedCounts.retainedCandidates);
  assert.equal(report.canonical.reset_outcome.migrated, fixture.expectedCounts.outcomes);
  assert.equal(report.canonical.coverage_assertion.migrated, fixture.expectedCounts.coverage);
  assert.ok(report.ignored_impact_episode_bytes > 50_000);
  assert.ok(report.ignored_normalization_state_bytes > 0);
  assert.ok(report.blobs_skipped_orphans >= 2, "Health blob and orphan archive blob must be skipped");
  assert.equal(report.offline_projection.status, "completed");
  assert.ok(report.offline_projection.prediction_id);
  assert.equal(report.offline_projection.forecast_status, "fresh");
  assert.equal(report.offline_projection.notifications_emitted, 0);

  // 3. Target directory structure: canonical.sqlite present, NO JSONL / normalization.json / corrupt-tails
  const canonicalEntries = await fs.readdir(path.join(targetDir, "canonical"));
  assert.ok(canonicalEntries.includes("canonical.sqlite"));
  assert.ok(!canonicalEntries.some((name) => name.endsWith(".jsonl")));
  await assert.rejects(() => fs.stat(path.join(targetDir, "state", "normalization.json")), { code: "ENOENT" });
  await assert.rejects(() => fs.stat(path.join(targetDir, "state", "corrupt-tails")), { code: "ENOENT" });
  assert.ok(await fs.stat(path.join(targetDir, "delivery", "web-push-subscriptions.json")));

  // 4. Transitive blobs preserved with exact filenames; orphan/health blobs omitted
  assert.ok(
    await fs.stat(
      path.join(targetDir, "canonical", "blobs", "coverage-evidence", fixture.specialIds.outerCoverageName),
    ),
  );
  assert.ok(
    await fs.stat(
      path.join(targetDir, "canonical", "blobs", "historical-archive", fixture.specialIds.innerSnapshotName),
    ),
  );
  await assert.rejects(
    () =>
      fs.stat(
        path.join(targetDir, "canonical", "blobs", "rsshub-health", fixture.specialIds.healthBlobName),
      ),
    { code: "ENOENT" },
  );
  await assert.rejects(
    () =>
      fs.stat(
        path.join(targetDir, "canonical", "blobs", "historical-archive", fixture.specialIds.orphanBlobName),
      ),
    { code: "ENOENT" },
  );

  // 5. Referential integrity in target SQLite + active model compatibility
  const store = await new SqliteStore(targetDir).init();
  t.after(() => store.close());
  assert.equal(store.quickCheck().ok, true);

  const migratedSignals = await store.all("normalized_signal", { latestOnly: false });
  const signalIds = new Set(migratedSignals.map((s) => s.record_id));
  assert.ok(signalIds.has(fixture.specialIds.pubRefRetiredSignal));
  assert.ok(signalIds.has(fixture.specialIds.pubOnlyRetiredSignal));
  assert.ok(signalIds.has(fixture.specialIds.outcomeRefRetiredSignal));
  assert.ok(!signalIds.has("sig_retired_dead_1"));

  const migratedCandidates = await store.all("event_candidate", { latestOnly: false });
  const candidateIds = new Set(migratedCandidates.map((c) => c.record_id));
  assert.ok(candidateIds.has(fixture.specialIds.outcomeRefRetiredCandidate));
  assert.ok(!candidateIds.has("cand_retired_dead_1"));

  const activeModel = await store.readActiveModel();
  assert.equal(activeModel.artifact_hash, fixture.expectedCounts.activeModelHash);
  assert.equal(activeModel.model_contract_hash, modelContractHash(targetConfig));

  // 6. Normalization cursors pre-warmed -> next live collector round (process: true)
  //    normalizes 0 historical observations and emits 0 duplicate notifications!
  const nextTick = await collectAndProject(store, targetConfig, {
    now: addHours(fixture.now, 1 / 6),
    collect: false,
    process: true,
    projectNotifications: true,
    s3Sync: false,
    logger: { info() {}, warn() {}, error() {} },
  });
  assert.equal(nextTick.status, "completed");
  assert.equal(nextTick.processing.normalized.normalized, 0);
  assert.equal(nextTick.notifications.events.length, 0);

  // 7. CLI migrate-v2 command works end-to-end without ExperimentalWarning on stderr
  const cliTargetDir = path.join(fixture.workDir, "cli-migrated");
  const cliConfigFile = path.join(fixture.workDir, "cli-config.json");
  await writeJson(cliConfigFile, {
    runtime: {
      publication: { enabled: true },
      provisional_bootstrap: { enabled: true, minimum_outcomes: 3 },
    },
    model: { outcome_coverage_providers: ["demo"] },
  });
  const { stdout, stderr } = await execFileAsync(
    "node",
    [
      "--disable-warning=ExperimentalWarning",
      CLI_PATH,
      "migrate-v2",
      "--source",
      fixture.legacyDir,
      "--target",
      cliTargetDir,
      "--now",
      fixture.now.toISOString(),
    ],
    {
      cwd: projectRoot,
      env: { ...process.env, RESET_CONFIG: cliConfigFile },
    },
  );
  assert.equal(stderr.includes("ExperimentalWarning"), false);
  const cliReport = JSON.parse(stdout);
  assert.equal(cliReport.canonical.raw_observation.migrated, fixture.expectedCounts.raw);
  assert.equal(cliReport.offline_projection.notifications_emitted, 0);
});

test("migrate-v2 fails closed on invalid paths, existing target DB, corrupt JSONL, and missing required coverage blobs", async (t) => {
  const workDir = await fs.mkdtemp(path.join(os.tmpdir(), "reset-v2-fail-"));
  t.after(() => fs.rm(workDir, { recursive: true, force: true }));
  const config = await loadConfig({ overrides: { runtime: { data_dir: workDir } } });

  // Same source & target
  await assert.rejects(
    () => migrateV2ToSqlite({ sourceDir: workDir, targetDir: workDir, config }),
    /must differ/,
  );

  // Missing source
  await assert.rejects(
    () =>
      migrateV2ToSqlite({
        sourceDir: path.join(workDir, "missing"),
        targetDir: path.join(workDir, "out1"),
        config,
      }),
    /does not exist/,
  );

  // Corrupt mid-file JSONL line
  const corruptSrc = path.join(workDir, "corrupt-src");
  await fs.mkdir(path.join(corruptSrc, "canonical"), { recursive: true });
  await fs.writeFile(
    path.join(corruptSrc, "canonical", "raw_observation.jsonl"),
    '{"broken": true\n{"ok": true}\n',
    "utf8",
  );
  await assert.rejects(
    () =>
      migrateV2ToSqlite({
        sourceDir: corruptSrc,
        targetDir: path.join(workDir, "out-corrupt"),
        config,
      }),
    /invalid JSON in complete line/,
  );

  // Missing required active negative_label_eligible coverage blob
  const missingBlobSrc = path.join(workDir, "missing-blob-src");
  await writeJsonl(
    path.join(missingBlobSrc, "canonical", "audit", "coverage_assertion.jsonl"),
    [
      {
        assertion_id: "cov_missing_blob",
        revision: 1,
        supersedes: null,
        created_at: "2026-07-20T00:00:00.000Z",
        adequacy: "negative_label_eligible",
        revoked: false,
        evidence_ref: `blob://coverage-evidence/${"a".repeat(64)}.json`,
      },
    ],
  );
  await assert.rejects(
    () =>
      migrateV2ToSqlite({
        sourceDir: missingBlobSrc,
        targetDir: path.join(workDir, "out-missing-blob"),
        config,
      }),
    /Required coverage evidence blob\(s\) missing/,
  );

  // Existing target canonical.sqlite rejected
  const validSrc = path.join(workDir, "valid-src");
  await fs.mkdir(path.join(validSrc, "canonical"), { recursive: true });
  const existingTarget = path.join(workDir, "existing-target");
  const existingStore = await new SqliteStore(existingTarget).init();
  existingStore.close();
  await assert.rejects(
    () => migrateV2ToSqlite({ sourceDir: validSrc, targetDir: existingTarget, config }),
    /already contains canonical\/canonical\.sqlite/,
  );
});

test("migrate-v2 preserves nested publication/projection signal refs, semantic-reset-reviews audit blobs, accurate normalization cursors, and enforces active model compatibility", async (t) => {
  const fixture = await buildRealisticLegacyV2Dir(t);
  const legacyDir = fixture.legacyDir;

  // 1. Add retired signals referenced ONLY via:
  //    (a) published/publication-events.jsonl report.forecast.authority_conditioning.signal_ref
  //    (b) state/publication-projection.json seen_authority_signal_refs & active_authority_signal_ref
  const sigLines = (
    await fs.readFile(path.join(legacyDir, "canonical", "normalized_signal.jsonl"), "utf8")
  )
    .trim()
    .split("\n")
    .map((line) => JSON.parse(line));
  const templateSig = sigLines[0];
  const makeRetiredSig = (id) => ({
    ...structuredClone(templateSig),
    record_id: id,
    revision: 1,
    supersedes: null,
    producer: { name: "rule-claim-extractor", version: "0.0.1-retired" },
    data: {
      ...structuredClone(templateSig.data),
      extraction: {
        ...structuredClone(templateSig.data.extraction),
        model_version: "0.0.1-retired",
        prompt_version: "rules-retired",
        semantic_policy_hash: `sha256:${"8".repeat(64)}`,
      },
    },
  });
  const watchNestedSig = makeRetiredSig("sig_retired_watch_nested");
  const projSeenSig = makeRetiredSig("sig_retired_proj_seen");
  const projActiveSig = makeRetiredSig("sig_retired_proj_active");
  await writeJsonl(path.join(legacyDir, "canonical", "normalized_signal.jsonl"), [
    ...sigLines,
    watchNestedSig,
    projSeenSig,
    projActiveSig,
  ]);

  const pubEventsPath = path.join(legacyDir, "published", "publication-events.jsonl");
  const pubLines = (await fs.readFile(pubEventsPath, "utf8"))
    .trim()
    .split("\n")
    .map((line) => JSON.parse(line));
  pubLines[0].report = {
    ...(pubLines[0].report ?? {}),
    forecast: {
      authority_conditioning: {
        applied: true,
        signal_ref: { record_id: watchNestedSig.record_id, revision: 1 },
      },
    },
  };
  await writeJsonl(pubEventsPath, pubLines);

  const projPath = path.join(legacyDir, "state", "publication-projection.json");
  const existingProj = JSON.parse(
    await fs.readFile(projPath, "utf8").catch(() => "{}"),
  );
  await writeJson(projPath, {
    ...existingProj,
    seen_authority_signal_refs: [
      ...(existingProj.seen_authority_signal_refs ?? []),
      `${projSeenSig.record_id}@1`,
    ],
    active_authority_signal_ref: `${projActiveSig.record_id}@1`,
  });

  // 2. Add legacy unreferenced audit blob under canonical/blobs/semantic-reset-reviews/
  const legacyAuditBlobName = `${sha256("legacy-reset-review-audit")}.json`;
  await writeJson(
    path.join(legacyDir, "canonical", "blobs", "semantic-reset-reviews", legacyAuditBlobName),
    { bundle: { anchor_ref: { record_id: "obs_legacy", revision: 1 } }, response: null },
  );

  // 3. Add an UNEXTRACTED raw_observation (not in normalization.json, no signal)
  //    AND an older-version-only raw_observation (only in old-gen-1 of normalization.json)
  const rawLines = (
    await fs.readFile(path.join(legacyDir, "canonical", "raw_observation.jsonl"), "utf8")
  )
    .trim()
    .split("\n")
    .map((line) => JSON.parse(line));
  const unextractedObs = rawObservationFromItem(
    {
      provider_item_id: "2000000000000009901",
      canonical_url: "https://x.com/thsottiaux/status/2000000000000009901",
      published_at: "2026-07-22T17:30:00.000Z",
      author: { identity_id: "person_tibo_sottiaux", display_handle: "@thsottiaux" },
      content: {
        media_type: "text/plain",
        text: "Codex usage limits reset for all paid users right now.",
      },
    },
    {
      providerName: "rsshub_x_timeline",
      providerVersion: "0.8.0",
      config: { test: true },
      firstSeenAt: "2026-07-22T17:31:00.000Z",
      fetchedAt: "2026-07-22T17:31:00.000Z",
    },
  );
  const oldGenOnlyObs = rawObservationFromItem(
    {
      provider_item_id: "2000000000000009902",
      canonical_url: "https://x.com/thsottiaux/status/2000000000000009902",
      published_at: "2026-07-21T10:00:00.000Z",
      author: { identity_id: "person_tibo_sottiaux", display_handle: "@thsottiaux" },
      content: {
        media_type: "text/plain",
        text: "Investigating a Codex outage affecting multiple users.",
      },
    },
    {
      providerName: "rsshub_x_timeline",
      providerVersion: "0.8.0",
      config: { test: true },
      firstSeenAt: "2026-07-21T10:01:00.000Z",
      fetchedAt: "2026-07-21T10:01:00.000Z",
    },
  );
  await writeJsonl(path.join(legacyDir, "canonical", "raw_observation.jsonl"), [
    ...rawLines,
    unextractedObs,
    oldGenOnlyObs,
  ]);

  const normPath = path.join(legacyDir, "state", "normalization.json");
  const normState = JSON.parse(await fs.readFile(normPath, "utf8"));
  normState.versions["old-gen-1"].processed[`${oldGenOnlyObs.record_id}@1`] = true;
  await writeJson(normPath, normState);

  const targetDir = path.join(fixture.workDir, "migrated-refs-cursors");
  const targetConfig = await loadConfig({
    overrides: {
      runtime: {
        data_dir: targetDir,
        publication: { enabled: true },
        provisional_bootstrap: { enabled: true, minimum_outcomes: 3 },
      },
      model: { outcome_coverage_providers: ["demo"] },
    },
  });

  await migrateV2ToSqlite({
    sourceDir: legacyDir,
    targetDir,
    config: targetConfig,
    now: fixture.now,
    logger: { info() {}, warn() {}, error() {} },
  });

  // Verify nested publication/projection retired signals + legacy semantic-reset-reviews blob retained!
  const store = await new SqliteStore(targetDir).init();
  t.after(() => store.close());
  const migratedSignals = await store.all("normalized_signal", { latestOnly: false });
  const signalIds = new Set(migratedSignals.map((s) => s.record_id));
  assert.ok(signalIds.has(watchNestedSig.record_id), "Nested watch signal_ref must be preserved");
  assert.ok(signalIds.has(projSeenSig.record_id), "seen_authority_signal_refs entry must be preserved");
  assert.ok(signalIds.has(projActiveSig.record_id), "active_authority_signal_ref must be preserved");
  assert.ok(
    await fs.stat(
      path.join(targetDir, "canonical", "blobs", "semantic-reset-reviews", legacyAuditBlobName),
    ),
    "Legacy semantic-reset-reviews audit blob must be preserved verbatim",
  );

  // Verify cursors were NOT forged for unextractedObs or oldGenOnlyObs!
  const currentVersionKey = normalizationVersionKey(targetConfig);
  const currentCursors = await store.getNormalizationCursors(currentVersionKey);
  assert.equal(currentCursors.has(`${unextractedObs.record_id}@1`), false);
  assert.equal(currentCursors.has(`${oldGenOnlyObs.record_id}@1`), false);
  const allPriorRefs = await store.getAllPreviouslyProcessedRefs();
  assert.equal(allPriorRefs.has(`${unextractedObs.record_id}@1`), false);
  assert.equal(
    allPriorRefs.has(`${oldGenOnlyObs.record_id}@1`),
    true,
    "Older-generation observation must preserve cross-version prior marker",
  );

  // First post-migration processRecords MUST extract BOTH observations, keeping
  // original fetched_at for brand-new unextractedObs and anti-backdating available_at=now for oldGenOnlyObs!
  const postTime = new Date("2026-07-22T18:10:00.000Z");
  const proc = await processRecords(store, targetConfig, { now: postTime });
  assert.equal(proc.short_circuited, false);
  assert.equal(proc.normalized.normalized, 2);
  const newObsSig = proc.normalized.records.find(
    (s) => s.data.observation_refs[0].record_id === unextractedObs.record_id,
  );
  const oldGenSig = proc.normalized.records.find(
    (s) => s.data.observation_refs[0].record_id === oldGenOnlyObs.record_id,
  );
  assert.ok(newObsSig);
  assert.equal(newObsSig.data.available_at, "2026-07-22T17:31:00.000Z");
  assert.ok(oldGenSig);
  assert.equal(
    oldGenSig.data.available_at,
    postTime.toISOString(),
    "Re-extracted older-generation observation must not backdate available_at",
  );

  // 4. Missing state/normalization.json must NOT forge cursors for unextracted observations
  const noNormSrc = path.join(fixture.workDir, "legacy-no-norm");
  await copyDir(legacyDir, noNormSrc);
  await fs.rm(path.join(noNormSrc, "state", "normalization.json"));
  const noNormTarget = path.join(fixture.workDir, "migrated-no-norm");
  const noNormConfig = await loadConfig({
    overrides: {
      runtime: {
        data_dir: noNormTarget,
        publication: { enabled: true },
        provisional_bootstrap: { enabled: true, minimum_outcomes: 3 },
      },
      model: { outcome_coverage_providers: ["demo"] },
    },
  });
  await migrateV2ToSqlite({
    sourceDir: noNormSrc,
    targetDir: noNormTarget,
    config: noNormConfig,
    now: fixture.now,
    logger: { info() {}, warn() {}, error() {} },
  });
  const noNormStore = await new SqliteStore(noNormTarget).init();
  t.after(() => noNormStore.close());
  const noNormCursors = await noNormStore.getNormalizationCursors(
    normalizationVersionKey(noNormConfig),
  );
  assert.equal(
    noNormCursors.has(`${unextractedObs.record_id}@1`),
    false,
    "Missing normalization.json must never forge current cursor for unextracted observation",
  );

  // 5. Incompatible active model contract MUST fail closed (no silent serving_ready: false)
  const incompatibleTarget = path.join(fixture.workDir, "migrated-incompatible-model");
  const mismatchedConfig = await loadConfig({
    overrides: {
      runtime: {
        data_dir: incompatibleTarget,
        publication: { enabled: true },
        provisional_bootstrap: { enabled: true, minimum_outcomes: 3 },
      },
      // Different outcome_coverage_providers changes model_contract_hash!
      model: { outcome_coverage_providers: ["x"] },
    },
  });
  await assert.rejects(
    () =>
      migrateV2ToSqlite({
        sourceDir: legacyDir,
        targetDir: incompatibleTarget,
        config: mismatchedConfig,
        now: fixture.now,
        logger: { info() {}, warn() {}, error() {} },
      }),
    /incompatible with target config contract/i,
  );

  // 6. Compatible model hitting live guard (promotion_blocked) while retaining previousSnapshot.prediction
  //    MUST succeed and report projection_status: "promotion_blocked"
  const guardFixture = await buildRealisticLegacyV2Dir(t, { enableLiveGuard: true });
  const guardBlockedTarget = path.join(guardFixture.workDir, "migrated-promotion-blocked");
  const guardBlockedConfig = await loadConfig({
    overrides: {
      runtime: {
        data_dir: guardBlockedTarget,
        publication: { enabled: true },
        provisional_bootstrap: { enabled: true, minimum_outcomes: 3 },
      },
      model: {
        outcome_coverage_providers: ["demo"],
        live_forecast_promotion_guard: { enabled: true },
      },
    },
  });
  const blockedReport = await migrateV2ToSqlite({
    sourceDir: guardFixture.legacyDir,
    targetDir: guardBlockedTarget,
    config: guardBlockedConfig,
    now: guardFixture.now,
    logger: { info() {}, warn() {}, error() {} },
    assessPromotionGuard() {
      return {
        passed: false,
        reason: "simulated_live_guard_block",
        checks: [],
      };
    },
  });
  assert.equal(blockedReport.offline_projection.projection_status, "promotion_blocked");
  assert.equal(blockedReport.offline_projection.status, "promotion_blocked");
  assert.ok(blockedReport.offline_projection.prediction_id);

  // 7. Missing normalization.json must NOT forge latest-parent (@2) context_signature for a reply
  //    whose migrated signal was extracted from parent @1; first post-migration pass must re-extract!
  const parentReplySrc = path.join(fixture.workDir, "legacy-parent-reply");
  await copyDir(legacyDir, parentReplySrc);
  await fs.rm(path.join(parentReplySrc, "state", "normalization.json"));

  const parentV1 = rawObservationFromItem(
    {
      provider_item_id: "2000000000000077001",
      canonical_url: "https://x.com/thsottiaux/status/2000000000000077001",
      published_at: "2026-07-22T12:00:00.000Z",
      author: { identity_id: "person_tibo_sottiaux", display_handle: "@thsottiaux" },
      content: { media_type: "text/plain", text: "Looking into a minor Codex latency spike." },
    },
    {
      providerName: "rsshub_x_timeline",
      providerVersion: "0.8.0",
      config: { test: true },
      firstSeenAt: "2026-07-22T12:01:00.000Z",
      fetchedAt: "2026-07-22T12:01:00.000Z",
    },
  );
  const childReply = rawObservationFromItem(
    {
      provider_item_id: "2000000000000077002",
      canonical_url: "https://x.com/user1/status/2000000000000077002",
      published_at: "2026-07-22T12:10:00.000Z",
      author: { identity_id: "person_community_1", display_handle: "@user1" },
      content: { media_type: "text/plain", text: "Same here, still seeing this." },
      native_relations: [
        {
          type: "reply",
          provider_item_id: "2000000000000077001",
          url: "https://x.com/thsottiaux/status/2000000000000077001",
        },
      ],
    },
    {
      providerName: "rsshub_x_timeline",
      providerVersion: "0.8.0",
      config: { test: true },
      firstSeenAt: "2026-07-22T12:11:00.000Z",
      fetchedAt: "2026-07-22T12:11:00.000Z",
    },
  );
  // Extract childReply against parentV1 (@1) in a scratch store to get an authentic @1 signal
  const scratchDir = path.join(fixture.workDir, "scratch-parent-v1");
  const scratchStore = await new SqliteStore(scratchDir).init();
  t.after(() => scratchStore.close());
  await scratchStore.appendMany([parentV1, childReply]);
  await processRecords(scratchStore, targetConfig, {
    now: new Date("2026-07-22T12:15:00.000Z"),
  });
  const childSigV1 = (await scratchStore.all("normalized_signal")).find(
    (s) => s.data.observation_refs[0].record_id === childReply.record_id,
  );
  assert.ok(childSigV1, "Child reply should extract a signal against parent @1");
  assert.equal(childSigV1.data.extraction.relevance.context_refs[0].revision, 1);

  // Now parent @2 arrives with edited text (changing context to a resolved/different claim)
  const parentV2 = {
    ...structuredClone(parentV1),
    revision: 2,
    supersedes: { record_id: parentV1.record_id, revision: 1 },
    created_at: "2026-07-22T12:20:00.000Z",
    data: {
      ...structuredClone(parentV1.data),
      fetched_at: "2026-07-22T12:20:00.000Z",
      content: {
        ...structuredClone(parentV1.data.content),
        text: "Codex outage is severe and affecting multiple users across the platform.",
      },
    },
  };

  const prRaw = (
    await fs.readFile(path.join(parentReplySrc, "canonical", "raw_observation.jsonl"), "utf8")
  )
    .trim()
    .split("\n")
    .map((line) => JSON.parse(line));
  await writeJsonl(path.join(parentReplySrc, "canonical", "raw_observation.jsonl"), [
    ...prRaw,
    parentV1,
    parentV2,
    childReply,
  ]);
  const prSig = (
    await fs.readFile(path.join(parentReplySrc, "canonical", "normalized_signal.jsonl"), "utf8")
  )
    .trim()
    .split("\n")
    .map((line) => JSON.parse(line));
  await writeJsonl(path.join(parentReplySrc, "canonical", "normalized_signal.jsonl"), [
    ...prSig,
    childSigV1,
  ]);

  const prTarget = path.join(fixture.workDir, "migrated-parent-reply");
  const prConfig = await loadConfig({
    overrides: {
      runtime: {
        data_dir: prTarget,
        publication: { enabled: true },
        provisional_bootstrap: { enabled: true, minimum_outcomes: 3 },
      },
      model: { outcome_coverage_providers: ["demo"] },
    },
  });
  await migrateV2ToSqlite({
    sourceDir: parentReplySrc,
    targetDir: prTarget,
    config: prConfig,
    now: fixture.now,
    logger: { info() {}, warn() {}, error() {} },
  });
  const prStore = await new SqliteStore(prTarget).init();
  t.after(() => prStore.close());
  const prCursors = await prStore.getNormalizationCursors(
    normalizationVersionKey(prConfig),
  );
  const childCursor = prCursors.get(`${childReply.record_id}@1`);
  assert.equal(
    childCursor?.context_signature,
    `resolved|reply:${parentV1.record_id}:1`,
    "Migrated cursor must reflect parent @1 from the signal itself, never forged @2",
  );

  // First post-migration processRecords MUST detect @1 -> @2 mismatch and re-extract childReply against parentV2!
  const prRun = await processRecords(prStore, prConfig, {
    now: new Date("2026-07-22T18:10:00.000Z"),
  });
  assert.equal(prRun.short_circuited, false);
  const updatedChildSig = (await prStore.all("normalized_signal")).find(
    (s) =>
      s.data.observation_refs[0]?.record_id === childReply.record_id &&
      s.data.extraction.relevance.context_refs[0]?.revision === 2,
  );
  assert.ok(updatedChildSig, "Re-extraction must produce a signal referencing parent @2");
  assert.equal(
    updatedChildSig.data.available_at,
    "2026-07-22T18:10:00.000Z",
    "Re-extracted child signal must preserve anti-backdating available_at=now",
  );
  const prCursorsAfter = await prStore.getNormalizationCursors(
    normalizationVersionKey(prConfig),
  );
  assert.equal(
    prCursorsAfter.get(`${childReply.record_id}@1`)?.context_signature,
    `resolved|reply:${parentV1.record_id}:2`,
  );
});

test("migrate-v2 migrates legacy 0.2.3 signals without semantic_policy_hash, 0.1.0/0.3.1->0.3.2 reset_outcome chains, and duplicate (record_id, revision) event_candidate rows with clean offline projection", async (t) => {
  const fixture = await buildRealisticLegacyV2Dir(t);
  const legacyDir = fixture.legacyDir;

  const readJsonl = async (relPath) =>
    (await fs.readFile(path.join(legacyDir, relPath), "utf8"))
      .trim()
      .split("\n")
      .filter(Boolean)
      .map((line) => JSON.parse(line));

  const sigLines = await readJsonl("canonical/normalized_signal.jsonl");
  const candLines = await readJsonl("canonical/event_candidate.jsonl");
  const outcomeLines = await readJsonl("canonical/reset_outcome.jsonl");

  // 1. Legacy v0.2.3 normalized_signal WITHOUT extraction.semantic_policy_hash
  //    (referenced by a legacy event_candidate referenced by an early reset_outcome rev 1)
  const templateSig = sigLines[0];
  const legacy023Sig = {
    ...structuredClone(templateSig),
    record_id: "sig_legacy_023_hist",
    revision: 1,
    supersedes: null,
    created_at: "2026-07-05T10:00:00.000Z",
    producer: { name: "rule-claim-extractor", version: "0.2.3", config_hash: null },
    data: {
      ...structuredClone(templateSig.data),
      available_at: "2026-07-05T10:00:00.000Z",
      extraction: {
        model: "rule-claim-extractor",
        model_version: "0.2.3",
        prompt_version: "rules-0.2.3",
        confidence: 0.92,
      },
    },
  };
  delete legacy023Sig.data.extraction.semantic_policy_hash;

  // 2. Duplicate (record_id, revision) historical event_candidate rows:
  //    (a) Chain rev 1..10 where rev 9 appears TWICE with different created_at/as_of,
  //        followed by rev 10 (exact production evt_0facf4296b8ea1093745e452 pattern)
  //    (b) Chain rev 1..2 where the LATEST rev 2 appears TWICE (last-line-wins latest)
  const templateCand = candLines[0];
  const dupChainId = "evt_0facf4296b8ea1093745e452";
  const makeDupCand = (id, rev, asOf, createdAt = asOf, extraEvidence = []) => ({
    ...structuredClone(templateCand),
    record_id: id,
    revision: rev,
    supersedes: rev === 1 ? null : { record_id: id, revision: rev - 1 },
    created_at: createdAt,
    producer: producer("event-linker", "0.3.1", {
      deduplication_version: fixture.seedConfig.deduplication_version,
    }),
    data: {
      ...structuredClone(templateCand.data),
      as_of: asOf,
      event_cluster_id: `cluster_${id}`,
      evidence: [
        { signal_ref: { record_id: legacy023Sig.record_id, revision: 1 }, role: "supporting" },
        ...extraEvidence,
      ],
    },
  });

  const dupChainRecords = [];
  for (let rev = 1; rev <= 8; rev += 1) {
    dupChainRecords.push(
      makeDupCand(dupChainId, rev, `2026-07-25T0${rev}:00:00.000Z`),
    );
  }
  // Duplicate rev 9 lines (first lost, second wins!)
  dupChainRecords.push(
    makeDupCand(
      dupChainId,
      9,
      "2026-07-25T09:00:00.000Z",
      "2026-07-25T09:00:05.000Z",
    ),
  );
  dupChainRecords.push(
    makeDupCand(
      dupChainId,
      9,
      "2026-07-25T09:04:00.000Z",
      "2026-07-25T09:04:05.000Z",
    ),
  );
  dupChainRecords.push(
    makeDupCand(dupChainId, 10, "2026-07-25T10:00:00.000Z"),
  );

  const dupLatestId = "evt_legacy_dup_latest";
  const dupLatestRecords = [
    makeDupCand(dupLatestId, 1, "2026-07-26T01:00:00.000Z"),
    makeDupCand(dupLatestId, 2, "2026-07-26T02:00:00.000Z", "2026-07-26T02:00:01.000Z"),
    makeDupCand(dupLatestId, 2, "2026-07-26T02:15:00.000Z", "2026-07-26T02:15:01.000Z"),
  ];

  // 3. Historical 0.1.0 -> 0.3.1 -> 0.3.2 reset_outcome revision chain:
  //    rev 1 (0.1.0) & rev 2 (0.3.1) lack event_identity & label_policy_version
  //    (rejected by current assertCanonicalRecord), superseded by rev 3 (valid 0.3.2)
  const confirmedIdx = outcomeLines.findIndex((o) => o.data?.status === "confirmed");
  assert.ok(confirmedIdx >= 0, "Fixture must contain at least one confirmed reset_outcome");
  const currentConfirmed = outcomeLines[confirmedIdx];
  const rev1Outcome010 = {
    ...structuredClone(currentConfirmed),
    revision: 1,
    supersedes: null,
    created_at: "2026-07-05T10:05:00.000Z",
    producer: { name: "outcome-adjudicator", version: "0.1.0", config_hash: null },
    data: {
      ...structuredClone(currentConfirmed.data),
      candidate_refs: [{ record_id: dupChainId, revision: 1 }],
    },
  };
  delete rev1Outcome010.data.event_identity;
  delete rev1Outcome010.data.label_policy_version;

  const rev2Outcome031 = {
    ...structuredClone(currentConfirmed),
    revision: 2,
    supersedes: { record_id: currentConfirmed.record_id, revision: 1 },
    created_at: "2026-07-06T10:05:00.000Z",
    producer: { name: "outcome-adjudicator", version: "0.3.1", config_hash: null },
    data: {
      ...structuredClone(currentConfirmed.data),
      candidate_refs: [{ record_id: dupChainId, revision: 9 }],
    },
  };
  delete rev2Outcome031.data.event_identity;
  delete rev2Outcome031.data.label_policy_version;

  const rev3Outcome032 = {
    ...structuredClone(currentConfirmed),
    revision: 3,
    supersedes: { record_id: currentConfirmed.record_id, revision: 2 },
  };

  const rewrittenOutcomes = [
    ...outcomeLines.slice(0, confirmedIdx),
    rev1Outcome010,
    rev2Outcome031,
    rev3Outcome032,
    ...outcomeLines.slice(confirmedIdx + 1),
  ];

  await writeJsonl(path.join(legacyDir, "canonical", "normalized_signal.jsonl"), [
    ...sigLines,
    legacy023Sig,
  ]);
  await writeJsonl(path.join(legacyDir, "canonical", "event_candidate.jsonl"), [
    ...candLines,
    ...dupChainRecords,
    ...dupLatestRecords,
  ]);
  await writeJsonl(path.join(legacyDir, "canonical", "reset_outcome.jsonl"), rewrittenOutcomes);

  const targetDir = path.join(fixture.workDir, "migrated-legacy-hist");
  const targetConfig = await loadConfig({
    overrides: {
      runtime: {
        data_dir: targetDir,
        publication: { enabled: true },
        provisional_bootstrap: { enabled: true, minimum_outcomes: 3 },
      },
      model: { outcome_coverage_providers: ["demo"] },
    },
  });

  const report = await migrateV2ToSqlite({
    sourceDir: legacyDir,
    targetDir,
    config: targetConfig,
    now: fixture.now,
    logger: { info() {}, warn() {}, error() {} },
  });

  // Deduplication metrics reported at both per-table and top level
  assert.equal(report.canonical.event_candidate.deduplicated_same_revision, 2);
  assert.equal(report.deduplicated_same_revision, 2);
  assert.equal(report.offline_projection.status, "completed");
  assert.equal(report.offline_projection.forecast_status, "fresh");
  assert.equal(report.offline_projection.notifications_emitted, 0);

  const store = await new SqliteStore(targetDir).init();
  t.after(() => store.close());
  assert.equal(store.quickCheck().ok, true);

  // Verify 0.2.3 signal preserved verbatim without semantic_policy_hash
  const [migratedLegacySig] = await store.allByRefs("normalized_signal", [
    { record_id: legacy023Sig.record_id, revision: 1 },
  ]);
  assert.ok(migratedLegacySig, "Referenced 0.2.3 signal must be migrated");
  assert.equal(migratedLegacySig.producer.version, "0.2.3");
  assert.equal(migratedLegacySig.data.extraction.semantic_policy_hash, undefined);

  // Verify 0.1.0 -> 0.3.1 -> 0.3.2 reset_outcome revision chain and is_latest = rev 3
  const allMigratedOutcomes = await store.all("reset_outcome", { latestOnly: false });
  const targetOutcomeChain = allMigratedOutcomes.filter(
    (o) => o.record_id === currentConfirmed.record_id,
  );
  assert.deepEqual(targetOutcomeChain.map((o) => o.revision), [1, 2, 3]);
  assert.equal(targetOutcomeChain[0].producer.version, "0.1.0");
  assert.equal(targetOutcomeChain[0].data.event_identity, undefined);
  assert.equal(targetOutcomeChain[1].producer.version, "0.3.1");
  assert.equal(targetOutcomeChain[2].producer.version, currentConfirmed.producer.version);
  assert.equal(targetOutcomeChain[2].data.event_identity, currentConfirmed.data.event_identity);

  const latestOutcomes = await store.all("reset_outcome", { latestOnly: true });
  const latestForChain = latestOutcomes.filter(
    (o) => o.record_id === currentConfirmed.record_id,
  );
  assert.equal(latestForChain.length, 1);
  assert.equal(latestForChain[0].revision, 3);

  // Verify duplicate (record_id, revision) event_candidate last-line-wins folding
  const dupChainAll = (await store.all("event_candidate", { latestOnly: false })).filter(
    (c) => c.record_id === dupChainId,
  );
  assert.deepEqual(
    dupChainAll.map((c) => c.revision),
    [1, 2, 3, 4, 5, 6, 7, 8, 9, 10],
  );
  assert.equal(
    dupChainAll[8].data.as_of,
    "2026-07-25T09:04:00.000Z",
    "Mid-chain duplicate rev 9 must resolve via last-line-wins",
  );
  const dupChainLatest = (await store.all("event_candidate", { latestOnly: true })).filter(
    (c) => c.record_id === dupChainId,
  );
  assert.equal(dupChainLatest.length, 1);
  assert.equal(dupChainLatest[0].revision, 10);

  const dupLatestOnly = (await store.all("event_candidate", { latestOnly: true })).filter(
    (c) => c.record_id === dupLatestId,
  );
  assert.equal(dupLatestOnly.length, 1);
  assert.equal(dupLatestOnly[0].revision, 2);
  assert.equal(
    dupLatestOnly[0].data.as_of,
    "2026-07-26T02:15:00.000Z",
    "Latest-revision duplicate must resolve via last-line-wins",
  );

  // Post-migration live collector round runs cleanly with zero duplicate notifications
  const liveTick = await collectAndProject(store, targetConfig, {
    now: addHours(fixture.now, 1 / 6),
    collect: false,
    process: true,
    projectNotifications: true,
    s3Sync: false,
    logger: { info() {}, warn() {}, error() {} },
  });
  assert.equal(liveTick.status, "completed");
  assert.equal(liveTick.notifications.events.length, 0);
});
