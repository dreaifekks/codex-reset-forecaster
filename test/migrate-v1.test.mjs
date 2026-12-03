import assert from "node:assert/strict";
import fs from "node:fs/promises";
import http from "node:http";
import os from "node:os";
import path from "node:path";
import test from "node:test";
import { loadConfig } from "../src/core/config.mjs";
import {
  CALIBRATION_PROFILES_SCHEMA_VERSION,
  UI_NOTIFICATION_HORIZON_HOURS,
} from "../src/core/calibration-contract.mjs";
import { hashLabel } from "../src/core/hash.mjs";
import { addHours } from "../src/core/time.mjs";
import { generateDemoHistory } from "../src/demo/history.mjs";
import {
  MODEL_VERSION_PREFIX,
  modelReleaseFromVersion,
} from "../src/model/model-version.mjs";
import {
  PORTABLE_MODEL_SCHEMA_VERSION,
  RIDGE_ARCHITECTURE,
  assertPortableModel,
} from "../src/model/portable-model.mjs";
import { trainChallenger } from "../src/model/training.mjs";
import { migrateV1ToV2 } from "../src/operators/migrate-v1.mjs";
import { collectAndProject } from "../src/pipeline/collect-and-project.mjs";
import { processRecords } from "../src/pipeline/run.mjs";
import { FixtureProvider } from "../src/providers/fixture-provider.mjs";
import { rawObservationFromItem } from "../src/providers/raw.mjs";
import { normalizationVersionKey } from "../src/pipeline/extract.mjs";
import { SqliteStore } from "../src/store/sqlite-store.mjs";
import { createPublishedReader } from "../src/store/published-reader.mjs";
import { publicationDeliveryKey } from "../src/notifications/ledger.mjs";
import { ForecasterClient } from "../src/telegram/client.mjs";
import { createRequestHandler } from "../src/web/app.mjs";

async function writeJson(filePath, value) {
  await fs.mkdir(path.dirname(filePath), { recursive: true });
  await fs.writeFile(filePath, `${JSON.stringify(value, null, 2)}\n`, "utf8");
}

function makePublicationEvent(sequence, emittedAt) {
  const event = {
    schema_version: "publication-event/1",
    sequence,
    revision: 1,
    supersedes: null,
    event_id: `pub_${String(sequence).padStart(64, "0")}`,
    event_type: "forecast.reset_watch.opened.v1",
    entity_key: `watch:${sequence}`,
    topic: "experimental_probability",
    experimental: true,
    emitted_at: emittedAt,
    expires_at: addHours(new Date(emittedAt), 1).toISOString(),
    supersedes_event_id: null,
    policy: {
      version: "publication-policy/2",
      hash: `sha256:${"a".repeat(64)}`,
    },
    source: {
      prediction_ref: { record_id: `pred_v1_${sequence}`, revision: 1 },
      signal_ref: null,
      outcome_ref: null,
      verification_ref: null,
    },
    report: {
      default_delivery: false,
      serving_stage: "validated",
      summary: `Event ${sequence}`,
    },
    title: `Codex reset watch ${sequence}`,
    summary: `Watch #${sequence}`,
    url: "https://codexreset.example/",
    notification: {
      title: `Codex reset watch ${sequence}`,
      body: `Watch #${sequence}`,
      url: "https://codexreset.example/",
      tag: `watch-${sequence}`,
    },
  };
  event.delivery_key = publicationDeliveryKey(event);
  return event;
}

function makeForecastInput(sequence, emittedAt) {
  const hexId = sequence.toString(16).padStart(64, "0");
  return {
    schema_version: "notification-forecast-input/2",
    input_id: `forecast_input_${hexId}`,
    sequence,
    emitted_at: emittedAt,
    expires_at: addHours(new Date(emittedAt), 1).toISOString(),
    prediction_ref: { record_id: `pred_v1_inp_${sequence}`, revision: 1 },
    prediction_hash: hashLabel({ sequence, emittedAt }),
    issued_at: emittedAt,
    knowledge_cutoff: emittedAt,
    horizon: {
      start: addHours(new Date(emittedAt), 1).toISOString(),
      end: addHours(new Date(emittedAt), 169).toISOString(),
    },
    serving_stage: "provisional",
    probabilities: Array.from({ length: 168 }, (_, i) =>
      Math.min(0.99, (i + 1) / 300)
    ),
    outcome_revision_gate: {
      revision_token: "rev-gate-1",
      latest_known_at: "2026-07-20T00:00:00.000Z",
      closes_episode: false,
      current_outcomes: [],
    },
  };
}

function makeV1CalibrationSnapshot(
  now,
  modelRelease,
  { corruptGenerationHorizon = null } = {},
) {
  return {
    schema_version: "probability-profile-snapshot/1",
    generated_at: now.toISOString(),
    profiles: UI_NOTIFICATION_HORIZON_HOURS.map((horizonHours) => {
      const genHash = `sha256:${"e".repeat(64)}`;
      const horizonCutoff = addHours(now, -(horizonHours % 5)).toISOString();
      return {
        horizon_hours: horizonHours,
        context_generation_hash: genHash,
        cached_at: now.toISOString(),
        expires_at: addHours(now, 1).toISOString(),
        profile: {
          schema_version: "notification-threshold-calibration/1",
          status: "available",
          horizon_hours: horizonHours,
          model_release: modelRelease,
          evaluation_cutoff: horizonCutoff,
          sample_count: 100,
          event_count: 4,
          distribution_summary: { mean_probability: 0.12 },
          points: [{ probability: 0.5, sample_count_above: 20, confidence_above: 0.2 }],
          lineage: {
            context_generation_hash: corruptGenerationHorizon === horizonHours
              ? `sha256:${"f".repeat(64)}`
              : genHash,
          },
        },
      };
    }),
  };
}

test("migrate-v1 handles real production v1 layout (records/, nested blob://, bad 0.1.0 champion + valid 0.3.2 challenger, 28-item calibration array, stream/2, process:true zero-duplicate ticks)", async (t) => {
  const workDir = await fs.mkdtemp(path.join(os.tmpdir(), "reset-migrate-v1-real-"));
  t.after(() => fs.rm(workDir, { recursive: true, force: true }));

  const seedDir = path.join(workDir, "seed-v2");
  const v1Dir = path.join(workDir, "v1-source");
  const v2Dir = path.join(workDir, "v2-target");

  const now = new Date("2026-07-22T18:00:00.000Z");
  const config = await loadConfig({
    overrides: {
      providers: {
        x: { enabled: true },
        rsshub_x_timeline: { enabled: false },
      },
      runtime: {
        data_dir: v2Dir,
        provisional_bootstrap: { enabled: true, minimum_outcomes: 3 },
        publication: { enabled: true },
      },
      model: {
        max_iterations: 450,
        minimum_outcomes: 3,
        outcome_coverage_providers: ["x"],
      },
    },
  });

  // Seed authentic canonical facts + valid 0.3.2 challenger model
  const seedStore = await new SqliteStore(seedDir).init();
  await new FixtureProvider({
    items: generateDemoHistory({ now, days: 42 }),
    name: "x",
    now: () => now,
  }).collect(seedStore);
  await processRecords(seedStore, config, { now });
  const legacyTrained = await trainChallenger(seedStore, config, {
    trainingCutoff: now,
  });
  const modelRelease =
    modelReleaseFromVersion(legacyTrained.model.model_version) ?? MODEL_VERSION_PREFIX;

  // Build authentic production v1 directory structure: records/, audit/, blobs/, state/, models/, indexes/
  await fs.mkdir(path.join(v1Dir, "records"), { recursive: true });
  await fs.mkdir(path.join(v1Dir, "audit"), { recursive: true });
  await fs.mkdir(path.join(v1Dir, "blobs"), { recursive: true });
  await fs.mkdir(path.join(v1Dir, "state"), { recursive: true });
  await fs.mkdir(path.join(v1Dir, "models", "artifacts"), { recursive: true });
  await fs.mkdir(path.join(v1Dir, "indexes"), { recursive: true });

  // Dump canonical records into <v1Dir>/records/<type>.jsonl (with truncated tail on raw_observation!)
  for (const type of [
    "raw_observation",
    "normalized_signal",
    "event_candidate",
    "reset_outcome",
  ]) {
    const records = await seedStore.all(type, { latestOnly: false });
    if (records.length > 0 || type === "raw_observation") {
      let content = records.map((rec) => `${JSON.stringify(rec)}\n`).join("");
      if (type === "raw_observation") {
        content += '{"record_id":"obs_power_loss_half_line","broken":true';
      }
      await fs.writeFile(path.join(v1Dir, "records", `${type}.jsonl`), content, "utf8");
    }
  }

  // Copy seed blobs and also construct 3-level nested blob:// chain referenced by coverage_assertion + coverage-candidates
  await fs.cp(seedStore.blobsDir, path.join(v1Dir, "blobs"), { recursive: true });
  const snapHash = "1".repeat(64);
  const obsHash = "2".repeat(64);
  const attHash = "3".repeat(64);
  const candSnapHash = "4".repeat(64);
  const candObsHash = "5".repeat(64);

  await writeJson(
    path.join(v1Dir, "blobs", "historical_monitor-archive-snapshots", `${snapHash}.json`),
    { source_url: "https://codex-resets.com/", coverage_grid: [{ date: "2026-07-20", count: 0 }] },
  );
  await writeJson(
    path.join(v1Dir, "blobs", "historical_monitor-coverage-observations", `${obsHash}.json`),
    {
      observation_version: "historical-daily-ledger-observation/1",
      archive_snapshot_ref: `blob://historical_monitor-archive-snapshots/${snapHash}.json`,
    },
  );
  await writeJson(
    path.join(v1Dir, "blobs", "historical_monitor-coverage-attestations", `${attHash}.json`),
    {
      evidence_version: "historical-daily-ledger-evidence/1",
      archive_snapshot_ref: `blob://historical_monitor-archive-snapshots/${snapHash}.json`,
      stability_observation: {
        ref: `blob://historical_monitor-coverage-observations/${obsHash}.json`,
      },
    },
  );
  await writeJson(
    path.join(v1Dir, "blobs", "historical_monitor-archive-snapshots", `${candSnapHash}.json`),
    { source_url: "https://codex-resets.com/", coverage_grid: [{ date: "2026-07-21", count: 0 }] },
  );
  await writeJson(
    path.join(v1Dir, "blobs", "historical_monitor-coverage-observations", `${candObsHash}.json`),
    {
      observation_version: "historical-daily-ledger-observation/1",
      archive_snapshot_ref: `blob://historical_monitor-archive-snapshots/${candSnapHash}.json`,
    },
  );
  await writeJson(
    path.join(v1Dir, "state", "historical-monitor-coverage-candidates.json"),
    {
      schema_version: "historical-monitor-coverage-candidates/1",
      candidates: {
        "2026-07-21": {
          first_observation_ref: `blob://historical_monitor-coverage-observations/${candObsHash}.json`,
        },
      },
    },
  );

  // Append an extra coverage_assertion referencing the 3-level attestation blob:// chain
  const covSeedRecords = await seedStore.allAudit("coverage_assertion");
  const covSeedText = covSeedRecords.map((rec) => `${JSON.stringify(rec)}\n`).join("");
  const nestedCovAssertion = {
    assertion_id: "cov_nested_blob_chain",
    revision: 1,
    supersedes: null,
    provider: "historical_monitor",
    start: "2026-07-20T00:00:00.000Z",
    end: "2026-07-21T00:00:00.000Z",
    mode: "authoritative_daily_tibo_ledger",
    adequacy: "negative_label_eligible",
    evidence_refs: [
      {
        ref: `blob://historical_monitor-coverage-attestations/${attHash}.json`,
        sha256: `sha256:${"a".repeat(64)}`,
        method: "contiguous_daily_grid+x_oembed+snowflake",
        exhausted_at: "2026-07-22T12:00:00.000Z",
      },
    ],
    rationale: "nested blob closure check",
    asserted_at: "2026-07-22T12:00:00.000Z",
    replay_available_at: null,
  };
  await fs.writeFile(
    path.join(v1Dir, "audit", "coverage_assertion.jsonl"),
    `${covSeedText}${JSON.stringify(nestedCovAssertion)}\n`,
    "utf8",
  );

  // Heavy v1 bloat that must be dropped
  await fs.writeFile(path.join(v1Dir, "records", "feature_snapshot.jsonl"), `${"x".repeat(200_000)}\n`);
  await fs.writeFile(path.join(v1Dir, "records", "prediction.jsonl"), `${"p".repeat(100_000)}\n`);
  await fs.writeFile(path.join(v1Dir, "records", "prediction_settlement.jsonl"), `${"s".repeat(20_000)}\n`);
  await fs.writeFile(path.join(v1Dir, "indexes", "feature_snapshot.exact.jsonl"), `${"i".repeat(50_000)}\n`);
  await fs.mkdir(path.join(v1Dir, "blobs", "issued-evaluation"), { recursive: true });
  await fs.writeFile(
    path.join(v1Dir, "blobs", "issued-evaluation", "giant.json"),
    `${JSON.stringify({ pad: "z".repeat(300_000) })}\n`,
  );

  // Real prod model layout: broken 0.1.0 champion.json + valid 0.3.2 challenger.json!
  await writeJson(path.join(v1Dir, "models", "champion.json"), {
    artifact_version: "reset-model-artifact/0.1.0",
    model_version: "reset-model/0.1.0-broken",
    artifact_hash: "f".repeat(64),
    feature_schema_version: "reset-features/0.1.0",
    feature_names: ["legacy_feature_only"],
    weights: [-4, 0.1],
    means: [0],
    scales: [1],
    converged: true,
  });
  await writeJson(path.join(v1Dir, "models", "challenger.json"), legacyTrained.model);

  // Incompatible old 0.2.1 champion-evaluation.json & stale 0.3.0 walk-forward-summary.json
  await writeJson(path.join(v1Dir, "state", "champion-evaluation.json"), {
    evaluation_version: "reset-evaluation/0.2.1",
    mode: "walk_forward",
    generated_at: "2026-05-01T00:00:00.000Z",
    provenance: {
      model_contract_hash: `sha256:${"0".repeat(64)}`,
      evaluation_contract_hash: `sha256:${"0".repeat(64)}`,
      feature_schema_version: "reset-features/0.2.0",
    },
    candidate: {
      model_version: "reset-model/0.1.0-broken",
      artifact_hash: "f".repeat(64),
    },
    metrics: { evaluated_windows: 2000, evaluated_events: 25, event_window_recall: 0.9 },
    gate: { passed: true },
  });
  await writeJson(path.join(v1Dir, "state", "walk-forward-summary.json"), {
    evaluation_version: "reset-evaluation/0.3.0",
    mode: "walk_forward",
    generated_at: "2026-07-01T00:00:00.000Z",
    provenance: {
      model_contract_hash: `sha256:${"1".repeat(64)}`,
      evaluation_contract_hash: `sha256:${"2".repeat(64)}`,
      feature_schema_version: config.feature_schema_version,
    },
    candidate: {
      model_version: legacyTrained.model.model_version,
      artifact_hash: legacyTrained.model.artifact_hash,
    },
    metrics: { evaluated_windows: 500, evaluated_events: 5 },
    gate: { passed: false },
  });

  // Provider state + delivery state
  await writeJson(path.join(v1Dir, "state", "x-provider.json"), {
    last_success_at: now.toISOString(),
    last_error: null,
  });
  await writeJson(path.join(v1Dir, "state", "rsshub-x-timeline-provider.json"), {
    last_success_at: now.toISOString(),
    last_error: null,
    cursor_status_id: "2075657265508647008",
  });
  await writeJson(path.join(v1Dir, "state", "traffic-monitor.json"), {
    schema_version: "traffic-monitor/1",
    next_alert_sequence: 4,
    alerts: [],
    buckets: [],
  });
  await writeJson(path.join(v1Dir, "state", "web-push.json"), {
    schema_version: "web-push-state/1",
    subscriptions: {},
  });

  // Real v1 publication-event.jsonl (cursor = 3) + valid publication-projection-state/1 seeded with migrated outcomes
  const v1Events = [
    makePublicationEvent(1, "2026-07-22T15:00:00.000Z"),
    makePublicationEvent(2, "2026-07-22T16:00:00.000Z"),
    makePublicationEvent(3, "2026-07-22T17:00:00.000Z"),
  ];
  await fs.writeFile(
    path.join(v1Dir, "audit", "publication-event.jsonl"),
    `${v1Events.map((e) => JSON.stringify(e)).join("\n")}\n`,
    "utf8",
  );
  await writeJson(path.join(v1Dir, "state", "publication-projection.json"), {
    schema_version: "publication-projection-state/1",
    initialized_at: now.toISOString(),
    updated_at: now.toISOString(),
    policy_hash: `sha256:${"b".repeat(64)}`,
    outcomes: {},
    seen_authority_signal_refs: [],
    active_authority_signal_ref: null,
    probability_watch: { active: false },
    last_prediction_ref: null,
  });

  // Real v1 state/notification-forecast-inputs.json (notification-forecast-input-stream/2, seq 11665..11678, next=11679)
  const v1Inputs = Array.from({ length: 14 }, (_, idx) =>
    makeForecastInput(
      11665 + idx,
      new Date(Date.UTC(2026, 6, 22, 10, idx * 10)).toISOString(),
    )
  );
  await writeJson(path.join(v1Dir, "state", "notification-forecast-inputs.json"), {
    schema_version: "notification-forecast-input-stream/2",
    next_sequence: 11679,
    last_input_id: v1Inputs.at(-1).input_id,
    outcome_revision_gate: v1Inputs.at(-1).outcome_revision_gate,
    inputs: v1Inputs,
  });

  // Real v1 state/probability-profile-snapshot.json (28-element array matching 0.3.2 release)
  await writeJson(
    path.join(v1Dir, "state", "probability-profile-snapshot.json"),
    makeV1CalibrationSnapshot(now, modelRelease),
  );

  // Snapshot source raw_observation.jsonl to verify source is NEVER mutated
  const sourceRawPath = path.join(v1Dir, "records", "raw_observation.jsonl");
  const sourceRawBefore = await fs.readFile(sourceRawPath, "utf8");

  const report = await migrateV1ToV2({
    sourceDir: v1Dir,
    targetDir: v2Dir,
    config,
    now,
  });

  // 1. Source untouched, truncated tail dropped, bloat stripped
  assert.equal(await fs.readFile(sourceRawPath, "utf8"), sourceRawBefore);
  assert.ok(report.canonical.raw_observation.dropped_trailing_bytes > 0);
  assert.ok(report.canonical.raw_observation.records > 0);
  assert.ok(report.canonical.reset_outcome.records >= 3);
  assert.ok(report.target_bytes < report.source_bytes);
  for (const forbidden of [
    "feature_snapshot.jsonl",
    "prediction.jsonl",
    "prediction_settlement.jsonl",
    "indexes",
    "canonical/blobs/issued-evaluation",
  ]) {
    await assert.rejects(fs.stat(path.join(v2Dir, forbidden)));
  }

  // 2. Recursive 3-level blob:// closure copied + historical-monitor-coverage-candidates.json copied
  assert.ok(report.other_states_copied.includes("historical-monitor-coverage-candidates.json"));
  for (const expectedBlob of [
    `canonical/blobs/historical_monitor-coverage-attestations/${attHash}.json`,
    `canonical/blobs/historical_monitor-coverage-observations/${obsHash}.json`,
    `canonical/blobs/historical_monitor-archive-snapshots/${snapHash}.json`,
    `canonical/blobs/historical_monitor-coverage-observations/${candObsHash}.json`,
    `canonical/blobs/historical_monitor-archive-snapshots/${candSnapHash}.json`,
  ]) {
    assert.equal((await fs.stat(path.join(v2Dir, expectedBlob))).isFile(), true);
  }

  // 3. Broken 0.1.0 champion skipped, valid 0.3.2 challenger migrated as provisional portable-model/1
  assert.equal(report.skipped_models.length, 1);
  assert.equal(report.skipped_models[0].file, "champion.json");
  assert.equal(report.active_model.source, "challenger.json");
  assert.equal(report.active_model.validation_status, "provisional");

  const v2Store = await new SqliteStore(v2Dir).init();
  t.after(() => {
    seedStore.close();
    v2Store.close();
  });
  const activeModel = await v2Store.readActiveModel();
  assert.equal(activeModel.schema_version, PORTABLE_MODEL_SCHEMA_VERSION);
  assert.equal(activeModel.architecture, RIDGE_ARCHITECTURE);
  assert.equal(activeModel.validation_status, "provisional");
  assertPortableModel(activeModel, {
    featureNames: legacyTrained.model.feature_names,
    featureSchemaVersion: config.feature_schema_version,
  });

  // 4. Incompatible old evaluation summaries NOT rebranded onto new model; 28-horizon calibration migrated
  assert.equal(report.evaluation_summary_migrated, false);
  assert.equal(report.skipped_evaluations.length, 2);
  assert.equal(await v2Store.readPublishedJson("evaluation-summary", null), null);

  assert.equal(report.calibration_profiles_migrated, true);
  const calProfiles = await v2Store.readPublishedJson("calibration-profiles");
  assert.equal(calProfiles.schema_version, CALIBRATION_PROFILES_SCHEMA_VERSION);
  assert.equal(calProfiles.model_release, modelRelease);
  assert.equal(Object.keys(calProfiles.horizons).length, 28);
  // Each horizon preserves its own evaluation_cutoff (not overwritten by last array element)
  for (const h of UI_NOTIFICATION_HORIZON_HOURS) {
    const expectedCutoff = addHours(now, -(h % 5)).toISOString();
    assert.equal(calProfiles.horizons[String(h)].evaluation_cutoff, expectedCutoff);
    assert.equal(calProfiles.evaluation_cutoffs_by_horizon[String(h)], expectedCutoff);
  }
  assert.equal(calProfiles.evaluation_cutoff, now.toISOString());

  // 5. Delivery files migrated
  const deliveryTraffic = JSON.parse(
    await fs.readFile(path.join(v2Dir, "delivery", "traffic-monitor.json"), "utf8"),
  );
  assert.equal(deliveryTraffic.next_alert_sequence, 4);
  assert.ok(report.delivery_migrated.includes("web-push.json"));

  // 6. forecaster-web serves 200 immediately + ForecasterClient uses real `horizonHours` + TWO real process:true rounds emit ZERO duplicate events!
  const publishedReader = createPublishedReader(v2Dir);
  const server = http.createServer(createRequestHandler({
    publishedReader,
    config,
    now: () => now,
  }));
  await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
  t.after(() => new Promise((resolve) => server.close(resolve)));
  const baseUrl = `http://127.0.0.1:${server.address().port}`;

  const client = new ForecasterClient({ apiBase: baseUrl });
  const health = await client.getHealth();
  assert.equal(health.http_status, 200);
  assert.equal(health.display_available, true);
  assert.equal(health.forecast.status, "fresh");

  // Pre-migration cursors: events after=3, forecast-inputs after=11678
  const eventsPage0 = await client.getNotificationEvents(3);
  assert.deepEqual(eventsPage0.events, []);
  assert.equal(eventsPage0.cursor, "3");

  const inputsPage0 = await client.getForecastInputs(11678, { horizonHours: [4, 24] });
  assert.deepEqual(inputsPage0.inputs, []);
  assert.equal(inputsPage0.cursor, "11678");

  // Run TWO real collector rounds with process: true -> zero duplicate publication events, seamless forecast-input sequence 11679 -> 11680!
  for (const [offsetHours, expectedSeq] of [[0.5, 11679], [1.0, 11680]]) {
    const tick = addHours(now, offsetHours);
    await v2Store.writeState("x-provider", {
      last_success_at: tick.toISOString(),
      last_error: null,
    });
    await collectAndProject(v2Store, config, {
      now: tick,
      collect: false,
      process: true,
      projectNotifications: true,
    });
    const evPage = await client.getNotificationEvents(3);
    assert.deepEqual(
      evPage.events,
      [],
      `process:true round at +${offsetHours}h must emit zero duplicate publication events`,
    );
    assert.equal(evPage.cursor, "3");

    const inPage = await client.getForecastInputs(expectedSeq - 1, {
      horizonHours: [4, 24],
    });
    assert.equal(inPage.inputs.length, 1);
    assert.equal(inPage.inputs[0].sequence, expectedSeq);
    assert.deepEqual(
      inPage.inputs[0].horizon_probabilities.map((p) => p.horizon_hours),
      [4, 24],
    );
    assert.equal(inPage.cursor, String(expectedSeq));
  }
});

test("migrate-v1 rejects mid-file corrupt JSON, missing required coverage blobs, empty source dirs, and handles mismatched calibration release and legacy /1 input streams", async (t) => {
  const workDir = await fs.mkdtemp(path.join(os.tmpdir(), "reset-migrate-v1-edges-"));
  t.after(() => fs.rm(workDir, { recursive: true, force: true }));
  const now = new Date("2026-07-22T18:00:00.000Z");
  const config = await loadConfig({
    overrides: {
      providers: { x: { enabled: true }, rsshub_x_timeline: { enabled: false } },
      runtime: { provisional_bootstrap: { enabled: true, minimum_outcomes: 3 } },
      model: { max_iterations: 450, minimum_outcomes: 3, outcome_coverage_providers: ["x"] },
    },
  });

  // A. Wrong/empty source directory fails fast instead of silently migrating an empty DB
  const emptySrc = path.join(workDir, "empty-src");
  await fs.mkdir(emptySrc, { recursive: true });
  await assert.rejects(
    migrateV1ToV2({ sourceDir: emptySrc, targetDir: path.join(workDir, "empty-dst"), config, now }),
    /not look like a valid v1 data directory/,
  );

  // B. Mid-file corrupt complete JSONL line (terminated by '\n') throws with line number
  const corruptMidSrc = path.join(workDir, "corrupt-mid-src");
  await fs.mkdir(path.join(corruptMidSrc, "records"), { recursive: true });
  await fs.writeFile(
    path.join(corruptMidSrc, "records", "raw_observation.jsonl"),
    '{"record_id":"obs_1","revision":1}\n{BROKEN_MID_FILE_LINE\n{"record_id":"obs_2","revision":1}\n',
    "utf8",
  );
  await assert.rejects(
    migrateV1ToV2({
      sourceDir: corruptMidSrc,
      targetDir: path.join(workDir, "corrupt-mid-dst"),
      config,
      now,
    }),
    /:2: invalid JSON in complete line/,
  );

  // C. Missing required nested coverage blob throws explicitly
  const missingBlobSrc = path.join(workDir, "missing-blob-src");
  await fs.mkdir(path.join(missingBlobSrc, "records"), { recursive: true });
  await fs.mkdir(path.join(missingBlobSrc, "audit"), { recursive: true });
  const missingAtt = "a".repeat(64);
  const missingObs = "b".repeat(64);
  await writeJson(
    path.join(missingBlobSrc, "blobs", "historical_monitor-coverage-attestations", `${missingAtt}.json`),
    { stability_observation: { ref: `blob://historical_monitor-coverage-observations/${missingObs}.json` } },
  );
  await fs.writeFile(
    path.join(missingBlobSrc, "audit", "coverage_assertion.jsonl"),
    `${JSON.stringify({
      assertion_id: "cov_missing",
      revision: 1,
      adequacy: "negative_label_eligible",
      revoked: false,
      evidence_refs: [{ ref: `blob://historical_monitor-coverage-attestations/${missingAtt}.json` }],
    })}\n`,
    "utf8",
  );
  await assert.rejects(
    migrateV1ToV2({
      sourceDir: missingBlobSrc,
      targetDir: path.join(workDir, "missing-blob-dst"),
      config,
      now,
    }),
    /Required coverage evidence blob\(s\) missing/,
  );

  // D. Legacy /1 notification-forecast-inputs.json + mismatched calibration model_release
  const seedDir = path.join(workDir, "seed-legacy");
  const seedStore = await new SqliteStore(seedDir).init();
  await new FixtureProvider({
    items: generateDemoHistory({ now, days: 42 }),
    name: "x",
    now: () => now,
  }).collect(seedStore);
  await processRecords(seedStore, config, { now });
  const trained = await trainChallenger(seedStore, config, { trainingCutoff: now });

  const legacySrc = path.join(workDir, "legacy-v1-src");
  const legacyDst = path.join(workDir, "legacy-v1-dst");
  await fs.mkdir(path.join(legacySrc, "records"), { recursive: true });
  await fs.mkdir(path.join(legacySrc, "audit"), { recursive: true });
  await fs.mkdir(path.join(legacySrc, "state"), { recursive: true });
  await fs.mkdir(path.join(legacySrc, "models"), { recursive: true });
  for (const type of ["raw_observation", "normalized_signal", "event_candidate", "reset_outcome"]) {
    const records = await seedStore.all(type, { latestOnly: false });
    if (records.length > 0) {
      await fs.writeFile(
        path.join(legacySrc, "records", `${type}.jsonl`),
        records.map((rec) => `${JSON.stringify(rec)}\n`).join(""),
        "utf8",
      );
    }
  }
  const legacyCovRecords = await seedStore.allAudit("coverage_assertion");
  await fs.writeFile(
    path.join(legacySrc, "audit", "coverage_assertion.jsonl"),
    legacyCovRecords.map((rec) => `${JSON.stringify(rec)}\n`).join(""),
    "utf8",
  );
  seedStore.close();
  await fs.cp(seedStore.blobsDir, path.join(legacySrc, "blobs"), { recursive: true });
  await writeJson(path.join(legacySrc, "models", "challenger.json"), trained.model);
  await writeJson(
    path.join(legacySrc, "state", "probability-profile-snapshot.json"),
    makeV1CalibrationSnapshot(now, "reset-model/0.2.0"),
  );
  await writeJson(path.join(legacySrc, "state", "notification-forecast-inputs.json"), {
    schema_version: "notification-forecast-input-stream/1",
    next_sequence: 500,
    inputs: [{ sequence: 499, legacy: true }],
  });

  const legacyReport = await migrateV1ToV2({
    sourceDir: legacySrc,
    targetDir: legacyDst,
    config,
    now,
  });
  assert.equal(legacyReport.calibration_profiles_migrated, false);
  assert.match(legacyReport.calibration_profiles_skipped_reason, /calibration_model_release_mismatch/);
  assert.equal(legacyReport.forecast_inputs.legacy_stream_reset, true);
  assert.equal(legacyReport.forecast_inputs.count, 0);
  assert.equal(legacyReport.forecast_inputs.tail_sequence, 499);
  assert.equal(legacyReport.forecast_inputs.next_sequence, 500);

  // Old cursor (< 499) receives 409 retention_gap with cursor=499; caught-up cursor (499) returns 200 []
  const reader = createPublishedReader(legacyDst);
  const server = http.createServer(createRequestHandler({ publishedReader: reader, config, now: () => now }));
  await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
  t.after(() => new Promise((resolve) => server.close(resolve)));
  const client = new ForecasterClient({ apiBase: `http://127.0.0.1:${server.address().port}` });

  const staleRes = await client.getForecastInputs(450, { horizonHours: [4] });
  assert.equal(staleRes.resetRequired, true);
  assert.equal(staleRes.resetReason, "retention_gap");
  assert.equal(staleRes.cursor, "499");
  assert.ok(staleRes.outcomeRevisionGate.current_outcomes.length >= 3);

  const caughtUp = await client.getForecastInputs(499, { horizonHours: [4] });
  assert.equal(caughtUp.resetRequired, false);
  assert.deepEqual(caughtUp.inputs, []);
  assert.equal(caughtUp.cursor, "499");

  // E. Mismatched per-horizon lineage.context_generation_hash skips calibration migration
  const badHashDst = path.join(workDir, "bad-gen-hash-dst");
  const modelRelease =
    modelReleaseFromVersion(trained.model.model_version) ?? MODEL_VERSION_PREFIX;
  await writeJson(
    path.join(legacySrc, "state", "probability-profile-snapshot.json"),
    makeV1CalibrationSnapshot(now, modelRelease, { corruptGenerationHorizon: 4 }),
  );
  const badHashReport = await migrateV1ToV2({
    sourceDir: legacySrc,
    targetDir: badHashDst,
    config,
    now,
  });
  assert.equal(badHashReport.calibration_profiles_migrated, false);
  assert.match(
    badHashReport.calibration_profiles_skipped_reason,
    /calibration_context_generation_hash_mismatch:4/,
  );

  // F. Unextracted raw_observation in v1 source must NOT get a forged current normalization cursor
  const unextractedObs = rawObservationFromItem(
    {
      provider_item_id: "2000000000000008801",
      canonical_url: "https://x.com/thsottiaux/status/2000000000000008801",
      published_at: "2026-07-22T17:45:00.000Z",
      author: { identity_id: "person_tibo_sottiaux", display_handle: "@thsottiaux" },
      content: {
        media_type: "text/plain",
        text: "Codex usage limits reset for all paid users.",
      },
    },
    {
      providerName: "rsshub_x_timeline",
      providerVersion: "0.8.0",
      config: { test: true },
      firstSeenAt: "2026-07-22T17:46:00.000Z",
      fetchedAt: "2026-07-22T17:46:00.000Z",
    },
  );
  await fs.appendFile(
    path.join(legacySrc, "records", "raw_observation.jsonl"),
    `${JSON.stringify(unextractedObs)}\n`,
    "utf8",
  );
  const cursorCheckDst = path.join(workDir, "v1-unextracted-cursor-dst");
  await migrateV1ToV2({
    sourceDir: legacySrc,
    targetDir: cursorCheckDst,
    config,
    now,
  });
  const cursorStore = await new SqliteStore(cursorCheckDst).init();
  t.after(() => cursorStore.close());
  const v1Cursors = await cursorStore.getNormalizationCursors(
    normalizationVersionKey(config),
  );
  assert.equal(
    v1Cursors.has(`${unextractedObs.record_id}@1`),
    false,
    "migrate-v1 must not forge a current normalization cursor for unextracted raw_observations",
  );
  const v1Proc = await processRecords(cursorStore, config, {
    now: new Date("2026-07-22T18:10:00.000Z"),
  });
  assert.ok(
    v1Proc.normalized.records.some(
      (s) => s.data.observation_refs[0].record_id === unextractedObs.record_id,
    ),
    "Post-migration processRecords must extract the unextracted v1 raw_observation",
  );

  // G. Without normalization.json, reply observation whose signal has parent @1 while
  //    parent @2 exists in v1 source must NOT get a forged @2 context_signature
  const v1Parent1 = rawObservationFromItem(
    {
      provider_item_id: "2000000000000088101",
      canonical_url: "https://x.com/thsottiaux/status/2000000000000088101",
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
  const v1Reply = rawObservationFromItem(
    {
      provider_item_id: "2000000000000088102",
      canonical_url: "https://x.com/user1/status/2000000000000088102",
      published_at: "2026-07-22T12:10:00.000Z",
      author: { identity_id: "person_community_1", display_handle: "@user1" },
      content: { media_type: "text/plain", text: "Same here, still seeing this." },
      native_relations: [
        {
          type: "reply",
          provider_item_id: "2000000000000088101",
          url: "https://x.com/thsottiaux/status/2000000000000088101",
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
  const v1Scratch = await new SqliteStore(path.join(workDir, "v1-reply-scratch")).init();
  t.after(() => v1Scratch.close());
  await v1Scratch.appendMany([v1Parent1, v1Reply]);
  await processRecords(v1Scratch, config, { now: new Date("2026-07-22T12:15:00.000Z") });
  const v1ReplySig1 = (await v1Scratch.all("normalized_signal")).find(
    (s) => s.data.observation_refs[0].record_id === v1Reply.record_id,
  );
  assert.ok(v1ReplySig1);
  const v1Parent2 = {
    ...structuredClone(v1Parent1),
    revision: 2,
    supersedes: { record_id: v1Parent1.record_id, revision: 1 },
    created_at: "2026-07-22T12:20:00.000Z",
    data: {
      ...structuredClone(v1Parent1.data),
      fetched_at: "2026-07-22T12:20:00.000Z",
      content: {
        ...structuredClone(v1Parent1.data.content),
        text: "Codex outage is severe and affecting multiple users across the platform.",
      },
    },
  };
  await fs.appendFile(
    path.join(legacySrc, "records", "raw_observation.jsonl"),
    [v1Parent1, v1Parent2, v1Reply].map((r) => `${JSON.stringify(r)}\n`).join(""),
    "utf8",
  );
  await fs.appendFile(
    path.join(legacySrc, "records", "normalized_signal.jsonl"),
    `${JSON.stringify(v1ReplySig1)}\n`,
    "utf8",
  );
  const replyCheckDst = path.join(workDir, "v1-reply-cursor-dst");
  const replyReport = await migrateV1ToV2({ sourceDir: legacySrc, targetDir: replyCheckDst, config, now });
  assert.equal(replyReport.deduplicated_same_revision, 0);
  assert.equal(replyReport.canonical.event_candidate.deduplicated_same_revision, 0);
  const replyStore = await new SqliteStore(replyCheckDst).init();
  t.after(() => replyStore.close());
  const replyCursors = await replyStore.getNormalizationCursors(
    normalizationVersionKey(config),
  );
  assert.equal(
    replyCursors.get(`${v1Reply.record_id}@1`)?.context_signature,
    `resolved|reply:${v1Parent1.record_id}:1`,
    "migrate-v1 must infer parent @1 signature from signal rather than forging @2",
  );
  await processRecords(replyStore, config, { now: new Date("2026-07-22T18:10:00.000Z") });
  const updatedV1ReplySig = (await replyStore.all("normalized_signal")).find(
    (s) =>
      s.data.observation_refs[0]?.record_id === v1Reply.record_id &&
      s.data.extraction.relevance.context_refs[0]?.revision === 2,
  );
  assert.ok(updatedV1ReplySig, "Post-migration processRecords must re-extract reply against parent @2");
  assert.equal(updatedV1ReplySig.data.available_at, "2026-07-22T18:10:00.000Z");
  const replyCursorsAfter = await replyStore.getNormalizationCursors(
    normalizationVersionKey(config),
  );
  assert.equal(
    replyCursorsAfter.get(`${v1Reply.record_id}@1`)?.context_signature,
    `resolved|reply:${v1Parent1.record_id}:2`,
  );
});
