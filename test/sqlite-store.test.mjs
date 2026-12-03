import assert from "node:assert/strict";
import { execFile } from "node:child_process";
import fs from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import test from "node:test";
import { promisify } from "node:util";
import { loadConfig, projectRoot } from "../src/core/config.mjs";
import { extractorContract } from "../src/core/extractor-contract.mjs";
import { hashLabel } from "../src/core/hash.mjs";
import { createRecord, producer, recordRef } from "../src/core/records.mjs";
import { prepareAsOfFeatureContext } from "../src/model/features.mjs";
import { rawObservationFromItem } from "../src/providers/raw.mjs";
import { processRecords } from "../src/pipeline/run.mjs";
import { resetReviewPolicy } from "../src/semantic-assistance/reset-review.mjs";
import {
  CANONICAL_RECORD_TYPES,
  SqliteStore,
} from "../src/store/sqlite-store.mjs";

const execFileAsync = promisify(execFile);

function makeRawObservation({
  id = "status-100",
  text = "Codex usage limits reset for all paid users.",
  publishedAt = "2026-07-20T12:00:00Z",
  fetchedAt = "2026-07-20T12:05:00Z",
  providerName = "rsshub_x_timeline",
  identityId = "person_tibo_sottiaux",
  handle = "@thsottiaux",
} = {}) {
  return rawObservationFromItem(
    {
      provider_item_id: id,
      canonical_url: `https://x.com/thsottiaux/status/${id}`,
      published_at: publishedAt,
      author: { identity_id: identityId, display_handle: handle },
      content: { media_type: "text/plain", text },
    },
    {
      providerName,
      providerVersion: "0.8.0",
      config: { test: true },
      firstSeenAt: fetchedAt,
      fetchedAt,
    },
  );
}

test("SqliteStore enforces 4 canonical types, append-only revisions, audit chains, and cursors", async (t) => {
  const dir = await fs.mkdtemp(path.join(os.tmpdir(), "reset-sqlite-core-"));
  t.after(() => fs.rm(dir, { recursive: true, force: true }));

  assert.deepEqual(CANONICAL_RECORD_TYPES, [
    "raw_observation",
    "normalized_signal",
    "event_candidate",
    "reset_outcome",
  ]);

  const store = await new SqliteStore(dir).init();
  t.after(() => store.close());

  // Legacy/non-canonical record types rejected
  await assert.rejects(() => store.all("impact_episode"), /Unsupported canonical record type/);
  await assert.rejects(() => store.all("prediction"), /Unsupported canonical record type/);

  const obs1 = makeRawObservation({ id: "2000000000000000001" });
  const r1 = await store.append(obs1);
  assert.equal(r1.inserted, true);

  // Idempotent re-append of identical revision
  const r1Dup = await store.append(obs1);
  assert.equal(r1Dup.inserted, false);

  // Conflicting payload for same (record_id, revision) rejected
  const conflicting = structuredClone(obs1);
  conflicting.data.content.text = "Mutated payload";
  await assert.rejects(() => store.append(conflicting), /Conflicting immutable revision/);

  // Non-consecutive revision rejected
  const skipRev = createRecord({
    recordType: "raw_observation",
    naturalKey: "ignored",
    createdAt: "2026-07-20T12:10:00Z",
    revision: 3,
    supersedes: recordRef(obs1),
    producer: obs1.producer,
    data: obs1.data,
  });
  skipRev.record_id = obs1.record_id;
  await assert.rejects(() => store.append(skipRev), /not consecutive/);

  // Revision 2 with mismatched supersedes rejected
  const badSupersedes = {
    ...structuredClone(obs1),
    revision: 2,
    supersedes: { record_id: "raw_wrong", revision: 1 },
  };
  await assert.rejects(() => store.append(badSupersedes), /must supersede the exact prior revision/);

  // Valid revision 2 updates is_latest cleanly
  const obs2 = {
    ...structuredClone(obs1),
    revision: 2,
    supersedes: recordRef(obs1),
    created_at: "2026-07-20T12:10:00.000Z",
    data: {
      ...structuredClone(obs1.data),
      fetched_at: "2026-07-20T12:10:00.000Z",
      content: {
        ...structuredClone(obs1.data.content),
        text: "Codex usage limits reset for all paid users (edited).",
      },
    },
  };
  const r2 = await store.append(obs2);
  assert.equal(r2.inserted, true);

  const latestOnly = await store.all("raw_observation", { latestOnly: true });
  assert.equal(latestOnly.length, 1);
  assert.equal(latestOnly[0].revision, 2);

  const allRevs = await store.all("raw_observation", { latestOnly: false });
  assert.equal(allRevs.length, 2);
  assert.deepEqual(allRevs.map((r) => r.revision), [1, 2]);

  // Indexed lookup by provider item returns latest revision
  const found = await store.findLatestByProviderItem(
    "rsshub_x_timeline",
    "2000000000000000001",
  );
  assert.equal(found?.revision, 2);

  // Audit event revision chain
  const cov1 = {
    assertion_id: "cov_1",
    revision: 1,
    supersedes: null,
    created_at: "2026-07-20T12:00:00.000Z",
    adequacy: "outcome_only",
  };
  assert.equal((await store.appendAudit("coverage_assertion", cov1)).inserted, true);
  assert.equal((await store.appendAudit("coverage_assertion", cov1)).inserted, false);
  await assert.rejects(
    () =>
      store.appendAudit("coverage_assertion", {
        ...cov1,
        adequacy: "negative_label_eligible",
      }),
    /Conflicting immutable audit revision/,
  );
  const cov2 = {
    ...cov1,
    revision: 2,
    supersedes: { assertion_id: "cov_1", revision: 1 },
    adequacy: "negative_label_eligible",
  };
  assert.equal((await store.appendAudit("coverage_assertion", cov2)).inserted, true);
  assert.equal((await store.allAudit("coverage_assertion")).length, 2);

  // Normalization cursors + cursor_generation bump on clear
  const gen0 = await store.getMeta("cursor_generation", 0);
  await store.upsertNormalizationCursors(
    "v1",
    [
      { record_id: obs1.record_id, revision: 1, context_signature: "resolved" },
      { record_id: obs2.record_id, revision: 2, context_signature: "resolved|reply:x:1" },
    ],
    "2026-07-20T12:15:00.000Z",
  );
  const cursors = await store.getNormalizationCursors("v1");
  assert.equal(cursors.size, 2);
  assert.equal(
    cursors.get(`${obs2.record_id}@2`)?.context_signature,
    "resolved|reply:x:1",
  );
  const allRefs = await store.getAllPreviouslyProcessedRefs();
  assert.ok(allRefs.has(`${obs1.record_id}@1`));
  assert.ok(allRefs.has(`${obs2.record_id}@2`));

  await store.clearNormalizationCursors("v1");
  assert.equal((await store.getNormalizationCursors("v1")).size, 0);
  assert.equal(await store.getMeta("cursor_generation", 0), gen0 + 1);
});

test("SqliteStore writeBlob deduplicates identical payloads regardless of idHint or key order and detects tamper", async (t) => {
  const dir = await fs.mkdtemp(path.join(os.tmpdir(), "reset-sqlite-blob-"));
  t.after(() => fs.rm(dir, { recursive: true, force: true }));

  const store = await new SqliteStore(dir).init();
  t.after(() => store.close());

  const refA = await store.writeBlob("historical-archive", "2026-07-20T00:00:00Z", {
    html: "<html>snapshot</html>",
    status: 200,
  });
  const refB = await store.writeBlob("historical-archive", "2026-07-20T06:00:00Z", {
    status: 200,
    html: "<html>snapshot</html>",
  });
  assert.equal(refA, refB, "Identical payloads with different idHints/key order must deduplicate to one blob");
  assert.match(refA, /^blob:\/\/historical-archive\/[a-f0-9]{64}\.json$/);

  const files = await fs.readdir(path.join(dir, "canonical", "blobs", "historical-archive"));
  assert.equal(files.length, 1);

  const readBack = await store.readBlob(refA);
  assert.deepEqual(readBack, { html: "<html>snapshot</html>", status: 200 });

  // Tamper the blob on disk -> subsequent writeBlob collision must fail closed
  const blobPath = path.join(dir, "canonical", "blobs", "historical-archive", files[0]);
  await fs.writeFile(blobPath, '{"html":"tampered","status":200}\n', "utf8");
  await assert.rejects(
    () =>
      store.writeBlob("historical-archive", "retry", {
        html: "<html>snapshot</html>",
        status: 200,
      }),
    /Immutable blob collision/,
  );
});

test("SqliteStore readOnly mode never creates missing directories and reads cleanly on 0o555 dirs", async (t) => {
  const root = await fs.mkdtemp(path.join(os.tmpdir(), "reset-sqlite-ro-"));
  t.after(() => fs.rm(root, { recursive: true, force: true }));

  // 1. Missing directory: must NOT create dir or sqlite file
  const missingDir = path.join(root, "does-not-exist");
  const missingRo = await new SqliteStore(missingDir, { readOnly: true }).init();
  t.after(() => missingRo.close());
  assert.deepEqual(await missingRo.all("raw_observation"), []);
  assert.deepEqual(await missingRo.allAudit("coverage_assertion"), []);
  assert.equal(await missingRo.findLatestByProviderItem("x", "1"), null);
  assert.equal(await missingRo.getMeta("process_watermark", null), null);
  assert.equal((await missingRo.getNormalizationCursors("v1")).size, 0);
  await assert.rejects(() => missingRo.append(makeRawObservation()), /read-only/);
  await assert.rejects(() => missingRo.setMeta("k", 1), /read-only/);
  await assert.rejects(() => missingRo.writeBlob("ns", "id", { a: 1 }), /read-only/);
  await assert.rejects(() => missingRo.writeState("k", {}), /read-only/);
  await assert.rejects(() => fs.stat(missingDir), { code: "ENOENT" });

  // 2. Populated DB in 0o555 dir (closed writer + open active WAL writer)
  const dataDir = path.join(root, "populated");
  const rwStore = await new SqliteStore(dataDir).init();
  const obs = makeRawObservation({ id: "2000000000000000099" });
  await rwStore.append(obs);
  rwStore.close();

  const canonicalDir = path.join(dataDir, "canonical");
  const dbPath = rwStore.dbPath;
  const beforeBytes = await fs.readFile(dbPath);
  const restorePerms = async () => {
    await fs.chmod(canonicalDir, 0o755).catch(() => {});
    await fs.chmod(dbPath, 0o644).catch(() => {});
  };
  await fs.chmod(dbPath, 0o444);
  await fs.chmod(canonicalDir, 0o555);
  try {
    const roStore = await new SqliteStore(dataDir, { readOnly: true }).init();
    try {
      const rows = await roStore.all("raw_observation");
      assert.equal(rows.length, 1);
      assert.equal(rows[0].record_id, obs.record_id);
      assert.equal(
        (await roStore.findLatestByProviderItem("rsshub_x_timeline", "2000000000000000099"))?.record_id,
        obs.record_id,
      );
      await assert.rejects(() => roStore.append(makeRawObservation({ id: "2" })), /read-only/);
    } finally {
      roStore.close();
    }
    const entries = await fs.readdir(canonicalDir);
    assert.ok(!entries.some((name) => name.endsWith("-wal") || name.endsWith("-shm")));
    assert.deepEqual(await fs.readFile(dbPath), beforeBytes);
  } finally {
    await restorePerms();
  }
});

test("processRecords short-circuits on idle rounds and invalidates on new records, contract changes, cursor clears, future obs, and due reset-review retries", async (t) => {
  const dir = await fs.mkdtemp(path.join(os.tmpdir(), "reset-proc-watermark-"));
  t.after(() => fs.rm(dir, { recursive: true, force: true }));

  const config = await loadConfig({
    overrides: {
      runtime: { data_dir: dir },
      providers: {
        rsshub_x_timeline: { enabled: true },
      },
    },
  });
  const store = await new SqliteStore(dir).init();
  t.after(() => store.close());

  const t0 = new Date("2026-07-20T12:10:00.000Z");
  await store.append(
    makeRawObservation({
      id: "2000000000000000101",
      publishedAt: "2026-07-20T12:00:00Z",
      fetchedAt: "2026-07-20T12:05:00Z",
    }),
  );

  // 1. Initial processRecords executes full pipeline and persists watermark without creating state/normalization.json
  const first = await processRecords(store, config, { now: t0 });
  assert.equal(first.short_circuited, false);
  assert.ok(first.normalized.normalized >= 1);
  await assert.rejects(
    () => fs.stat(path.join(dir, "state", "normalization.json")),
    { code: "ENOENT" },
  );

  // 2. Idle second round at t0 + 10m short-circuits with ZERO store.all() calls
  let allCalls = 0;
  const origAll = store.all.bind(store);
  store.all = async (...args) => {
    allCalls += 1;
    return origAll(...args);
  };
  const idle = await processRecords(store, config, {
    now: new Date("2026-07-20T12:20:00.000Z"),
  });
  assert.equal(idle.short_circuited, true);
  assert.equal(allCalls, 0, "Idle short-circuit must not scan any canonical table");
  assert.equal(idle.normalized.normalized, 0);
  assert.equal(idle.linked.linked, 0);
  assert.equal(idle.outcomes.adjudicated, 0);

  // 3. New raw_observation invalidates watermark
  await store.append(
    makeRawObservation({
      id: "2000000000000000102",
      text: "Codex released a minor update.",
      publishedAt: "2026-07-20T12:25:00Z",
      fetchedAt: "2026-07-20T12:26:00Z",
    }),
  );
  const afterNewObs = await processRecords(store, config, {
    now: new Date("2026-07-20T12:30:00.000Z"),
  });
  assert.equal(afterNewObs.short_circuited, false);
  assert.ok(allCalls > 0);

  // Immediate idle round short-circuits again
  allCalls = 0;
  const idle2 = await processRecords(store, config, {
    now: new Date("2026-07-20T12:40:00.000Z"),
  });
  assert.equal(idle2.short_circuited, true);
  assert.equal(allCalls, 0);

  // 4. Config contract change invalidates watermark
  const updatedConfig = await loadConfig({
    overrides: {
      runtime: { data_dir: dir },
      deduplication_version: `${config.deduplication_version}-test-bump`,
      providers: { rsshub_x_timeline: { enabled: true } },
    },
  });
  const afterConfigBump = await processRecords(store, updatedConfig, {
    now: new Date("2026-07-20T12:50:00.000Z"),
  });
  assert.equal(afterConfigBump.short_circuited, false);

  // 5. Clearing normalization cursors invalidates watermark
  await store.clearNormalizationCursors();
  const afterCursorClear = await processRecords(store, updatedConfig, {
    now: new Date("2026-07-20T13:00:00.000Z"),
  });
  assert.equal(afterCursorClear.short_circuited, false);

  // 6. Future raw_observation (available_at > previous processed_at) prevents premature short-circuit
  await store.append(
    makeRawObservation({
      id: "2000000000000000103",
      text: "Scheduled future observation.",
      publishedAt: "2026-07-20T13:30:00Z",
      fetchedAt: "2026-07-20T13:30:00Z",
    }),
  );
  // Process at 13:10 (obs 103 is in the future relative to 13:10)
  const beforeFuture = await processRecords(store, updatedConfig, {
    now: new Date("2026-07-20T13:10:00.000Z"),
  });
  assert.equal(beforeFuture.short_circuited, false);
  // At 13:35, hasRawObservationAfter("13:10") is true -> must NOT short-circuit
  const afterFuture = await processRecords(store, updatedConfig, {
    now: new Date("2026-07-20T13:35:00.000Z"),
  });
  assert.equal(afterFuture.short_circuited, false);
  // Now at 13:45 (past 13:35), no observations after 13:35 -> short-circuits!
  const settledFuture = await processRecords(store, updatedConfig, {
    now: new Date("2026-07-20T13:45:00.000Z"),
  });
  assert.equal(settledFuture.short_circuited, true);

  // 7. Due reset-review retry invalidates watermark
  const reviewConfig = await loadConfig({
    overrides: {
      runtime: { data_dir: dir },
      outcome_definition: {
        version: "authority-announced-platform-reset/2",
        event_semantics: "qualifying_authority_completion_statement",
        authority_identity_ids: ["person_tibo_sottiaux"],
        scope_policy: "explicit-platform-or-authority-general-codex/1",
        negative_label_policy: "authoritative_daily_ledger_absence",
      },
      providers: { rsshub_x_timeline: { enabled: true } },
      extractor: {
        semantic_assistance: { enabled: true },
        reset_review: { enabled: true },
      },
    },
  });
  const policyHash = hashLabel(resetReviewPolicy(reviewConfig));
  await store.writeState("reset-review", {
    reviews: {
      "sig_pending@1": {
        decision: "pending",
        policy_hash: policyHash,
        response_hash: null,
        attempted_at: "2026-07-20T14:00:00.000Z",
      },
    },
  });
  const initialReview = await processRecords(store, reviewConfig, {
    now: new Date("2026-07-20T14:10:00.000Z"),
  });
  assert.equal(initialReview.short_circuited, false);
  // 1 hour later (< 6h refresh interval) -> still short-circuits
  const notYetDue = await processRecords(store, reviewConfig, {
    now: new Date("2026-07-20T15:00:00.000Z"),
  });
  assert.equal(notYetDue.short_circuited, true);
  // 6+ hours later -> retry is due -> must NOT short-circuit
  const dueRetry = await processRecords(store, reviewConfig, {
    now: new Date("2026-07-20T20:05:00.000Z"),
  });
  assert.equal(dueRetry.short_circuited, false);
});

test("SqliteStore fails closed on unmigrated legacy v2 and v1 JSONL directories in writable and readOnly modes", async (t) => {
  const root = await fs.mkdtemp(path.join(os.tmpdir(), "reset-sqlite-legacy-guard-"));
  t.after(() => fs.rm(root, { recursive: true, force: true }));

  // 1. Legacy v2 directory with canonical/raw_observation.jsonl and no canonical.sqlite
  const legacyV2 = path.join(root, "legacy-v2");
  await fs.mkdir(path.join(legacyV2, "canonical"), { recursive: true });
  await fs.writeFile(
    path.join(legacyV2, "canonical", "raw_observation.jsonl"),
    `${JSON.stringify(makeRawObservation({ id: "2000000000000000301" }))}\n`,
    "utf8",
  );

  await assert.rejects(
    () => new SqliteStore(legacyV2).init(),
    (err) => err.code === "UNMIGRATED_LEGACY_JSONL" && /migrate:v2/.test(err.message),
  );
  await assert.rejects(
    () => fs.stat(path.join(legacyV2, "canonical", "canonical.sqlite")),
    { code: "ENOENT" },
  );
  await assert.rejects(
    () => new SqliteStore(legacyV2, { readOnly: true }).init(),
    (err) => err.code === "UNMIGRATED_LEGACY_JSONL" && /migrate:v2/.test(err.message),
  );
  const lazyRoV2 = new SqliteStore(legacyV2, { readOnly: true });
  await assert.rejects(
    () => lazyRoV2.all("raw_observation"),
    (err) => err.code === "UNMIGRATED_LEGACY_JSONL",
  );

  // 2. Legacy v1 directory with records/raw_observation.jsonl and no canonical.sqlite
  const legacyV1 = path.join(root, "legacy-v1");
  await fs.mkdir(path.join(legacyV1, "records"), { recursive: true });
  await fs.writeFile(
    path.join(legacyV1, "records", "raw_observation.jsonl"),
    `${JSON.stringify(makeRawObservation({ id: "2000000000000000302" }))}\n`,
    "utf8",
  );
  await assert.rejects(
    () => new SqliteStore(legacyV1).init(),
    (err) => err.code === "UNMIGRATED_LEGACY_JSONL" && /migrate:v1/.test(err.message),
  );
  await assert.rejects(
    () => new SqliteStore(legacyV1, { readOnly: true }).init(),
    (err) => err.code === "UNMIGRATED_LEGACY_JSONL" && /migrate:v1/.test(err.message),
  );
});

test("processRecords detects concurrent raw_observation or audit_events writes and never short-circuits over unprocessed inputs", async (t) => {
  const dir = await fs.mkdtemp(path.join(os.tmpdir(), "reset-proc-concurrent-"));
  t.after(() => fs.rm(dir, { recursive: true, force: true }));

  const config = await loadConfig({
    overrides: {
      runtime: { data_dir: dir },
      providers: { rsshub_x_timeline: { enabled: true } },
    },
  });
  const storeA = await new SqliteStore(dir).init();
  const storeB = await new SqliteStore(dir).init();
  t.after(() => {
    storeA.close();
    storeB.close();
  });

  // Simulate another connection inserting a new raw_observation AFTER normalizeNewObservations
  // has read raw_observation but BEFORE processRecords writes its completion watermark.
  let injected = false;
  const origAll = storeA.all.bind(storeA);
  storeA.all = async (type, opts) => {
    const rows = await origAll(type, opts);
    if (type === "raw_observation" && !injected) {
      injected = true;
      await storeB.append(
        makeRawObservation({
          id: "2000000000000000401",
          text: "Codex usage limits reset for all paid users.",
          publishedAt: "2026-07-20T12:00:00Z",
          fetchedAt: "2026-07-20T12:05:00Z",
        }),
      );
    }
    return rows;
  };

  const t1 = new Date("2026-07-20T12:10:00.000Z");
  const run1 = await processRecords(storeA, config, { now: t1 });
  assert.equal(run1.short_circuited, false);
  assert.equal(run1.normalized.normalized, 0);
  // Watermark must NOT mark the concurrent raw_observation as processed
  assert.equal(await storeA.getMeta("process_watermark", null), null);

  // Restore storeA.all and run again -> MUST NOT short-circuit and MUST extract the concurrent raw_observation
  storeA.all = origAll;
  const run2 = await processRecords(storeA, config, {
    now: new Date("2026-07-20T12:20:00.000Z"),
  });
  assert.equal(run2.short_circuited, false);
  assert.equal(run2.normalized.normalized, 1);

  // Third run with no new writes short-circuits cleanly
  const run3 = await processRecords(storeA, config, {
    now: new Date("2026-07-20T12:30:00.000Z"),
  });
  assert.equal(run3.short_circuited, true);

  // External audit_events write invalidates watermark
  await storeB.appendAudit("coverage_assertion", {
    assertion_id: "cov_concurrent_1",
    revision: 1,
    supersedes: null,
    created_at: "2026-07-20T12:35:00.000Z",
    adequacy: "outcome_only",
  });
  const run4 = await processRecords(storeA, config, {
    now: new Date("2026-07-20T12:40:00.000Z"),
  });
  assert.equal(run4.short_circuited, false);
});

test("prepareAsOfFeatureContext enforces observed_at <= knowledgeCutoff on mutable providerStates.last_health", async (t) => {
  const dir = await fs.mkdtemp(path.join(os.tmpdir(), "reset-feat-health-"));
  t.after(() => fs.rm(dir, { recursive: true, force: true }));
  const config = await loadConfig({
    overrides: {
      runtime: { data_dir: dir },
      model: { outcome_coverage_providers: ["x"] },
    },
  });
  const store = await new SqliteStore(dir).init();
  t.after(() => store.close());
  const cutoff = "2026-07-20T12:00:00.000Z";
  const coverageIntervals = [
    { start: "2026-07-20T00:00:00.000Z", end: "2026-07-20T12:00:00.000Z" },
  ];
  const obsBatch = Array.from({ length: 20 }, (_, idx) => {
    const published = new Date(Date.UTC(2026, 5, 1 + idx, 10, 0, 0)).toISOString();
    return makeRawObservation({
      id: `2000000000000050${String(idx).padStart(3, "0")}`,
      text: "We have reset Codex usage limits for all paid users.",
      publishedAt: published,
      fetchedAt: published,
      providerName: "x",
    });
  });
  await store.appendMany(obsBatch);
  await processRecords(store, config, { now: new Date(cutoff) });
  const [observations, signals, outcomes] = await Promise.all([
    store.all("raw_observation", { latestOnly: false }),
    store.all("normalized_signal", { latestOnly: false }),
    store.all("reset_outcome", { latestOnly: false }),
  ]);
  const expectedExtractor = extractorContract(config);

  // Future unhealthy last_health (observed_at > cutoff) MUST NOT leak into historical cutoff
  const futureCtx = prepareAsOfFeatureContext({
    config,
    knowledgeCutoff: cutoff,
    signals,
    outcomes,
    observations,
    coverageIntervals,
    expectedExtractor,
    targetScope: config.target,
    confirmationIdentityIds: new Set(["person_tibo_sottiaux"]),
    outcomeCoverageProviders: new Set(["x"]),
    providerStates: {
      x: {
        provider: "x",
        last_health: {
          ok: false,
          observed_at: "2026-07-21T12:00:00.000Z",
        },
      },
    },
  });
  assert.equal(futureCtx.dataQuality.outcome_sample_count, 20);
  assert.equal(
    futureCtx.dataQuality.out_of_distribution,
    false,
    "Future providerStates.last_health must be ignored and fall back to causal coverage",
  );

  // Causal unhealthy last_health (observed_at <= cutoff) IS honored
  const causalCtx = prepareAsOfFeatureContext({
    config,
    knowledgeCutoff: cutoff,
    signals,
    outcomes,
    observations,
    coverageIntervals,
    expectedExtractor,
    targetScope: config.target,
    confirmationIdentityIds: new Set(["person_tibo_sottiaux"]),
    outcomeCoverageProviders: new Set(["x"]),
    providerStates: {
      x: {
        provider: "x",
        last_health: {
          ok: false,
          observed_at: "2026-07-20T11:55:00.000Z",
        },
      },
    },
  });
  assert.equal(causalCtx.dataQuality.outcome_sample_count, 20);
  assert.equal(causalCtx.dataQuality.out_of_distribution, true);
});

test("SqliteStore sequential seq allocation advances via store_meta without full scans and recovers when meta key is cleared", async (t) => {
  const dir = await fs.mkdtemp(path.join(os.tmpdir(), "reset-sqlite-seq-"));
  t.after(() => fs.rm(dir, { recursive: true, force: true }));

  const store = await new SqliteStore(dir).init();
  t.after(() => store.close());

  const batch1 = Array.from({ length: 20 }, (_, i) =>
    makeRawObservation({ id: `2000000000000001${String(i).padStart(3, "0")}` }),
  );
  await store.appendMany(batch1);
  assert.equal(await store.getMeta("canonical_next_seq"), 20);

  // Clear store_meta seq key to simulate DB opened without initialized key -> recovers from MAX(seq)
  await store.deleteMeta("canonical_next_seq");
  const obs21 = makeRawObservation({ id: "2000000000000001099" });
  await store.append(obs21);
  assert.equal(await store.getMeta("canonical_next_seq"), 21);
  assert.equal((await store.recordWatermark("raw_observation")).max_seq, 21);
});

test("bare node src/cli.mjs status emits zero stderr warnings without --disable-warning", async (t) => {
  const dir = await fs.mkdtemp(path.join(os.tmpdir(), "reset-bare-cli-"));
  t.after(() => fs.rm(dir, { recursive: true, force: true }));

  const { stdout, stderr } = await execFileAsync(
    process.execPath,
    [path.join(projectRoot, "src", "cli.mjs"), "status"],
    {
      cwd: projectRoot,
      env: { ...process.env, RESET_DATA_DIR: dir },
    },
  );
  assert.equal(
    stderr,
    "",
    `Bare node src/cli.mjs status must emit empty stderr, got: ${stderr}`,
  );
  const parsed = JSON.parse(stdout);
  assert.equal(typeof parsed, "object");
});

test("SqliteStore importHistoricalRecords & importHistoricalAudit fold same-revision duplicates (last-line-wins), accept legacy schemas, bulk-insert fast, and keep online append strictly validated", async (t) => {
  const dir = await fs.mkdtemp(path.join(os.tmpdir(), "reset-sqlite-hist-import-"));
  t.after(() => fs.rm(dir, { recursive: true, force: true }));

  const store = await new SqliteStore(dir).init();
  t.after(() => store.close());

  // 1. Legacy 0.2.3 normalized_signal WITHOUT extraction.semantic_policy_hash
  const legacySignal023 = {
    schema_version: "reset-intel/0.2",
    record_type: "normalized_signal",
    record_id: "sig_legacy_023_no_policy",
    revision: 1,
    supersedes: null,
    created_at: "2026-07-01T10:00:00.000Z",
    producer: { name: "rule-claim-extractor", version: "0.2.3", config_hash: null },
    data: {
      available_at: "2026-07-01T10:00:00.000Z",
      taxonomy_version: "reset-taxonomy/0.2",
      observation_refs: [{ record_id: "obs_legacy_1", revision: 1 }],
      claim: {
        event_type: "quota_reset",
        phase: "completed",
        scope: { vendor: "openai", product: "codex", population: "platform" },
        asserted_time_range: null,
      },
      extraction: {
        model: "rule-claim-extractor",
        model_version: "0.2.3",
        prompt_version: "rules-0.2.3",
        confidence: 0.9,
      },
      provenance: {
        root_evidence_id: "root_legacy_1",
        independence_group_id: "grp_legacy_1",
        derivation: "primary_statement",
        feature_eligible: true,
      },
    },
  };

  // Online append & appendOrReuseMany MUST remain 100% strict!
  await assert.rejects(
    () => store.append(legacySignal023),
    /signal extraction semantic policy hash invalid/,
  );
  await assert.rejects(
    () => store.appendOrReuseMany([legacySignal023]),
    /signal extraction semantic policy hash invalid/,
  );

  // Historical bulk import accepts it cleanly
  const sigResult = await store.importHistoricalRecords("normalized_signal", [
    legacySignal023,
  ]);
  assert.equal(sigResult.imported, 1);
  assert.equal(sigResult.deduplicated_same_revision, 0);
  const storedSigs = await store.all("normalized_signal", { latestOnly: false });
  assert.equal(storedSigs.length, 1);
  assert.equal(storedSigs[0].record_id, legacySignal023.record_id);
  assert.equal(storedSigs[0].data.extraction.semantic_policy_hash, undefined);

  // 2. Duplicate (record_id, revision) last-line-wins folding on event_candidate
  const makeCand = (rev, asOf, createdAt = asOf) => ({
    schema_version: "reset-intel/0.2",
    record_type: "event_candidate",
    record_id: "evt_0facf4296b8ea1093745e452",
    revision: rev,
    supersedes: rev === 1 ? null : { record_id: "evt_0facf4296b8ea1093745e452", revision: rev - 1 },
    created_at: createdAt,
    producer: { name: "event-linker", version: "0.1.0", config_hash: null },
    data: {
      as_of: asOf,
      event_cluster_id: "cluster_legacy_1",
      event_type: "quota_reset",
      scope: { vendor: "openai", product: "codex", population: "platform" },
      hypothesized_time_range: null,
      evidence: [{ signal_ref: { record_id: legacySignal023.record_id, revision: 1 }, role: "supporting" }],
    },
  });
  const cand1 = makeCand(1, "2026-07-25T01:00:00.000Z");
  const cand2First = makeCand(2, "2026-07-25T02:00:00.000Z", "2026-07-25T02:00:01.000Z");
  const cand2Second = makeCand(2, "2026-07-25T02:05:00.000Z", "2026-07-25T02:05:01.000Z");
  const cand3 = makeCand(3, "2026-07-25T03:00:00.000Z");

  const candResult = await store.importHistoricalRecords("event_candidate", [
    cand1,
    cand2First,
    cand2Second,
    cand3,
  ]);
  assert.equal(candResult.imported, 3);
  assert.equal(candResult.deduplicated_same_revision, 1);

  const candLatest = await store.all("event_candidate", { latestOnly: true });
  assert.equal(candLatest.length, 1);
  assert.equal(candLatest[0].revision, 3);

  const candAll = await store.all("event_candidate", { latestOnly: false });
  assert.deepEqual(candAll.map((c) => c.revision), [1, 2, 3]);
  assert.equal(
    candAll[1].data.as_of,
    "2026-07-25T02:05:00.000Z",
    "Last-line-wins must keep the later duplicate revision payload",
  );
  const exactRev2 = await store.allByRefs("event_candidate", [
    { record_id: "evt_0facf4296b8ea1093745e452", revision: 2 },
  ]);
  assert.equal(exactRev2[0].data.as_of, "2026-07-25T02:05:00.000Z");

  // Online append after historical import still strictly rejects conflicts and allows valid rev 4
  await assert.rejects(
    () => store.append(makeCand(3, "2026-07-25T03:99:00.000Z")),
    /Canonical record validation failed|Conflicting immutable revision/,
  );
  await assert.rejects(
    () => store.append(makeCand(3, "2026-07-25T03:15:00.000Z")),
    /Conflicting immutable revision/,
  );
  const cand4 = makeCand(4, "2026-07-25T04:00:00.000Z");
  assert.equal((await store.append(cand4)).inserted, true);
  assert.equal((await store.all("event_candidate", { latestOnly: true }))[0].revision, 4);

  // 3. Audit historical bulk import folds duplicate (assertion_id, revision) and updates audit_next_seq
  const cov1First = {
    assertion_id: "cov_hist_1",
    revision: 1,
    supersedes: null,
    asserted_at: "2026-07-20T00:00:00.000Z",
    adequacy: "outcome_only",
  };
  const cov1Second = {
    assertion_id: "cov_hist_1",
    revision: 1,
    supersedes: null,
    asserted_at: "2026-07-20T00:05:00.000Z",
    adequacy: "negative_label_eligible",
  };
  const cov2 = {
    assertion_id: "cov_hist_1",
    revision: 2,
    supersedes: { assertion_id: "cov_hist_1", revision: 1 },
    asserted_at: "2026-07-20T01:00:00.000Z",
    adequacy: "negative_label_eligible",
  };
  const covResult = await store.importHistoricalAudit("coverage_assertion", [
    cov1First,
    cov1Second,
    cov2,
  ]);
  assert.equal(covResult.imported, 2);
  assert.equal(covResult.deduplicated_same_revision, 1);
  const allCov = await store.allAudit("coverage_assertion");
  assert.equal(allCov.length, 2);
  assert.equal(allCov[0].adequacy, "negative_label_eligible");
  assert.equal(await store.getMeta("audit_next_seq"), 2);

  // 4. Invalid envelopes and non-consecutive revision gaps reject and roll back atomically
  await assert.rejects(
    () =>
      store.importHistoricalRecords("raw_observation", [
        { ...makeRawObservation({ id: "bad-type" }), record_type: "normalized_signal" },
      ]),
    /does not match raw_observation/,
  );
  await assert.rejects(
    () =>
      store.importHistoricalRecords("raw_observation", [
        { ...makeRawObservation({ id: "bad-ts" }), created_at: "not-a-timestamp" },
      ]),
    /invalid created_at/,
  );
  await assert.rejects(
    () =>
      store.importHistoricalRecords("raw_observation", [
        makeRawObservation({ id: "gap-obs-1" }),
        {
          ...makeRawObservation({ id: "gap-obs-1" }),
          revision: 3,
          supersedes: { record_id: makeRawObservation({ id: "gap-obs-1" }).record_id, revision: 2 },
        },
      ]),
    /not consecutive/,
  );
  assert.equal((await store.all("raw_observation", { latestOnly: false })).length, 0);

  // 5. Read-only store rejects historical bulk imports
  const roStore = await new SqliteStore(dir, { readOnly: true }).init();
  t.after(() => roStore.close());
  await assert.rejects(
    () => roStore.importHistoricalRecords("raw_observation", [makeRawObservation({ id: "ro-1" })]),
    /read-only/,
  );
  await assert.rejects(
    () => roStore.importHistoricalAudit("coverage_assertion", [cov1First]),
    /read-only/,
  );

  // 6. Single-transaction bulk import throughput (5,000 rows well under 2 seconds)
  const bulkObs = Array.from({ length: 5000 }, (_, i) => ({
    schema_version: "reset-intel/0.2",
    record_type: "raw_observation",
    record_id: `obs_bulk_${i}`,
    revision: 1,
    supersedes: null,
    created_at: "2026-07-20T12:00:00.000Z",
    producer: { name: "fixture", version: "0.8.0", config_hash: null },
    data: {
      ingest_provider: "fixture",
      provider_item_id: `bulk-${i}`,
      fetched_at: "2026-07-20T12:00:00.000Z",
    },
  }));
  const startedAt = Date.now();
  const bulkRes = await store.importHistoricalRecords("raw_observation", bulkObs);
  const elapsedMs = Date.now() - startedAt;
  assert.equal(bulkRes.imported, 5000);
  assert.equal(bulkRes.deduplicated_same_revision, 0);
  assert.ok(elapsedMs < 2000, `Expected 5,000-row bulk import < 2000ms, took ${elapsedMs}ms`);
  assert.equal((await store.recordWatermark("raw_observation")).count, 5000);
});
