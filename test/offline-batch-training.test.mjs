import assert from "node:assert/strict";
import { execFile } from "node:child_process";
import fs from "node:fs/promises";
import http from "node:http";
import os from "node:os";
import path from "node:path";
import test from "node:test";
import { promisify } from "node:util";
import { loadConfig, projectRoot } from "../src/core/config.mjs";
import {
  CALIBRATION_PROFILES_SCHEMA_VERSION,
  UI_NOTIFICATION_HORIZON_HOURS,
} from "../src/core/calibration-contract.mjs";
import { generateDemoHistory } from "../src/demo/history.mjs";
import { exportTrainingBundle } from "../src/model/dataset-export.mjs";
import { trainModelBundleFromDataset } from "../src/model/batch-train.mjs";
import {
  publishModelBundle,
  reprocessCanonical,
  validateModelBundle,
} from "../src/model/batch-publish.mjs";
import {
  MLP_ARCHITECTURE,
  PORTABLE_MODEL_SCHEMA_VERSION,
  RIDGE_ARCHITECTURE,
  computePortableModelHash,
  predictPortableHazard,
} from "../src/model/portable-model.mjs";
import { collectAndProject } from "../src/pipeline/collect-and-project.mjs";
import { processRecords } from "../src/pipeline/run.mjs";
import { FixtureProvider } from "../src/providers/fixture-provider.mjs";
import { SqliteStore } from "../src/store/sqlite-store.mjs";
import { createPublishedReader } from "../src/store/published-reader.mjs";
import { createRequestHandler } from "../src/web/app.mjs";

const execFileAsync = promisify(execFile);
const PYTHON_TRAINER = path.join(projectRoot, "scripts", "train_external.py");

async function seedDemoCanonicalStore(t, days = 42) {
  const dir = await fs.mkdtemp(path.join(os.tmpdir(), "reset-batch-train-"));
  t.after(() => fs.rm(dir, { recursive: true, force: true }));
  const config = await loadConfig({
    overrides: {
      runtime: {
        data_dir: dir,
        provisional_bootstrap: { enabled: true, minimum_outcomes: 3 },
      },
      model: {
        max_iterations: 450,
        minimum_outcomes: 3,
        minimum_live_evaluation_windows: 168,
        minimum_live_evaluation_events: 2,
        outcome_coverage_providers: ["demo"],
        promotion: {
          minimum_event_window_recall: 0.5,
          top_window_hours_per_week: 36,
          require_brier_skill_above: -1,
          maximum_expected_calibration_error: 0.25,
        },
      },
    },
  });
  const store = await new SqliteStore(dir).init();
  const now = new Date("2026-07-22T18:00:00.000Z");
  await new FixtureProvider({
    items: generateDemoHistory({ now, days }),
    name: "demo",
    now: () => now,
  }).collect(store);
  await processRecords(store, config, { now });
  return { dir, store, config, now };
}

test("Plane 3 compute-agnostic protocol: Node CPU, Python NumPy linear, Python stdlib linear, and Python MLP ensemble produce cross-validated portable bundles", async (t) => {
  const { dir, store, config, now } = await seedDemoCanonicalStore(t, 42);

  // Snapshot canonical watermark before export to prove strictly read-only export
  const rawObsBefore = await store.all("raw_observation", { latestOnly: false });
  const rawWatermarkBefore = await store.recordWatermark("raw_observation");

  const datasetDir = path.join(dir, "training-bundle");
  const exported = await exportTrainingBundle(store, config, {
    outputDir: datasetDir,
    now,
  });
  assert.equal(exported.manifest.schema_version, "training-bundle/1");
  assert.equal(exported.manifest.feature_names.length, 14);
  assert.equal(exported.manifest.calibration_horizons.length, 28);
  assert.ok(exported.manifest.counts.event_intervals >= 3);
  assert.ok(exported.manifest.counts.negative_examples > 100);
  assert.deepEqual(await store.recordWatermark("raw_observation"), rawWatermarkBefore);
  assert.deepEqual(await store.all("raw_observation", { latestOnly: false }), rawObsBefore);

  // 1. Node CPU trainer -> validate -> publish -> live inference
  const nodeBundleDir = path.join(dir, "bundle-node");
  const nodeTrained = await trainModelBundleFromDataset({
    datasetDir,
    outputDir: nodeBundleDir,
    now,
  });
  assert.equal(nodeTrained.model.schema_version, PORTABLE_MODEL_SCHEMA_VERSION);
  assert.equal(nodeTrained.model.architecture, RIDGE_ARCHITECTURE);
  assert.equal(nodeTrained.model.compute_backend, "node-cpu");
  assert.equal(
    nodeTrained.model.artifact_hash,
    computePortableModelHash(nodeTrained.model),
  );
  const nodeValidated = await validateModelBundle(nodeBundleDir, config);
  assert.equal(
    nodeValidated.calibrationProfiles.schema_version,
    CALIBRATION_PROFILES_SCHEMA_VERSION,
  );
  assert.equal(
    Object.keys(nodeValidated.calibrationProfiles.horizons).length,
    UI_NOTIFICATION_HORIZON_HOURS.length,
  );

  // 2. Python external trainer (NumPy linear) -> exact SHA-256 hash parity in Node!
  const pyLinearDir = path.join(dir, "bundle-py-linear");
  const { stdout: pyLinearOut } = await execFileAsync("python3", [
    PYTHON_TRAINER,
    "--dataset",
    datasetDir,
    "--output",
    pyLinearDir,
    "--arch",
    "linear",
    "--epochs",
    "120",
  ]);
  const pyLinearReport = JSON.parse(pyLinearOut);
  assert.equal(pyLinearReport.architecture, RIDGE_ARCHITECTURE);
  const pyLinearValidated = await validateModelBundle(pyLinearDir, config);
  assert.equal(
    pyLinearValidated.model.artifact_hash,
    computePortableModelHash(pyLinearValidated.model),
    "Python js_stable_stringify SHA-256 must match Node stableStringify byte-for-byte",
  );
  const pubLinear = await publishModelBundle(store, config, {
    bundleDir: pyLinearDir,
    now,
    forceProvisional: true,
  });
  assert.equal(pubLinear.published, true);

  // 3. Python external trainer (--backend stdlib linear) -> zero third-party deps parity
  const pyStdlibDir = path.join(dir, "bundle-py-stdlib");
  const { stdout: pyStdlibOut } = await execFileAsync("python3", [
    PYTHON_TRAINER,
    "--dataset",
    datasetDir,
    "--output",
    pyStdlibDir,
    "--arch",
    "linear",
    "--backend",
    "stdlib",
    "--epochs",
    "80",
  ]);
  const pyStdlibReport = JSON.parse(pyStdlibOut);
  assert.equal(pyStdlibReport.compute_backend, "python-stdlib-cpu");
  const pyStdlibValidated = await validateModelBundle(pyStdlibDir, config);
  assert.equal(
    pyStdlibValidated.model.artifact_hash,
    computePortableModelHash(pyStdlibValidated.model),
  );

  // 4. Python external trainer (MLP + GELU + 3-member ensemble) -> publish -> collector -> web!
  const pyMlpDir = path.join(dir, "bundle-py-mlp");
  const { stdout: pyMlpOut } = await execFileAsync("python3", [
    PYTHON_TRAINER,
    "--dataset",
    datasetDir,
    "--output",
    pyMlpDir,
    "--arch",
    "mlp",
    "--hidden-dims",
    "16,8",
    "--activation",
    "gelu",
    "--ensemble",
    "3",
    "--epochs",
    "50",
  ]);
  const pyMlpReport = JSON.parse(pyMlpOut);
  assert.equal(pyMlpReport.architecture, MLP_ARCHITECTURE);
  const pyMlpValidated = await validateModelBundle(pyMlpDir, config);
  assert.equal(pyMlpValidated.model.architecture, MLP_ARCHITECTURE);
  assert.equal(pyMlpValidated.model.parameters.ensemble.length, 3);
  const mlpSmoke = predictPortableHazard(
    pyMlpValidated.model,
    Array(14).fill(0),
  );
  assert.ok(mlpSmoke.probability > 0 && mlpSmoke.probability < 1);
  assert.ok(
    Array.isArray(mlpSmoke.interval80) &&
      mlpSmoke.interval80[0] <= mlpSmoke.interval80[1],
    "3-member MLP ensemble must produce a valid 80% epistemic interval",
  );

  const pubMlp = await publishModelBundle(store, config, {
    bundleDir: pyMlpDir,
    now,
    forceProvisional: true,
  });
  assert.equal(pubMlp.published, true);

  // Collector projects MLP forecast & forecaster-web serves it + all 28 calibration horizons
  const round = await collectAndProject(store, config, {
    now,
    collect: false,
    process: false,
  });
  assert.equal(round.status, "completed");
  const prediction = round.forecast.prediction;
  assert.equal(prediction.data.model.architecture, MLP_ARCHITECTURE);
  assert.equal(prediction.data.slots.length, 168);
  for (let i = 1; i < prediction.data.slots.length; i += 1) {
    assert.ok(
      prediction.data.slots[i].reset_by_end_probability >=
        prediction.data.slots[i - 1].reset_by_end_probability - 1e-12,
      "cumulative reset probability must be monotonically non-decreasing",
    );
  }

  const publishedReader = createPublishedReader(dir);
  const server = http.createServer(createRequestHandler({
    publishedReader,
    config,
    now: () => now,
  }));
  await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
  t.after(() => new Promise((resolve) => server.close(resolve)));
  const base = `http://127.0.0.1:${server.address().port}`;

  const [forecastRes, calRes] = await Promise.all([
    fetch(`${base}/api/forecast/current`),
    fetch(`${base}/api/notification-preferences/calibration?horizon_hours=24`),
  ]);
  assert.equal(forecastRes.status, 200);
  assert.equal((await forecastRes.json()).data.model.architecture, MLP_ARCHITECTURE);
  assert.equal(calRes.status, 200);
  const cal24 = await calRes.json();
  assert.equal(cal24.horizon_hours, 24);
  assert.ok(cal24.sample_count > 0);
});

test("reprocessCanonical dry-run never mutates canonical/ and --apply runs idempotently", async (t) => {
  const { store, config, now } = await seedDemoCanonicalStore(t, 28);
  const beforeSignals = await store.all("normalized_signal", { latestOnly: false });
  const beforeWatermark = await store.recordWatermark("normalized_signal");

  const dryRun = await reprocessCanonical(store, config, { apply: false, now });
  assert.equal(dryRun.mode, "dry_run");
  assert.equal(dryRun.applied, false);
  assert.deepEqual(await store.recordWatermark("normalized_signal"), beforeWatermark);
  assert.deepEqual(await store.all("normalized_signal", { latestOnly: false }), beforeSignals);

  const applied = await reprocessCanonical(store, config, { apply: true, now });
  assert.equal(applied.mode, "apply");
  assert.equal(applied.applied, true);
  assert.equal(applied.revisions_appended.normalized_signal, 0);
});

test("reprocessCanonical --apply --baseline-notifications drains fullHistory (>14d, >4 cap) with zero emitted notifications even for <24h outcomes", async (t) => {
  const { rawObservationFromItem } = await import("../src/providers/raw.mjs");
  const { recordRef } = await import("../src/core/records.mjs");
  const { createPublicationLedger } = await import("../src/notifications/ledger.mjs");
  const { createPublicationProjector } = await import("../src/notifications/projector.mjs");
  const { createForecastInputStream } = await import("../src/notifications/forecast-input.mjs");
  const { processRecords } = await import("../src/pipeline/run.mjs");

  const directory = await fs.mkdtemp(path.join(os.tmpdir(), "reset-reprocess-baseline-"));
  t.after(() => fs.rm(directory, { recursive: true, force: true }));
  const config = await loadConfig({
    configPath: "config/tibo-authority-live.json",
    overrides: {
      runtime: {
        data_dir: directory,
        publication: { enabled: true },
      },
      extractor: {
        semantic_assistance: { enabled: true, token_file: "/unused-test-token" },
      },
    },
  });
  const store = await new SqliteStore(directory).init();
  t.after(() => store.close());

  const makeObs = (id, content, at, relations = []) => rawObservationFromItem({
    provider_item_id: id,
    canonical_url: `https://x.com/thsottiaux/status/${id}`,
    published_at: at,
    author: { identity_id: "person_tibo_sottiaux", provider_author_id: "thsottiaux", display_handle: "@thsottiaux" },
    content: { text: content, media_type: "text/plain", language: "en" },
    native_relations: relations,
  }, {
    providerName: "rsshub_x_timeline",
    providerVersion: "test",
    config: config.providers.rsshub_x_timeline,
    firstSeenAt: at,
    fetchedAt: at,
  });

  // Seed an initial pre-existing publication-projection state (simulating live production)
  await store.writeState("publication-projection", {
    schema_version: "publication-projection-state/1",
    initialized_at: "2026-09-10T00:00:00.000Z",
    updated_at: "2026-11-30T00:00:00.000Z",
    policy_hash: "sha256:" + "0".repeat(64),
    outcomes: {},
    seen_authority_signal_refs: [],
    seen_authority_fingerprints: [],
    active_authority_signal_ref: null,
    probability_watch: null,
    last_prediction_ref: null,
  });

  // 6 reset completion anchors spanning 60 days down to 1 hour before now (exceeds lookback_days=14 AND maximum_reviews_per_run=4)
  const reprocessNow = new Date("2026-12-03T09:00:00.000Z");
  const bg = makeObs("2120000000000000000", "Global Codex and ChatGPT Work resets for all paid accounts.", "2026-10-01T00:00:00.000Z");
  const bgRecent = makeObs("2120000000000000099", "Global Codex and ChatGPT Work resets for all paid accounts continue.", "2026-11-20T00:00:00.000Z");
  const dates = [
    "2026-10-05T06:00:00.000Z", // 59d ago (>14d lookback)
    "2026-10-20T06:00:00.000Z", // 44d ago (>14d lookback)
    "2026-11-22T06:00:00.000Z", // 11d ago
    "2026-11-26T06:00:00.000Z", // 7d ago
    "2026-12-01T06:00:00.000Z", // 2d ago
    "2026-12-03T08:00:00.000Z", // 1h ago (<24h deliverable window!)
  ];
  const pairs = dates.map((at, idx) => {
    const planAt = new Date(Date.parse(at) - 4 * 3_600_000).toISOString();
    const plan = makeObs(`21200000000000001${idx}0`, `Global reset #${idx + 1} landing soon.`, planAt);
    const anchor = makeObs(`21200000000000001${idx}1`, "Reset all propagated.", at, [
      { type: "quotes", provider_item_id: plan.data.provider_item_id, url: plan.data.canonical_url },
    ]);
    return { plan, anchor, bgObs: idx < 2 ? bg : bgRecent };
  });
  await store.appendMany([bg, bgRecent, ...pairs.flatMap(({ plan, anchor }) => [plan, anchor])]);

  const makeAssessor = () => ({
    requestContent: async (bundle) => {
      const pair = pairs.find(({ anchor }) => anchor.record_id === bundle.anchor_ref.record_id);
      return JSON.stringify({
        decision: "confirmed",
        subject: "Global reset",
        confidence: 0.95,
        reason: "确认完成。",
        citations: [
          { observation_ref: recordRef(pair.anchor), quote: "Reset all propagated.", purpose: "completion" },
          { observation_ref: recordRef(pair.plan), quote: pair.plan.data.content.text, purpose: "scope" },
          { observation_ref: recordRef(pair.bgObs), quote: pair.bgObs.data.content.text, purpose: "product" },
        ],
      });
    },
  });

  // Dry-run rejects baselineNotifications without apply
  await assert.rejects(
    reprocessCanonical(store, config, { apply: false, baselineNotifications: true, now: reprocessNow }),
    /requires apply=true/,
  );

  // First verify online processRecords respects lookback_days=14 & maximum_reviews_per_run=4 (reviews only 4 recent, skips 2 older >14d)
  const dryShadow = await reprocessCanonical(store, config, {
    apply: false,
    fullHistory: false,
    now: reprocessNow,
    resetReviewAssessor: makeAssessor(),
    resetReviewClock: () => reprocessNow.toISOString(),
  });
  assert.equal(dryShadow.processing_summary.reset_review.reviewed, 4);

  // Now run fullHistory apply + baselineNotifications: drains ALL 6 and emits 0 notifications!
  const applied = await reprocessCanonical(store, config, {
    apply: true,
    fullHistory: true,
    baselineNotifications: true,
    now: reprocessNow,
    resetReviewAssessor: makeAssessor(),
    resetReviewClock: () => reprocessNow.toISOString(),
  });
  assert.equal(applied.applied, true);
  assert.equal(applied.full_history, true);
  assert.equal(applied.processing_summary.reset_review.reviewed, 6);
  assert.equal(applied.processing_summary.reset_review.confirmed, 6);
  assert.equal(applied.revisions_appended.reset_outcome, 6);
  assert.equal(applied.notification_baseline.baselined, true);
  assert.equal(applied.notification_baseline.notifications_emitted, 0);
  assert.equal(applied.notification_baseline.baselined_outcomes, 6);
  assert.ok(applied.notification_baseline.outcome_revision_gate_token);

  const ledger = createPublicationLedger(store);
  assert.equal((await ledger.all()).length, 0, "no publication events may be appended during baseline reprocess");
  const projState = await store.readState("publication-projection");
  assert.equal(Object.keys(projState.outcomes).length, 6);
  const inputStream = createForecastInputStream(store, { clock: () => reprocessNow });
  const tail = await inputStream.tail();
  assert.equal(
    tail.outcome_revision_gate.revision_token,
    applied.notification_baseline.outcome_revision_gate_token,
  );

  // Subsequent normal projector tick 5 minutes later must ALSO emit 0 events for the <24h baselined outcome
  const normalProjector = createPublicationProjector({ store, config, ledger });
  const nextTick = await normalProjector.project({
    snapshot: null,
    emittedAt: new Date("2026-12-03T09:05:00.000Z"),
  });
  assert.equal(nextTick.events.length, 0);
  assert.equal((await ledger.all()).length, 0);
});

test("historical reprocess --now enforces available_at <= now and never writes outcome.known_at < signal.available_at", async (t) => {
  const { rawObservationFromItem } = await import("../src/providers/raw.mjs");
  const directory = await fs.mkdtemp(path.join(os.tmpdir(), "reset-reprocess-causal-cutoff-"));
  t.after(() => fs.rm(directory, { recursive: true, force: true }));
  const config = await loadConfig({
    configPath: "config/tibo-authority-live.json",
    overrides: {
      runtime: { data_dir: directory },
    },
  });
  const store = await new SqliteStore(directory).init();
  t.after(() => store.close());

  const delayedObservation = rawObservationFromItem({
    provider_item_id: "2120000000000000555",
    canonical_url: "https://x.com/thsottiaux/status/2120000000000000555",
    published_at: "2026-10-05T08:00:00.000Z",
    author: { identity_id: "person_tibo_sottiaux", provider_author_id: "thsottiaux", display_handle: "@thsottiaux" },
    content: { text: "We have reset Codex usage limits for all paid users.", media_type: "text/plain", language: "en" },
    native_relations: [],
  }, {
    providerName: "rsshub_x_timeline",
    providerVersion: "test",
    config: config.providers.rsshub_x_timeline,
    firstSeenAt: "2026-10-05T10:00:00.000Z",
    fetchedAt: "2026-10-05T10:00:00.000Z",
  });
  await store.append(delayedObservation);

  // At --now 09:00 (published 08:00, first fetched 10:00), must produce 0 candidates and 0 outcomes
  const beforeFetch = await reprocessCanonical(store, config, {
    apply: true,
    now: new Date("2026-10-05T09:00:00.000Z"),
  });
  assert.equal(beforeFetch.revisions_appended.event_candidate, 0);
  assert.equal(beforeFetch.processing_summary.outcomes_appended, 0);
  assert.equal((await store.all("event_candidate")).length, 0);
  assert.equal((await store.all("reset_outcome")).length, 0);

  // At --now 10:00, links and adjudicates with known_at >= signal.available_at
  const atFetch = await reprocessCanonical(store, config, {
    apply: true,
    now: new Date("2026-10-05T10:00:00.000Z"),
  });
  assert.equal(atFetch.revisions_appended.event_candidate, 1);
  assert.equal(atFetch.processing_summary.outcomes_appended, 1);
  const [signal] = await store.all("normalized_signal");
  const [outcome] = await store.all("reset_outcome");
  assert.equal(signal.data.available_at, "2026-10-05T10:00:00.000Z");
  assert.ok(Date.parse(outcome.data.known_at) >= Date.parse(signal.data.available_at));
  assert.equal(outcome.data.known_at, "2026-10-05T10:00:00.000Z");
});

test("processRecords separates evidenceCutoff (now) from processedAt (clock) so wall-clock review cannot leak future observations", async (t) => {
  const { rawObservationFromItem } = await import("../src/providers/raw.mjs");
  const { recordRef } = await import("../src/core/records.mjs");
  const { processRecords } = await import("../src/pipeline/run.mjs");

  const directory = await fs.mkdtemp(path.join(os.tmpdir(), "reset-cutoff-vs-clock-"));
  t.after(() => fs.rm(directory, { recursive: true, force: true }));
  const config = await loadConfig({
    configPath: "config/tibo-authority-live.json",
    overrides: {
      runtime: { data_dir: directory },
      extractor: {
        semantic_assistance: { enabled: true, token_file: "/unused-test-token" },
      },
    },
  });
  const store = await new SqliteStore(directory).init();
  t.after(() => store.close());

  const makeObs = (id, content, publishedAt, firstSeenAt, relations = []) => rawObservationFromItem({
    provider_item_id: id,
    canonical_url: `https://x.com/thsottiaux/status/${id}`,
    published_at: publishedAt,
    author: { identity_id: "person_tibo_sottiaux", provider_author_id: "thsottiaux", display_handle: "@thsottiaux" },
    content: { text: content, media_type: "text/plain", language: "en" },
    native_relations: relations,
  }, {
    providerName: "rsshub_x_timeline",
    providerVersion: "test",
    config: config.providers.rsshub_x_timeline,
    firstSeenAt,
    fetchedAt: firstSeenAt,
  });

  // Post A (08:30, observed 08:31): needs reset-review; clock returns 11:00 (> 10:00!)
  const planA = makeObs("2120000000000000601", "Global Codex reset landing today.", "2026-10-05T08:00:00.000Z", "2026-10-05T08:01:00.000Z");
  const anchorA = makeObs(
    "2120000000000000602",
    "Reset all propagated.",
    "2026-10-05T08:30:00.000Z",
    "2026-10-05T08:31:00.000Z",
    [{ type: "quotes", provider_item_id: planA.data.provider_item_id, url: planA.data.canonical_url }],
  );
  // Post B (published 08:00, first fetched 10:00): MUST NOT leak at --now 09:00 even when clock is 11:00!
  const futureObsB = makeObs(
    "2120000000000000603",
    "We have reset Codex usage limits for all paid users.",
    "2026-10-05T08:00:00.000Z",
    "2026-10-05T10:00:00.000Z",
  );
  await store.appendMany([planA, anchorA, futureObsB]);

  const wallClock = "2026-10-05T11:00:00.000Z";
  const assessor = {
    requestContent: async () => JSON.stringify({
      decision: "confirmed",
      subject: "Codex",
      confidence: 0.95,
      reason: "确认完成。",
      citations: [
        { observation_ref: recordRef(anchorA), quote: "Reset all propagated.", purpose: "completion" },
        { observation_ref: recordRef(planA), quote: "Global Codex reset landing today.", purpose: "scope" },
      ],
    }),
  };

  await processRecords(store, config, {
    now: new Date("2026-10-05T09:00:00.000Z"),
    resetReviewAssessor: assessor,
    resetReviewClock: () => wallClock,
  });

  const outcomes = await store.all("reset_outcome");
  assert.equal(outcomes.length, 1, "only Post A may be adjudicated at --now 09:00");
  assert.equal(outcomes[0].data.verification[0].observation_ref.record_id, anchorA.record_id);
  assert.equal(outcomes[0].data.known_at, wallClock);
  const candidates = await store.all("event_candidate");
  const candidateObsIds = new Set(
    (await store.all("normalized_signal"))
      .filter((s) => candidates.some((c) => c.data.evidence.some((e) => e.signal_ref.record_id === s.record_id)))
      .map((s) => s.data.observation_refs[0].record_id),
  );
  assert.equal(candidateObsIds.has(futureObsB.record_id), false, "10:00 observation must not link at --now 09:00");
});
