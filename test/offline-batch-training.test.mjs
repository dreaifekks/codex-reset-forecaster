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
