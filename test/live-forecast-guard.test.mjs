import assert from "node:assert/strict";
import fs from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import test, { after } from "node:test";
import { loadConfig } from "../src/core/config.mjs";
import { addHours } from "../src/core/time.mjs";
import { generateDemoHistory } from "../src/demo/history.mjs";
import {
  DEFAULT_LIVE_FORECAST_PROMOTION_GUARD_POLICY,
  LIVE_FORECAST_PROMOTION_GUARD_VERSION,
  assessLiveForecastPromotionGuard,
} from "../src/model/live-forecast-guard.mjs";
import { exportTrainingBundle } from "../src/model/dataset-export.mjs";
import { trainModelBundleFromDataset } from "../src/model/batch-train.mjs";
import { publishModelBundle } from "../src/model/batch-publish.mjs";
import { buildPortableRidgeModel } from "../src/model/portable-model.mjs";
import { collectAndProject } from "../src/pipeline/collect-and-project.mjs";
import { processRecords } from "../src/pipeline/run.mjs";
import { FixtureProvider } from "../src/providers/fixture-provider.mjs";
import { SqliteStore } from "../src/store/sqlite-store.mjs";

const FEATURE_NAMES = ["f0", "f1"];

function modelWith({ intercept = -3.5, weights = [0.5, 0.2] } = {}) {
  return buildPortableRidgeModel({
    feature_names: FEATURE_NAMES,
    means: [0, 0],
    scales: [1, 1],
    weights: [intercept, ...weights],
    feature_transform: { standardized_feature_clip: 3 },
    event_count: 10,
    example_count: 500,
    converged: true,
  });
}

function makeSnapshots(count = 168, row = [0.2, -0.1]) {
  const start = new Date("2026-07-29T00:00:00.000Z");
  return Array.from({ length: count }, (_, index) => ({
    slot_index: index,
    row,
    target: {
      start: addHours(start, index).toISOString(),
      end: addHours(start, index + 1).toISOString(),
    },
  }));
}

test("numerical safety guard passes valid finite monotonic hazards", () => {
  const result = assessLiveForecastPromotionGuard({
    candidate: modelWith(),
    previous: modelWith({ intercept: -3.2 }),
    snapshots: makeSnapshots(168),
    policy: DEFAULT_LIVE_FORECAST_PROMOTION_GUARD_POLICY,
  });
  assert.equal(result.schema_version, LIVE_FORECAST_PROMOTION_GUARD_VERSION);
  assert.equal(result.mode, "numerical_safety");
  assert.equal(result.passed, true);
  assert.deepEqual(result.blockers, []);
  assert.equal(result.numerical_summary.slot_count, 168);
  assert.ok(result.numerical_summary.min_hazard > 0 && result.numerical_summary.max_hazard < 1);
  assert.ok(result.numerical_summary.horizon_cumulative_probability > result.numerical_summary.rolling_4h_probability);
});

test("numerical safety guard blocks degenerate constant-0 and constant-1 hazard outputs", () => {
  const allZero = modelWith({ intercept: -1000, weights: [0, 0] });
  const zeroResult = assessLiveForecastPromotionGuard({
    candidate: allZero,
    snapshots: makeSnapshots(24),
    policy: DEFAULT_LIVE_FORECAST_PROMOTION_GUARD_POLICY,
  });
  assert.equal(zeroResult.passed, false);
  assert.ok(zeroResult.blockers.includes("degenerate_constant_hazard"));

  const allOne = modelWith({ intercept: 1000, weights: [0, 0] });
  const oneResult = assessLiveForecastPromotionGuard({
    candidate: allOne,
    snapshots: makeSnapshots(24),
    policy: DEFAULT_LIVE_FORECAST_PROMOTION_GUARD_POLICY,
  });
  assert.equal(oneResult.passed, false);
  assert.ok(oneResult.blockers.includes("degenerate_constant_hazard"));
});

test("guard policy rejects invalid configuration thresholds and non-finite snapshot features", () => {
  assert.throws(
    () => assessLiveForecastPromotionGuard({
      candidate: modelWith(),
      snapshots: makeSnapshots(24),
      policy: {
        ...DEFAULT_LIVE_FORECAST_PROMOTION_GUARD_POLICY,
        probability_ratio_denominator_floor: 0,
      },
    }),
    /supported versioned thresholds/,
  );
  assert.throws(
    () => assessLiveForecastPromotionGuard({
      candidate: modelWith(),
      snapshots: makeSnapshots(4, [Number.NaN, 0]),
      policy: DEFAULT_LIVE_FORECAST_PROMOTION_GUARD_POLICY,
    }),
    /finite/,
  );
});

const LIVE_GUARD_NOW = new Date("2026-07-29T04:00:00.000Z");
let baseSeedTemplatePromise = null;
const baseSeedTemplateDirs = [];
after(async () => {
  await Promise.all(
    baseSeedTemplateDirs.map((d) => fs.rm(d, { recursive: true, force: true })),
  );
});

function buildLiveGuardConfig(dataDir) {
  return loadConfig({ overrides: {
    runtime: { data_dir: dataDir },
    model: {
      max_iterations: 450,
      minimum_outcomes: 3,
      outcome_coverage_providers: ["demo"],
      live_forecast_promotion_guard: { enabled: true },
    },
  } });
}

async function cloneLiveGuardSeed(t, prefix) {
  if (!baseSeedTemplatePromise) {
    baseSeedTemplatePromise = (async () => {
      const tplDir = await fs.mkdtemp(path.join(
        os.tmpdir(),
        "reset-forecaster-live-guard-tpl-",
      ));
      baseSeedTemplateDirs.push(tplDir);
      const tplConfig = await buildLiveGuardConfig(tplDir);
      const tplStore = await new SqliteStore(tplDir).init();
      try {
        await new FixtureProvider({
          items: generateDemoHistory({ now: LIVE_GUARD_NOW, days: 84 }),
          name: "demo",
          now: () => LIVE_GUARD_NOW,
        }).collect(tplStore);
        await processRecords(tplStore, tplConfig, { now: LIVE_GUARD_NOW });

        const tplDatasetA = path.join(tplDir, "tmp-dataset-a");
        const tplBundleA = path.join(tplDir, "tmp-bundle-a");
        await exportTrainingBundle(tplStore, tplConfig, { outputDir: tplDatasetA, now: LIVE_GUARD_NOW });
        await trainModelBundleFromDataset({ datasetDir: tplDatasetA, outputDir: tplBundleA, now: LIVE_GUARD_NOW });
        return tplDir;
      } finally {
        tplStore.close();
      }
    })();
  }
  const tplDir = await baseSeedTemplatePromise;
  const directory = await fs.mkdtemp(path.join(os.tmpdir(), prefix));
  t.after(() => fs.rm(directory, { recursive: true, force: true }));
  await fs.cp(tplDir, directory, { recursive: true });
  const config = await buildLiveGuardConfig(directory);
  const store = await new SqliteStore(directory).init();
  t.after(() => store.close?.());
  return {
    directory,
    config,
    store,
    now: LIVE_GUARD_NOW,
    datasetA: path.join(directory, "tmp-dataset-a"),
    bundleA: path.join(directory, "tmp-bundle-a"),
  };
}

test("publishModelBundle preserves the active model and collector preserves last-good snapshot when the live guard blocks", async (t) => {
  const { directory, config, store, now, bundleA } = await cloneLiveGuardSeed(
    t,
    "reset-forecaster-live-guard-",
  );
  const firstPublish = await publishModelBundle(store, config, {
    bundleDir: bundleA,
    now,
  });
  assert.equal(firstPublish.published, true);
  const previous = await store.readActiveModel();
  assert.ok(previous);

  const initialRound = await collectAndProject(store, config, {
    now,
    collect: false,
    process: false,
  });
  assert.equal(initialRound.status, "completed");
  assert.equal(
    initialRound.forecast.prediction.data.model.artifact_hash,
    previous.artifact_hash,
  );

  const laterNow = addHours(now, 1);
  const datasetB = path.join(directory, "tmp-dataset-b");
  const bundleB = path.join(directory, "tmp-bundle-b");
  await exportTrainingBundle(store, config, { outputDir: datasetB, now: laterNow });
  await trainModelBundleFromDataset({ datasetDir: datasetB, outputDir: bundleB, now: laterNow });

  let inspectedPublish = false;
  const blockedPublish = await publishModelBundle(store, config, {
    bundleDir: bundleB,
    now: laterNow,
    assessPromotionGuard({ candidate, previous: compared, snapshots: live }) {
      inspectedPublish = true;
      assert.equal(live.length, 168);
      assert.equal(compared.artifact_hash, previous.artifact_hash);
      assert.notEqual(candidate.artifact_hash, previous.artifact_hash);
      return {
        schema_version: LIVE_FORECAST_PROMOTION_GUARD_VERSION,
        mode: "numerical_safety",
        passed: false,
        blockers: ["degenerate_constant_hazard"],
      };
    },
  });
  assert.equal(inspectedPublish, true);
  assert.equal(blockedPublish.published, false);
  assert.equal(blockedPublish.reason, "live_forecast_promotion_guard_blocked");
  assert.equal(
    (await store.readActiveModel()).artifact_hash,
    previous.artifact_hash,
  );

  let inspectedCollect = false;
  const blockedRound = await collectAndProject(store, config, {
    now: addHours(now, 2),
    collect: false,
    process: false,
    assessPromotionGuard({ candidate, snapshots: live }) {
      inspectedCollect = true;
      assert.equal(live.length, 168);
      assert.equal(candidate.artifact_hash, previous.artifact_hash);
      return {
        schema_version: LIVE_FORECAST_PROMOTION_GUARD_VERSION,
        mode: "numerical_safety",
        passed: false,
        blockers: ["degenerate_constant_hazard"],
      };
    },
  });
  assert.equal(inspectedCollect, true);
  assert.equal(blockedRound.status, "promotion_blocked");
  assert.equal(blockedRound.forecast, null);
  assert.equal(
    blockedRound.snapshot.prediction.record_id,
    initialRound.forecast.prediction.record_id,
  );
});

test("cold bootstrap rejection never persists active-model.json or calibration-profiles.json", async (t) => {
  const { config, store, now, bundleA: bundleDir } = await cloneLiveGuardSeed(
    t,
    "reset-forecaster-cold-guard-",
  );

  const publish = await publishModelBundle(store, config, {
    bundleDir,
    now,
    assessPromotionGuard({ previous }) {
      assert.equal(previous, null);
      return {
        schema_version: LIVE_FORECAST_PROMOTION_GUARD_VERSION,
        mode: "numerical_safety",
        passed: false,
        blockers: ["non_finite_hazard_output"],
      };
    },
  });

  assert.equal(publish.published, false);
  assert.equal(publish.reason, "live_forecast_promotion_guard_blocked");
  assert.equal(await store.readActiveModel({ invalidAsNull: true }), null);
  assert.equal(await store.readPublishedJson("calibration-profiles", null), null);
});
