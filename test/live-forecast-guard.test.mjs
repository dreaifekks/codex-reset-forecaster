import assert from "node:assert/strict";
import fs from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import test from "node:test";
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
import { processRecords } from "../src/pipeline/run.mjs";
import { collectAndProject } from "../src/pipeline/collect-and-project.mjs";
import { FixtureProvider } from "../src/providers/fixture-provider.mjs";
import { SqliteStore } from "../src/store/sqlite-store.mjs";

function model({
  version,
  intercept = -6,
  weight = 0,
} = {}) {
  return {
    model_version: version,
    artifact_hash: `${version}-artifact`,
    training_cutoff: "2026-07-29T04:00:00.000Z",
    feature_names: ["live_signal"],
    means: [0],
    scales: [1],
    weights: [intercept, weight],
    covariance: null,
    uncertainty: {
      status: "unavailable",
      reason: "fixture",
    },
    feature_transform: {
      version: "standardized-feature-transform/1",
      standardized_feature_clip: 8,
    },
  };
}

function snapshots({
  value = 0,
  outOfDistribution = false,
  count = 72,
} = {}) {
  return Array.from({ length: count }, (_, index) => ({
    record_id: `feature_${String(index).padStart(3, "0")}`,
    revision: 1,
    data: {
      target: {
        start: new Date(
          Date.parse("2026-07-29T05:00:00.000Z") + index * 3_600_000,
        ).toISOString(),
        end: new Date(
          Date.parse("2026-07-29T06:00:00.000Z") + index * 3_600_000,
        ).toISOString(),
      },
      features: { live_signal: value },
      data_quality: {
        out_of_distribution: outOfDistribution,
      },
    },
  }));
}

test("guard rejects an order-of-magnitude near-term surge driven by a positive clip-bound contribution", () => {
  const result = assessLiveForecastPromotionGuard({
    candidate: model({
      version: "candidate",
      intercept: -6,
      weight: 1.2,
    }),
    previous: model({ version: "previous" }),
    snapshots: snapshots({ value: 100, outOfDistribution: true }),
  });

  assert.equal(
    result.schema_version,
    LIVE_FORECAST_PROMOTION_GUARD_VERSION,
  );
  assert.equal(result.mode, "enforced");
  assert.equal(result.passed, false);
  assert.deepEqual(result.blockers, [
    "candidate_cumulative_probability_exceeds_safety_limit",
    "combined_positive_clip_bound_contribution_exceeded",
    "probability_anomaly_on_out_of_distribution_snapshots",
  ]);
  assert.equal(
    result.data_quality_audit.out_of_distribution_snapshot_count,
    72,
  );
  assert.equal(result.data_quality_audit.blocking, true);
  assert.equal(
    result.candidate_clip_diagnostics
      .large_positive_clip_bound_features[0].feature_name,
    "live_signal",
  );
  assert.ok(
    result.candidate_clip_diagnostics
      .large_positive_clip_bound_features[0]
      .peak_positive_logit_contribution > 9,
  );
  assert.equal(
    result.probability_comparison.first_rolling_4h.surge,
    true,
  );
  assert.ok(
    result.probability_comparison.first_rolling_4h.ratio > 10,
  );
});

test("out-of-distribution data quality alone remains an audit signal", () => {
  const stable = model({ version: "stable" });
  const result = assessLiveForecastPromotionGuard({
    candidate: model({ version: "candidate" }),
    previous: stable,
    snapshots: snapshots({ outOfDistribution: true }),
  });

  assert.equal(result.passed, true);
  assert.deepEqual(result.blockers, []);
  assert.equal(
    result.data_quality_audit.out_of_distribution_snapshot_count,
    72,
  );
});

test("an unsafe clip-bound candidate is blocked even when the previous model matches it", () => {
  const previous = model({
    version: "previous",
    intercept: -6,
    weight: 1.2,
  });
  const result = assessLiveForecastPromotionGuard({
    candidate: model({
      version: "candidate",
      intercept: -6,
      weight: 1.2,
    }),
    previous,
    snapshots: snapshots({ value: 100 }),
  });

  assert.equal(
    result.candidate_clip_diagnostics
      .large_positive_clip_bound_features.length,
    1,
  );
  assert.equal(
    result.probability_comparison.first_rolling_4h.surge,
    false,
  );
  assert.equal(result.passed, false);
  assert.ok(
    result.blockers.includes(
      "combined_positive_clip_bound_contribution_exceeded",
    ),
  );
});

test("a first bootstrap blocks probability saturation driven by a positive clip-bound contribution", () => {
  const result = assessLiveForecastPromotionGuard({
    candidate: model({
      version: "candidate",
      intercept: -6,
      weight: 1.2,
    }),
    snapshots: snapshots({ value: 100 }),
  });

  assert.equal(result.mode, "bootstrap_enforced");
  assert.equal(result.passed, false);
  assert.ok(
    result.blockers.includes(
      "candidate_cumulative_probability_exceeds_safety_limit",
    ),
  );
  assert.ok(
    result.blockers.includes(
      "combined_positive_clip_bound_contribution_exceeded",
    ),
  );
  assert.ok(
    result.probability_comparison.first_rolling_4h.candidate >
      DEFAULT_LIVE_FORECAST_PROMOTION_GUARD_POLICY
        .maximum_cumulative_probability_by_horizon["4"],
  );
  assert.equal(
    result.candidate_clip_diagnostics
      .large_positive_clip_bound_features.length,
    1,
  );
});

test("a non-saturated first bootstrap passes without a migration baseline", () => {
  const result = assessLiveForecastPromotionGuard({
    candidate: model({
      version: "candidate",
      intercept: -6,
      weight: 0,
    }),
    snapshots: snapshots({ value: 100 }),
  });

  assert.equal(result.mode, "bootstrap_enforced");
  assert.equal(result.passed, true);
  assert.deepEqual(result.blockers, []);
});

test("guard policy rejects a zero probability-ratio denominator floor", () => {
  assert.throws(
    () =>
      assessLiveForecastPromotionGuard({
        candidate: model({ version: "candidate" }),
        snapshots: snapshots(),
        policy: {
          ...DEFAULT_LIVE_FORECAST_PROMOTION_GUARD_POLICY,
          probability_ratio_denominator_floor: 0,
        },
      }),
    /supported versioned thresholds/,
  );
});

test("a saturated candidate is blocked even without a clip-bound contribution", () => {
  const result = assessLiveForecastPromotionGuard({
    candidate: model({
      version: "candidate",
      intercept: 3,
      weight: 0,
    }),
    previous: model({ version: "previous" }),
    snapshots: snapshots({ value: 0 }),
  });

  assert.equal(
    result.probability_comparison.first_rolling_4h.surge,
    true,
  );
  assert.deepEqual(
    result.candidate_clip_diagnostics.large_positive_clip_bound_features,
    [],
  );
  assert.equal(result.passed, false);
  assert.ok(
    result.blockers.includes(
      "candidate_cumulative_probability_exceeds_safety_limit",
    ),
  );
});

test("same-snapshot clipped contributions are combined before the threshold", () => {
  const candidate = {
    ...model({ version: "candidate" }),
    feature_names: ["first", "second"],
    means: [0, 0],
    scales: [1, 1],
    weights: [-12, 0.35, 0.35],
  };
  const liveSnapshots = snapshots().map((snapshot) => ({
    ...snapshot,
    data: {
      ...snapshot.data,
      features: { first: 100, second: 100 },
    },
  }));
  const result = assessLiveForecastPromotionGuard({
    candidate,
    snapshots: liveSnapshots,
  });

  assert.equal(
    result.candidate_clip_diagnostics
      .large_positive_clip_bound_features.length,
    0,
  );
  assert.equal(
    result.candidate_clip_diagnostics
      .peak_combined_positive_clip_logit_contribution
      .positive_logit_contribution,
    5.6,
  );
  assert.equal(result.passed, false);
  assert.deepEqual(result.blockers, [
    "combined_positive_clip_bound_contribution_exceeded",
  ]);
});

test("a normal four-hour forecast cannot hide 24-hour saturation", () => {
  const hourlyHazard = 0.18;
  const result = assessLiveForecastPromotionGuard({
    candidate: model({
      version: "candidate",
      intercept: Math.log(hourlyHazard / (1 - hourlyHazard)),
    }),
    snapshots: snapshots(),
  });

  assert.equal(
    result.probability_comparison.cumulative_by_horizon["4"]
      .safety_limit_exceeded,
    false,
  );
  assert.equal(
    result.probability_comparison.cumulative_by_horizon["24"]
      .safety_limit_exceeded,
    true,
  );
  assert.equal(result.passed, false);
});

test("a normal 24-hour forecast cannot hide 72-hour saturation", () => {
  const hourlyHazard = 0.08;
  const result = assessLiveForecastPromotionGuard({
    candidate: model({
      version: "candidate",
      intercept: Math.log(hourlyHazard / (1 - hourlyHazard)),
    }),
    snapshots: snapshots(),
  });

  assert.equal(
    result.probability_comparison.cumulative_by_horizon["24"]
      .safety_limit_exceeded,
    false,
  );
  assert.equal(
    result.probability_comparison.cumulative_by_horizon["72"]
      .safety_limit_exceeded,
    true,
  );
  assert.equal(result.passed, false);
});

test("publishModelBundle preserves the active model and collector preserves last-good snapshot when the live guard blocks", async (t) => {
  const directory = await fs.mkdtemp(path.join(
    os.tmpdir(),
    "reset-forecaster-live-guard-",
  ));
  t.after(() => fs.rm(directory, { recursive: true, force: true }));
  const config = await loadConfig({ overrides: {
    runtime: {
      data_dir: directory,
      provisional_bootstrap: {
        enabled: true,
        minimum_outcomes: 3,
      },
    },
    model: {
      max_iterations: 450,
      minimum_outcomes: 3,
      outcome_coverage_providers: ["demo"],
      live_forecast_promotion_guard: {
        enabled: true,
      },
    },
  } });
  const store = await new SqliteStore(directory).init();
  const now = new Date("2026-07-29T04:00:00.000Z");
  await new FixtureProvider({
    items: generateDemoHistory({ now, days: 84 }),
    name: "demo",
    now: () => now,
  }).collect(store);
  await processRecords(store, config, { now });

  const datasetA = path.join(directory, "tmp-dataset-a");
  const bundleA = path.join(directory, "tmp-bundle-a");
  await exportTrainingBundle(store, config, { outputDir: datasetA, now });
  await trainModelBundleFromDataset({ datasetDir: datasetA, outputDir: bundleA, now });
  const firstPublish = await publishModelBundle(store, config, {
    bundleDir: bundleA,
    now,
    forceProvisional: true,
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

  // Train a second bundle at a later cutoff and block its publish via the live guard
  const laterNow = addHours(now, 1);
  const datasetB = path.join(directory, "tmp-dataset-b");
  const bundleB = path.join(directory, "tmp-bundle-b");
  await exportTrainingBundle(store, config, { outputDir: datasetB, now: laterNow });
  await trainModelBundleFromDataset({ datasetDir: datasetB, outputDir: bundleB, now: laterNow });

  let inspectedPublish = false;
  const blockedPublish = await publishModelBundle(store, config, {
    bundleDir: bundleB,
    now: laterNow,
    forceProvisional: true,
    assessPromotionGuard({ candidate, previous: compared, snapshots: live }) {
      inspectedPublish = true;
      assert.equal(live.length, 168);
      assert.equal(compared.artifact_hash, previous.artifact_hash);
      assert.notEqual(candidate.artifact_hash, previous.artifact_hash);
      return {
        schema_version: LIVE_FORECAST_PROMOTION_GUARD_VERSION,
        mode: "enforced",
        passed: false,
        blockers: ["candidate_cumulative_probability_exceeds_safety_limit"],
      };
    },
  });
  assert.equal(inspectedPublish, true);
  assert.equal(blockedPublish.published, false);
  assert.equal(blockedPublish.reason, "live_forecast_promotion_guard_blocked");
  assert.equal(
    (await store.readActiveModel()).artifact_hash,
    previous.artifact_hash,
    "blocked bundle publish must preserve existing active model",
  );

  // Online collector guard blocks anomalous forecast and preserves last-good snapshot prediction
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
        mode: "bootstrap_enforced",
        passed: false,
        blockers: ["candidate_cumulative_probability_exceeds_safety_limit"],
      };
    },
  });
  assert.equal(inspectedCollect, true);
  assert.equal(blockedRound.status, "promotion_blocked");
  assert.equal(blockedRound.forecast, null);
  assert.equal(
    blockedRound.snapshot.prediction.record_id,
    initialRound.forecast.prediction.record_id,
    "blocked collector round preserves the previous serving snapshot prediction",
  );
});

test("cold bootstrap rejection never persists active-model.json or calibration-profiles.json", async (t) => {
  const directory = await fs.mkdtemp(path.join(
    os.tmpdir(),
    "reset-forecaster-cold-guard-",
  ));
  t.after(() => fs.rm(directory, { recursive: true, force: true }));
  const config = await loadConfig({ overrides: {
    runtime: {
      data_dir: directory,
      provisional_bootstrap: {
        enabled: true,
        minimum_outcomes: 3,
      },
    },
    model: {
      max_iterations: 450,
      minimum_outcomes: 3,
      outcome_coverage_providers: ["demo"],
      live_forecast_promotion_guard: {
        enabled: true,
      },
    },
  } });
  const store = await new SqliteStore(directory).init();
  const now = new Date("2026-07-29T04:00:00.000Z");
  await new FixtureProvider({
    items: generateDemoHistory({ now, days: 84 }),
    name: "demo",
    now: () => now,
  }).collect(store);
  await processRecords(store, config, { now });

  const datasetDir = path.join(directory, "tmp-dataset");
  const bundleDir = path.join(directory, "tmp-bundle");
  await exportTrainingBundle(store, config, { outputDir: datasetDir, now });
  await trainModelBundleFromDataset({ datasetDir, outputDir: bundleDir, now });

  const publish = await publishModelBundle(store, config, {
    bundleDir,
    now,
    forceProvisional: true,
    assessPromotionGuard({ previous }) {
      assert.equal(previous, null);
      return {
        schema_version: LIVE_FORECAST_PROMOTION_GUARD_VERSION,
        mode: "bootstrap_enforced",
        passed: false,
        blockers: [
          "bootstrap_probability_saturation_with_positive_clip_bound_contribution",
        ],
      };
    },
  });

  assert.equal(publish.published, false);
  assert.equal(publish.reason, "live_forecast_promotion_guard_blocked");
  assert.equal(await store.readActiveModel({ invalidAsNull: true }), null);
  assert.equal(await store.readPublishedJson("calibration-profiles", null), null);
});
