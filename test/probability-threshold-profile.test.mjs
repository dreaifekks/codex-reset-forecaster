import assert from "node:assert/strict";
import fs from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import test from "node:test";
import {
  CALIBRATION_PROFILES_SCHEMA_VERSION,
  UI_NOTIFICATION_HORIZON_HOURS,
} from "../src/core/calibration-contract.mjs";
import {
  buildCalibrationProfilesArtifact,
  buildProbabilityThresholdProfile,
  NOTIFICATION_THRESHOLD_CALIBRATION_VERSION,
  parseProbabilityProfileHorizon,
  selectLatestIssuedPredictionsByAnchor,
} from "../src/query/probability-threshold-profile.mjs";
import { createPublishedReader } from "../src/store/published-reader.mjs";

const HOUR_MS = 3_600_000;
const MODEL_RELEASE = "reset-model/0.3.2";

function prediction({
  id,
  anchor,
  issuedAt = new Date(Date.parse(anchor) - 60_000).toISOString(),
  hazard = 0.01,
  modelVersion = `${MODEL_RELEASE}-test`,
  dataQuality = 0.99,
}) {
  let survival = 1;
  const slots = Array.from({ length: 168 }, (_, index) => {
    const start = new Date(Date.parse(anchor) + index * HOUR_MS).toISOString();
    const end = new Date(Date.parse(start) + HOUR_MS).toISOString();
    const firstResetProbability = survival * hazard;
    survival *= 1 - hazard;
    return {
      start,
      end,
      hazard,
      first_reset_probability: firstResetProbability,
      reset_by_end_probability: 1 - survival,
      rolling_4h_probability: index <= 164 ? 1 - (1 - hazard) ** 4 : null,
      epistemic_interval_80: null,
    };
  });
  return {
    record_id: id,
    revision: 1,
    data: {
      issued_at: issuedAt,
      knowledge_cutoff: issuedAt,
      slots,
      model: { version: modelVersion },
      data_quality: {
        score: dataQuality,
        extraction_confidence: dataQuality,
      },
    },
  };
}

function outcome(id, start, end) {
  return {
    record_id: id,
    revision: 1,
    data: {
      status: "confirmed",
      occurred_time_range: { start, end },
    },
  };
}

function profileForProbabilities(probabilities) {
  const start = Date.parse("2026-08-01T00:00:00.000Z");
  const predictions = probabilities.map((probability, index) => prediction({
    id: `distribution_${index}`,
    anchor: new Date(start + index * HOUR_MS).toISOString(),
    hazard: probability,
  }));
  return buildProbabilityThresholdProfile({
    predictions,
    outcomes: [],
    coverageIntervals: probabilities.length === 0
      ? []
      : [{
        start: new Date(start).toISOString(),
        end: new Date(start + probabilities.length * HOUR_MS).toISOString(),
      }],
    evaluationCutoff: new Date(
      start + (probabilities.length + 1) * HOUR_MS,
    ).toISOString(),
    horizonHours: 1,
    modelRelease: MODEL_RELEASE,
    minimumWindows: 1,
    minimumEvents: 1,
  });
}

test("arbitrary-horizon calibration uses cumulative as-issued probability and covered labels", () => {
  const predictions = [0, 4, 8].map((offset) => prediction({
    id: `pred_${offset}`,
    anchor: new Date(Date.parse("2026-08-01T00:00:00.000Z") + offset * HOUR_MS)
      .toISOString(),
  }));
  const profile = buildProbabilityThresholdProfile({
    predictions,
    outcomes: [outcome(
      "outcome_1",
      "2026-08-01T02:00:00.000Z",
      "2026-08-01T03:00:00.000Z",
    )],
    coverageIntervals: [{
      start: "2026-08-01T00:00:00.000Z",
      end: "2026-08-01T12:00:00.000Z",
    }],
    evaluationCutoff: "2026-08-01T12:00:00.000Z",
    horizonHours: 4,
    modelRelease: MODEL_RELEASE,
    minimumWindows: 3,
    minimumEvents: 1,
  });

  assert.equal(
    profile.schema_version,
    NOTIFICATION_THRESHOLD_CALIBRATION_VERSION,
  );
  assert.equal(profile.status, "available");
  assert.equal(profile.horizon_hours, 4);
  assert.equal(profile.sample_count, 3);
  assert.equal(profile.event_count, 1);
  assert.deepEqual(profile.sample, {
    positive_windows: 1,
    negative_windows: 2,
    first_window_start: "2026-08-01T00:00:00.000Z",
    last_window_start: "2026-08-01T08:00:00.000Z",
  });
  const zeroThreshold = profile.points.find((point) => point.probability === 0);
  assert.equal(zeroThreshold.sample_count_above, 3);
  assert.equal(zeroThreshold.confidence_above, null);
  assert.equal(zeroThreshold.historical_hit_rate_above, 1 / 3);
  assert.deepEqual(zeroThreshold.point_sample_gate, {
    minimum_windows: 20,
    evaluated_windows: 3,
    passed: false,
  });
  assert.equal(zeroThreshold.window_count_above, 3);
  assert.equal(zeroThreshold.event_recall, 1);
  assert.equal(zeroThreshold.confidence_interval.method, "wilson_score");
  assert.equal(
    profile.distribution.bins.reduce((sum, bin) => sum + bin.windows, 0),
    3,
  );
  assert.equal(profile.threshold_curve[0].descriptive_window_reset_rate, 1 / 3);
  assert.equal(Object.hasOwn(profile, "data_quality"), false);
  assert.equal(Object.hasOwn(profile.points[0], "extraction_confidence"), false);
});

test("overlap-aware confidence counts non-overlapping horizons separately from descriptive windows", () => {
  const start = Date.parse("2026-08-01T00:00:00.000Z");
  const predictions = Array.from({ length: 4 }, (_, index) => prediction({
    id: `pred_${index}`,
    anchor: new Date(start + index * HOUR_MS).toISOString(),
  }));
  const profile = buildProbabilityThresholdProfile({
    predictions,
    outcomes: [],
    coverageIntervals: [{
      start: "2026-08-01T00:00:00.000Z",
      end: "2026-08-01T08:00:00.000Z",
    }],
    evaluationCutoff: "2026-08-01T08:00:00.000Z",
    horizonHours: 4,
    modelRelease: MODEL_RELEASE,
    minimumWindows: 4,
    minimumEvents: 1,
  });

  assert.equal(profile.status, "preliminary");
  assert.equal(profile.sample_count, 4);
  assert.equal(profile.points[0].window_count_above, 4);
  assert.equal(profile.points[0].sample_count_above, 1);
  assert.equal(profile.points[0].confidence_above, null);
  assert.equal(profile.points[0].historical_hit_rate_above, 0);
  assert.equal(profile.sample_gate.windows_passed, true);
  assert.equal(profile.sample_gate.events_passed, false);
});

test("distribution summary uses every eligible probability before display clipping", () => {
  const upperSkew = profileForProbabilities([...Array(24).fill(0), 1]);
  const expectedStandardDeviation = Math.sqrt(0.96 / 25);

  assert.ok(
    Math.abs(upperSkew.distribution_summary.mean_probability - 0.04) < 1e-15,
  );
  assert.ok(
    Math.abs(
      upperSkew.distribution_summary.standard_deviation -
        expectedStandardDeviation,
    ) < 1e-15,
  );
  assert.deepEqual(upperSkew.distribution_summary.observed_range, {
    lower: 0,
    upper: 1,
  });
  assert.deepEqual(upperSkew.distribution_summary.display_range, {
    lower: 0,
    upper: 0.83,
    standard_deviations: 4,
    clipped_below: 0,
    clipped_above: 1,
  });
  assert.deepEqual(upperSkew.distribution_summary.suggested_threshold, {
    probability: 0.44,
    standard_deviations: 2,
  });
  assert.equal(upperSkew.sample_count, 25);
  assert.equal(
    upperSkew.distribution.bins.reduce((sum, bin) => sum + bin.windows, 0),
    25,
  );
  assert.match(
    upperSkew.semantics.display_range,
    /clipped rows remain included in all statistics, samples, and threshold calculations/,
  );

  const lowerSkew = profileForProbabilities([0, ...Array(24).fill(1)]);
  assert.deepEqual(lowerSkew.distribution_summary.display_range, {
    lower: 0.17,
    upper: 1,
    standard_deviations: 4,
    clipped_below: 1,
    clipped_above: 0,
  });
});

test("constant distributions retain a useful five-point-or-wider display range", () => {
  const profile = profileForProbabilities([0.5, 0.5, 0.5]);

  assert.equal(profile.distribution_summary.mean_probability, 0.5);
  assert.equal(profile.distribution_summary.standard_deviation, 0);
  assert.deepEqual(profile.distribution_summary.observed_range, {
    lower: 0.5,
    upper: 0.5,
  });
  assert.deepEqual(profile.distribution_summary.display_range, {
    lower: 0.47,
    upper: 0.53,
    standard_deviations: 4,
    clipped_below: 0,
    clipped_above: 0,
  });
  assert.deepEqual(profile.distribution_summary.suggested_threshold, {
    probability: 0.5,
    standard_deviations: 2,
  });
});

test("distribution display and suggested threshold stay inside probability boundaries", () => {
  const lowerBoundary = profileForProbabilities([0]);
  assert.deepEqual(lowerBoundary.distribution_summary.display_range, {
    lower: 0,
    upper: 0.05,
    standard_deviations: 4,
    clipped_below: 0,
    clipped_above: 0,
  });
  assert.equal(
    lowerBoundary.distribution_summary.suggested_threshold.probability,
    0.01,
  );

  const upperBoundary = profileForProbabilities([1]);
  assert.deepEqual(upperBoundary.distribution_summary.display_range, {
    lower: 0.95,
    upper: 1,
    standard_deviations: 4,
    clipped_below: 0,
    clipped_above: 0,
  });
  assert.equal(
    upperBoundary.distribution_summary.suggested_threshold.probability,
    0.99,
  );
});

test("empty profiles keep a stable null and zero distribution summary", () => {
  const profile = profileForProbabilities([]);

  assert.deepEqual(profile.distribution_summary, {
    mean_probability: null,
    standard_deviation: null,
    observed_range: {
      lower: null,
      upper: null,
    },
    display_range: {
      lower: null,
      upper: null,
      standard_deviations: 4,
      clipped_below: 0,
      clipped_above: 0,
    },
    suggested_threshold: {
      probability: null,
      standard_deviations: 2,
    },
  });
});

test("point estimates require 20 independent windows and thresholds are strict", () => {
  const start = Date.parse("2026-08-01T00:00:00.000Z");
  const predictions = Array.from({ length: 20 }, (_, index) => prediction({
    id: `point_gate_${index}`,
    anchor: new Date(start + index * HOUR_MS).toISOString(),
    hazard: 0.5,
  }));
  const profile = buildProbabilityThresholdProfile({
    predictions,
    outcomes: [],
    coverageIntervals: [{
      start: "2026-08-01T00:00:00.000Z",
      end: "2026-08-01T20:00:00.000Z",
    }],
    evaluationCutoff: "2026-08-01T21:00:00.000Z",
    horizonHours: 1,
    modelRelease: MODEL_RELEASE,
    minimumWindows: 20,
    minimumEvents: 1,
  });

  const zeroThreshold = profile.points.find((point) => point.probability === 0);
  assert.deepEqual(zeroThreshold.point_sample_gate, {
    minimum_windows: 20,
    evaluated_windows: 20,
    passed: true,
  });
  assert.equal(zeroThreshold.confidence_above, 0);
  assert.equal(zeroThreshold.confidence_interval.method, "wilson_score");
  const exactThreshold = profile.threshold_curve.find((point) =>
    point.threshold === 0.5
  );
  assert.equal(exactThreshold.selected_windows, 0);
  assert.equal(profile.semantics.threshold_comparison, "probability strictly greater than threshold");
});

test("incomplete coverage, immature horizons, ambiguous outcomes, and future-issued forecasts do not become labels", () => {
  const predictions = [
    prediction({ id: "incomplete", anchor: "2026-07-31T00:00:00.000Z" }),
    prediction({ id: "positive", anchor: "2026-08-01T01:00:00.000Z" }),
    prediction({ id: "ambiguous", anchor: "2026-08-02T00:00:00.000Z" }),
    prediction({ id: "immature", anchor: "2026-08-03T00:00:00.000Z" }),
    prediction({
      id: "future_issued",
      anchor: "2026-08-04T00:00:00.000Z",
      issuedAt: "2026-08-04T00:01:00.000Z",
    }),
  ];
  const profile = buildProbabilityThresholdProfile({
    predictions,
    outcomes: [outcome(
      "outcome_positive",
      "2026-08-01T10:00:00.000Z",
      "2026-08-01T11:00:00.000Z",
    )],
    ambiguousOutcomes: [outcome(
      "outcome_ambiguous",
      "2026-08-02T10:00:00.000Z",
      "2026-08-02T11:00:00.000Z",
    )],
    coverageIntervals: [{
      start: "2026-08-01T00:00:00.000Z",
      end: "2026-08-01T08:00:00.000Z",
    }],
    evaluationCutoff: "2026-08-03T12:00:00.000Z",
    horizonHours: 24,
    modelRelease: MODEL_RELEASE,
    minimumWindows: 2,
    minimumEvents: 2,
  });

  assert.equal(profile.status, "preliminary");
  assert.equal(profile.sample_count, 1, "a positive does not require negative coverage");
  assert.equal(profile.sample.positive_windows, 1);
  assert.equal(profile.exclusions.censored_incomplete_coverage, 1);
  assert.equal(profile.exclusions.censored_ambiguous_outcome, 1);
  assert.equal(profile.exclusions.immature, 1);
  assert.equal(profile.exclusions.malformed, 1);
});

test("latest issued prediction per anchor is deterministic and current-release only", () => {
  const anchor = "2026-08-01T04:00:00.000Z";
  const older = prediction({
    id: "older",
    anchor,
    issuedAt: "2026-08-01T03:50:00.000Z",
  });
  const newer = prediction({
    id: "newer",
    anchor,
    issuedAt: "2026-08-01T03:55:00.000Z",
  });
  const oldRelease = prediction({
    id: "old_release",
    anchor: "2026-08-01T05:00:00.000Z",
    modelVersion: "reset-model/0.3.1-old",
  });
  const selected = selectLatestIssuedPredictionsByAnchor(
    [older, oldRelease, newer],
    { horizonHours: 4, modelRelease: MODEL_RELEASE },
  );

  assert.deepEqual(selected.selected.map((item) => item.record_id), ["newer"]);
  assert.equal(selected.excluded.duplicate_anchor, 1);
  assert.equal(selected.excluded.incompatible_model_release, 1);
});

test("precomputed calibration-profiles/1 covers all 28 UI horizons and is cached by published-reader", async (t) => {
  const dir = await fs.mkdtemp(path.join(os.tmpdir(), "reset-cal-profiles-"));
  t.after(() => fs.rm(dir, { recursive: true, force: true }));
  await fs.mkdir(path.join(dir, "published"), { recursive: true });

  const rowsByHorizon = new Map(
    UI_NOTIFICATION_HORIZON_HOURS.map((horizon) => [
      horizon,
      [{
        window_start: "2026-08-01T00:00:00.000Z",
        window_end: new Date(Date.parse("2026-08-01T00:00:00.000Z") + horizon * HOUR_MS).toISOString(),
        probability: Math.min(0.95, 0.02 * horizon),
        label: horizon >= 24 ? 1 : 0,
        outcome_refs: horizon >= 24 ? [{ record_id: "out_1", revision: 1 }] : [],
      }],
    ]),
  );
  const artifact = buildCalibrationProfilesArtifact({
    rowsByHorizon,
    evaluationCutoff: "2026-08-02T00:00:00.000Z",
    generatedAt: "2026-08-02T00:05:00.000Z",
    modelVersion: `${MODEL_RELEASE}-batch`,
    artifactHash: "a".repeat(64),
    modelRelease: MODEL_RELEASE,
    minimumWindows: 1,
    minimumEvents: 1,
  });
  assert.equal(artifact.schema_version, CALIBRATION_PROFILES_SCHEMA_VERSION);
  assert.equal(Object.keys(artifact.horizons).length, 28);

  await fs.writeFile(
    path.join(dir, "published", "calibration-profiles.json"),
    `${JSON.stringify(artifact)}\n`,
    "utf8",
  );
  const reader = createPublishedReader(dir);
  const fourHour = await reader.calibrationProvider.get(4);
  const day = await reader.calibrationProvider.get(24);
  assert.equal(fourHour.horizon_hours, 4);
  assert.equal(day.horizon_hours, 24);
  assert.equal(day.status, "available");
  assert.equal(fourHour.sample_count, 1);
  assert.equal(day.event_count, 1);
  assert.equal((await reader.calibrationProvider.get(4)).horizon_hours, 4);
});

test("subscription calibration horizon accepts only integer hours from 1 through 168", () => {
  assert.equal(parseProbabilityProfileHorizon("1"), 1);
  assert.equal(parseProbabilityProfileHorizon(168), 168);
  for (const value of [0, 169, "4.5", "", null]) {
    assert.throws(
      () => parseProbabilityProfileHorizon(value),
      /integer from 1 through 168/,
    );
  }
});
