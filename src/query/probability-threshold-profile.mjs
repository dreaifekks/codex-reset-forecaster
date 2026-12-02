import { hashLabel } from "../core/hash.mjs";
import {
  CALIBRATION_PROFILES_SCHEMA_VERSION,
  NOTIFICATION_THRESHOLD_CALIBRATION_VERSION,
  PROBABILITY_THRESHOLD_PROFILE_VERSION,
  UI_NOTIFICATION_HORIZON_HOURS,
  parseProbabilityProfileHorizon,
  projectNotificationCalibration,
} from "../core/calibration-contract.mjs";
import {
  MODEL_VERSION_PREFIX,
  modelReleaseFromVersion,
} from "../model/model-version.mjs";

export {
  CALIBRATION_PROFILES_SCHEMA_VERSION,
  NOTIFICATION_THRESHOLD_CALIBRATION_VERSION,
  PROBABILITY_THRESHOLD_PROFILE_VERSION,
  UI_NOTIFICATION_HORIZON_HOURS,
  parseProbabilityProfileHorizon,
  projectNotificationCalibration,
};

const HOUR_MS = 3_600_000;
const DEFAULT_BIN_COUNT = 20;
const DEFAULT_THRESHOLD_STEP = 0.01;
const PROBABILITY_GRID_SCALE = 100;
const PROBABILITY_GRID_EPSILON = 1e-10;
const DISPLAY_STANDARD_DEVIATIONS = 4;
const SUGGESTED_THRESHOLD_STANDARD_DEVIATIONS = 2;
const MINIMUM_DISPLAY_RANGE = 0.05;
export const PROBABILITY_PROFILE_POINT_MINIMUM_WINDOWS = 20;

function finiteTimestamp(value) {
  const milliseconds = Date.parse(value);
  return Number.isFinite(milliseconds) ? milliseconds : null;
}

function exactRef(record) {
  return { record_id: record.record_id, revision: record.revision };
}

function exactRefKey(recordOrRef) {
  return `${recordOrRef.record_id}@${recordOrRef.revision}`;
}

function overlaps(start, end, range) {
  return Date.parse(start) < Date.parse(range.end) &&
    Date.parse(end) > Date.parse(range.start);
}

function covered(start, end, intervals) {
  let cursor = Date.parse(start);
  const endMs = Date.parse(end);
  for (const interval of intervals) {
    const intervalStart = Date.parse(interval.start);
    const intervalEnd = Date.parse(interval.end);
    if (intervalEnd <= cursor) continue;
    if (intervalStart > cursor) return false;
    cursor = Math.max(cursor, intervalEnd);
    if (cursor >= endMs) return true;
  }
  return false;
}

function boundedProbability(value) {
  return Number.isFinite(value) && value >= 0 && value <= 1
    ? value
    : null;
}

function validateProfileOptions({
  horizonHours,
  minimumWindows,
  minimumEvents,
  binCount,
  thresholdStep,
}) {
  parseProbabilityProfileHorizon(horizonHours);
  if (!Number.isInteger(minimumWindows) || minimumWindows < 1) {
    throw new RangeError("minimumWindows must be a positive integer");
  }
  if (!Number.isInteger(minimumEvents) || minimumEvents < 1) {
    throw new RangeError("minimumEvents must be a positive integer");
  }
  if (!Number.isInteger(binCount) || binCount < 2 || binCount > 100) {
    throw new RangeError("binCount must be an integer from 2 through 100");
  }
  if (
    !Number.isFinite(thresholdStep) ||
    thresholdStep <= 0 ||
    thresholdStep > 1
  ) {
    throw new RangeError("thresholdStep must be greater than zero and at most one");
  }
}

function predictionIsWellFormed(prediction, horizonHours) {
  const slots = prediction?.data?.slots;
  const anchor = slots?.[0]?.start;
  const issuedAt = prediction?.data?.issued_at;
  if (
    !Array.isArray(slots) ||
    slots.length < horizonHours ||
    finiteTimestamp(anchor) === null ||
    finiteTimestamp(issuedAt) === null ||
    Date.parse(issuedAt) > Date.parse(anchor)
  ) return false;
  for (let index = 0; index < horizonHours; index += 1) {
    const slot = slots[index];
    const expectedStart = Date.parse(anchor) + index * HOUR_MS;
    if (
      finiteTimestamp(slot?.start) !== expectedStart ||
      finiteTimestamp(slot?.end) !== expectedStart + HOUR_MS ||
      boundedProbability(slot?.reset_by_end_probability) === null
    ) return false;
  }
  return true;
}

export function selectLatestIssuedPredictionsByAnchor(
  predictions,
  { horizonHours, modelRelease = MODEL_VERSION_PREFIX } = {},
) {
  const horizon = parseProbabilityProfileHorizon(horizonHours);
  const selected = new Map();
  const excluded = {
    malformed: 0,
    incompatible_model_release: 0,
    duplicate_anchor: 0,
  };
  for (const prediction of predictions) {
    if (!predictionIsWellFormed(prediction, horizon)) {
      excluded.malformed += 1;
      continue;
    }
    if (
      modelRelease &&
      modelReleaseFromVersion(prediction.data.model?.version) !== modelRelease
    ) {
      excluded.incompatible_model_release += 1;
      continue;
    }
    const anchor = prediction.data.slots[0].start;
    const previous = selected.get(anchor);
    const shouldReplace = !previous ||
      prediction.data.issued_at > previous.data.issued_at ||
      (
        prediction.data.issued_at === previous.data.issued_at &&
        exactRefKey(prediction).localeCompare(exactRefKey(previous)) < 0
      );
    if (previous) excluded.duplicate_anchor += 1;
    if (shouldReplace) selected.set(anchor, prediction);
  }
  return {
    selected: [...selected.values()].sort((left, right) =>
      left.data.slots[0].start.localeCompare(right.data.slots[0].start)
    ),
    excluded,
  };
}

function classifyWindow({
  prediction,
  horizonHours,
  evaluationCutoff,
  outcomes,
  ambiguousOutcomes,
  coverageIntervals,
}) {
  const start = prediction.data.slots[0].start;
  const end = prediction.data.slots[horizonHours - 1].end;
  if (Date.parse(end) > Date.parse(evaluationCutoff)) {
    return { status: "immature", start, end, outcomeRefs: [] };
  }
  const allOutcomeCandidates = [...outcomes, ...ambiguousOutcomes];
  if (allOutcomeCandidates.some((outcome) => {
    const range = outcome.data.occurred_time_range;
    return Date.parse(range.start) <= Date.parse(start) &&
      Date.parse(start) < Date.parse(range.end);
  })) {
    return { status: "censored_anchor_inside_outcome", start, end, outcomeRefs: [] };
  }
  if (ambiguousOutcomes.some((outcome) =>
    overlaps(start, end, outcome.data.occurred_time_range)
  )) {
    return { status: "censored_ambiguous_outcome", start, end, outcomeRefs: [] };
  }
  const matchingOutcomes = outcomes.filter((outcome) => {
    const range = outcome.data.occurred_time_range;
    return Date.parse(start) < Date.parse(range.start) &&
      overlaps(start, end, range);
  });
  if (matchingOutcomes.length > 0) {
    return {
      status: "positive",
      start,
      end,
      outcomeRefs: matchingOutcomes.map(exactRef),
    };
  }
  if (!covered(start, end, coverageIntervals)) {
    return { status: "censored_incomplete_coverage", start, end, outcomeRefs: [] };
  }
  return { status: "negative", start, end, outcomeRefs: [] };
}

function wilsonInterval(successes, trials, z = 1.959963984540054) {
  if (!Number.isInteger(trials) || trials < 1) return null;
  const rate = successes / trials;
  const z2 = z * z;
  const denominator = 1 + z2 / trials;
  const center = (rate + z2 / (2 * trials)) / denominator;
  const halfWidth = z * Math.sqrt(
    (rate * (1 - rate) + z2 / (4 * trials)) / trials,
  ) / denominator;
  return {
    lower: successes === 0 ? 0 : Math.max(0, center - halfWidth),
    upper: successes === trials ? 1 : Math.min(1, center + halfWidth),
    level: 0.95,
    method: "wilson_score",
  };
}

function nonOverlappingRows(rows) {
  const selected = [];
  let availableAt = -Infinity;
  for (const row of rows) {
    const start = Date.parse(row.window_start);
    if (start < availableAt) continue;
    selected.push(row);
    availableAt = Date.parse(row.window_end);
  }
  return selected;
}

function distributionFor(rows, binCount) {
  const width = 1 / binCount;
  const bins = Array.from({ length: binCount }, (_, index) => ({
    lower: index * width,
    upper: (index + 1) * width,
    windows: 0,
    positive_windows: 0,
    negative_windows: 0,
    density: 0,
    historical_reset_rate: null,
  }));
  for (const row of rows) {
    const index = Math.min(binCount - 1, Math.floor(row.probability / width));
    const bin = bins[index];
    bin.windows += 1;
    if (row.label === 1) bin.positive_windows += 1;
    else bin.negative_windows += 1;
  }
  for (const bin of bins) {
    bin.density = rows.length === 0 ? 0 : bin.windows / (rows.length * width);
    bin.historical_reset_rate = bin.windows === 0
      ? null
      : bin.positive_windows / bin.windows;
  }
  return {
    type: "histogram",
    bin_count: binCount,
    bin_width: width,
    bins,
  };
}

function floorProbabilityGridIndex(value) {
  return Math.floor(
    value * PROBABILITY_GRID_SCALE + PROBABILITY_GRID_EPSILON,
  );
}

function ceilProbabilityGridIndex(value) {
  return Math.ceil(
    value * PROBABILITY_GRID_SCALE - PROBABILITY_GRID_EPSILON,
  );
}

function distributionSummaryFor(rows) {
  if (rows.length === 0) {
    return {
      mean_probability: null,
      standard_deviation: null,
      observed_range: {
        lower: null,
        upper: null,
      },
      display_range: {
        lower: null,
        upper: null,
        standard_deviations: DISPLAY_STANDARD_DEVIATIONS,
        clipped_below: 0,
        clipped_above: 0,
      },
      suggested_threshold: {
        probability: null,
        standard_deviations: SUGGESTED_THRESHOLD_STANDARD_DEVIATIONS,
      },
    };
  }

  let mean = 0;
  let squaredDifferenceSum = 0;
  let observedLower = Infinity;
  let observedUpper = -Infinity;
  rows.forEach((row, index) => {
    const probability = row.probability;
    const count = index + 1;
    const difference = probability - mean;
    mean += difference / count;
    squaredDifferenceSum += difference * (probability - mean);
    observedLower = Math.min(observedLower, probability);
    observedUpper = Math.max(observedUpper, probability);
  });
  const standardDeviation = Math.sqrt(
    Math.max(0, squaredDifferenceSum / rows.length),
  );

  let displayLowerIndex = floorProbabilityGridIndex(Math.max(
    0,
    mean - DISPLAY_STANDARD_DEVIATIONS * standardDeviation,
  ));
  let displayUpperIndex = ceilProbabilityGridIndex(Math.min(
    1,
    mean + DISPLAY_STANDARD_DEVIATIONS * standardDeviation,
  ));

  const minimumDisplayGridSteps =
    MINIMUM_DISPLAY_RANGE * PROBABILITY_GRID_SCALE;
  if (displayUpperIndex - displayLowerIndex < minimumDisplayGridSteps) {
    const missingSteps = minimumDisplayGridSteps -
      (displayUpperIndex - displayLowerIndex);
    displayLowerIndex = Math.max(
      0,
      Math.floor(displayLowerIndex - missingSteps / 2),
    );
    displayUpperIndex = Math.min(
      PROBABILITY_GRID_SCALE,
      Math.ceil(displayUpperIndex + missingSteps / 2),
    );
  }
  if (displayUpperIndex - displayLowerIndex < minimumDisplayGridSteps) {
    if (displayLowerIndex === 0) {
      displayUpperIndex = minimumDisplayGridSteps;
    } else {
      displayLowerIndex = PROBABILITY_GRID_SCALE - minimumDisplayGridSteps;
    }
  }
  const displayLower = displayLowerIndex / PROBABILITY_GRID_SCALE;
  const displayUpper = displayUpperIndex / PROBABILITY_GRID_SCALE;

  const suggestedProbability = Math.min(
    0.99,
    Math.max(
      0.01,
      ceilProbabilityGridIndex(
        mean + SUGGESTED_THRESHOLD_STANDARD_DEVIATIONS * standardDeviation,
      ) / PROBABILITY_GRID_SCALE,
    ),
  );

  return {
    mean_probability: mean,
    standard_deviation: standardDeviation,
    observed_range: {
      lower: observedLower,
      upper: observedUpper,
    },
    display_range: {
      lower: displayLower,
      upper: displayUpper,
      standard_deviations: DISPLAY_STANDARD_DEVIATIONS,
      clipped_below: rows.filter((row) =>
        row.probability < displayLower
      ).length,
      clipped_above: rows.filter((row) =>
        row.probability > displayUpper
      ).length,
    },
    suggested_threshold: {
      probability: suggestedProbability,
      standard_deviations: SUGGESTED_THRESHOLD_STANDARD_DEVIATIONS,
    },
  };
}

function quantile(sorted, probability) {
  if (sorted.length === 0) return null;
  const index = (sorted.length - 1) * probability;
  const lower = Math.floor(index);
  const upper = Math.ceil(index);
  if (lower === upper) return sorted[lower];
  return sorted[lower] + (sorted[upper] - sorted[lower]) * (index - lower);
}

function kdeBandwidth(probabilities) {
  if (probabilities.length < 2) return 0.05;
  const mean = probabilities.reduce((sum, value) => sum + value, 0) /
    probabilities.length;
  const variance = probabilities.reduce(
    (sum, value) => sum + (value - mean) ** 2,
    0,
  ) / probabilities.length;
  const sorted = [...probabilities].sort((left, right) => left - right);
  const interquartileRange = quantile(sorted, 0.75) - quantile(sorted, 0.25);
  const robustScale = interquartileRange > 0
    ? Math.min(Math.sqrt(variance), interquartileRange / 1.34)
    : Math.sqrt(variance);
  const silverman = 0.9 * robustScale * probabilities.length ** -0.2;
  return Math.max(0.01, Math.min(0.15, silverman || 0.05));
}

function reflectedKernelDensity(probabilities, x, bandwidth) {
  if (probabilities.length === 0) return 0;
  const normalizer = Math.sqrt(2 * Math.PI) * bandwidth;
  const kernel = (distance) =>
    Math.exp(-0.5 * (distance / bandwidth) ** 2) / normalizer;
  return probabilities.reduce((sum, probability) =>
    sum +
      kernel(x - probability) +
      kernel(x + probability) +
      kernel(x - (2 - probability)),
  0) / probabilities.length;
}

function thresholdValues(step) {
  const count = Math.floor(1 / step);
  const values = Array.from({ length: count + 1 }, (_, index) =>
    Math.min(1, index * step)
  );
  if (values.at(-1) !== 1) values.push(1);
  return [...new Set(values.map((value) => Number(value.toFixed(12))))];
}

function thresholdCurve(rows, scorableOutcomeKeys, step) {
  return thresholdValues(step).map((threshold) => {
    const selected = rows.filter((row) => row.probability > threshold);
    const selectedPositive = selected.filter((row) => row.label === 1);
    const independent = nonOverlappingRows(selected);
    const independentPositive = independent.filter((row) => row.label === 1);
    const hitOutcomeKeys = new Set(
      selected.flatMap((row) => (row.outcome_refs ?? []).map(exactRefKey)),
    );
    return {
      threshold,
      selected_windows: selected.length,
      selected_positive_windows: selectedPositive.length,
      descriptive_window_reset_rate: selected.length === 0
        ? null
        : selectedPositive.length / selected.length,
      non_overlapping_windows: independent.length,
      non_overlapping_positive_windows: independentPositive.length,
      historical_reset_rate: independent.length === 0
        ? null
        : independentPositive.length / independent.length,
      historical_reset_rate_interval_95: wilsonInterval(
        independentPositive.length,
        independent.length,
      ),
      scorable_events: scorableOutcomeKeys.size,
      events_hit: hitOutcomeKeys.size,
      event_recall: scorableOutcomeKeys.size === 0
        ? null
        : hitOutcomeKeys.size / scorableOutcomeKeys.size,
    };
  });
}

function compactPoints(rows, curve) {
  const probabilities = rows.map((row) => row.probability);
  const bandwidth = kdeBandwidth(probabilities);
  return curve.map((point) => {
    const pointSampleGatePassed =
      point.non_overlapping_windows >= PROBABILITY_PROFILE_POINT_MINIMUM_WINDOWS;
    return {
      probability: point.threshold,
      density: reflectedKernelDensity(
        probabilities,
        point.threshold,
        bandwidth,
      ),
      confidence_above: pointSampleGatePassed
        ? point.historical_reset_rate
        : null,
      historical_hit_rate_above: point.historical_reset_rate,
      sample_count_above: point.non_overlapping_windows,
      confidence_interval:
        point.historical_reset_rate_interval_95,
      point_sample_gate: {
        minimum_windows: PROBABILITY_PROFILE_POINT_MINIMUM_WINDOWS,
        evaluated_windows: point.non_overlapping_windows,
        passed: pointSampleGatePassed,
      },
      window_count_above: point.selected_windows,
      event_recall: point.event_recall,
    };
  });
}

function profileSemantics(sourceMode = "walk_forward") {
  const probabilityDescription = sourceMode === "as_issued"
    ? "as-issued cumulative first-reset probability through the selected hourly horizon"
    : "walk-forward out-of-sample cumulative first-reset probability through the selected hourly horizon";
  return {
    probability: probabilityDescription,
    positive_label:
      "an eligible confirmed reset starts after the forecast anchor and overlaps the half-open horizon",
    negative_label:
      "no eligible reset overlaps and negative-label-eligible coverage spans the entire half-open horizon",
    censored_label:
      "immature windows, incomplete coverage, ambiguous outcomes, and anchors inside an outcome are excluded",
    descriptive_window_rate:
      "uses all eligible hourly anchors and is descriptive because horizons can overlap",
    historical_reset_rate:
      "uses a chronological non-overlapping subset; its Wilson 95% interval is observational historical reliability, not model confidence",
    confidence_above_field:
      "compact transport alias for historical_hit_rate_above; it is not extraction confidence, epistemic confidence, or forecast probability",
    density:
      "boundary-reflected Gaussian kernel density over eligible probabilities",
    display_range:
      "visualization-only range over eligible probabilities; clipped rows remain included in all statistics, samples, and threshold calculations",
    suggested_threshold:
      "mean plus two population standard deviations, rounded up to a real one-percent threshold point and bounded to 0.01 through 0.99",
    threshold_comparison: "probability strictly greater than threshold",
    excluded_metrics: [
      "extraction_confidence",
      "data_quality",
      "epistemic_uncertainty",
    ],
  };
}

/**
 * Builds a single horizon calibration profile directly from pre-classified
 * out-of-sample (walk-forward or as-issued) rows.
 */
export function buildProbabilityThresholdProfileFromRows({
  rows,
  horizonHours,
  evaluationCutoff,
  modelRelease = MODEL_VERSION_PREFIX,
  minimumWindows = 1008,
  minimumEvents = 20,
  exclusions = {},
  binCount = DEFAULT_BIN_COUNT,
  thresholdStep = DEFAULT_THRESHOLD_STEP,
  lineage = {},
  sourceMode = "walk_forward",
  emptyReason = "no_mature_covered_windows",
}) {
  const horizon = parseProbabilityProfileHorizon(horizonHours);
  validateProfileOptions({
    horizonHours: horizon,
    minimumWindows,
    minimumEvents,
    binCount,
    thresholdStep,
  });
  if (finiteTimestamp(evaluationCutoff) === null) {
    throw new TypeError("evaluationCutoff must be a valid timestamp");
  }
  const sortedRows = [...(rows ?? [])]
    .filter((row) =>
      boundedProbability(row?.probability) !== null &&
      (row?.label === 0 || row?.label === 1) &&
      typeof row?.window_start === "string" &&
      typeof row?.window_end === "string"
    )
    .sort((left, right) => left.window_start.localeCompare(right.window_start));
  const scorableOutcomeKeys = new Set(
    sortedRows.flatMap((row) => (row.outcome_refs ?? []).map(exactRefKey)),
  );
  const gate = {
    minimum_windows: minimumWindows,
    minimum_events: minimumEvents,
    evaluated_windows: sortedRows.length,
    evaluated_events: scorableOutcomeKeys.size,
    windows_passed: sortedRows.length >= minimumWindows,
    events_passed: scorableOutcomeKeys.size >= minimumEvents,
  };
  gate.passed = gate.windows_passed && gate.events_passed;
  const distribution = distributionFor(sortedRows, binCount);
  const distributionSummary = distributionSummaryFor(sortedRows);
  const curve = thresholdCurve(sortedRows, scorableOutcomeKeys, thresholdStep);
  return {
    schema_version: NOTIFICATION_THRESHOLD_CALIBRATION_VERSION,
    detail_schema_version: PROBABILITY_THRESHOLD_PROFILE_VERSION,
    status: sortedRows.length === 0
      ? "insufficient"
      : gate.passed
        ? "available"
        : "preliminary",
    reason: sortedRows.length === 0
      ? emptyReason
      : gate.passed
        ? null
        : "minimum_sample_gate_not_met",
    preliminary: !gate.passed,
    horizon_hours: horizon,
    evaluation_cutoff: new Date(evaluationCutoff).toISOString(),
    model_release: modelRelease,
    sample_count: sortedRows.length,
    min_sample_count: minimumWindows,
    event_count: scorableOutcomeKeys.size,
    min_event_count: minimumEvents,
    points: sortedRows.length === 0 ? [] : compactPoints(sortedRows, curve),
    sample_gate: gate,
    sample: {
      positive_windows: sortedRows.filter((row) => row.label === 1).length,
      negative_windows: sortedRows.filter((row) => row.label === 0).length,
      first_window_start: sortedRows[0]?.window_start ?? null,
      last_window_start: sortedRows.at(-1)?.window_start ?? null,
    },
    exclusions: { ...exclusions },
    distribution_summary: distributionSummary,
    distribution,
    threshold_curve: sortedRows.length === 0 ? [] : curve,
    lineage: {
      source_mode: sourceMode,
      ...lineage,
      evaluated_row_hash: hashLabel(sortedRows),
    },
    semantics: profileSemantics(sourceMode),
  };
}

/**
 * Builds a probability threshold profile directly from prediction records,
 * outcomes, and coverage intervals (used by unit tests and offline tools).
 */
export function buildProbabilityThresholdProfile({
  predictions,
  outcomes,
  ambiguousOutcomes = [],
  coverageIntervals,
  evaluationCutoff,
  horizonHours,
  modelRelease = MODEL_VERSION_PREFIX,
  minimumWindows = 1008,
  minimumEvents = 20,
  binCount = DEFAULT_BIN_COUNT,
  thresholdStep = DEFAULT_THRESHOLD_STEP,
  lineage = {},
}) {
  const horizon = parseProbabilityProfileHorizon(horizonHours);
  validateProfileOptions({
    horizonHours: horizon,
    minimumWindows,
    minimumEvents,
    binCount,
    thresholdStep,
  });
  if (finiteTimestamp(evaluationCutoff) === null) {
    throw new TypeError("evaluationCutoff must be a valid timestamp");
  }
  const normalizedCoverage = [...coverageIntervals]
    .map((interval) => ({ start: interval.start, end: interval.end }))
    .filter((interval) =>
      finiteTimestamp(interval.start) !== null &&
      finiteTimestamp(interval.end) !== null &&
      Date.parse(interval.end) > Date.parse(interval.start)
    )
    .sort((left, right) => left.start.localeCompare(right.start));
  const selection = selectLatestIssuedPredictionsByAnchor(predictions, {
    horizonHours: horizon,
    modelRelease,
  });
  const exclusions = {
    ...selection.excluded,
    immature: 0,
    censored_anchor_inside_outcome: 0,
    censored_ambiguous_outcome: 0,
    censored_incomplete_coverage: 0,
  };
  const rows = [];
  for (const prediction of selection.selected) {
    const classification = classifyWindow({
      prediction,
      horizonHours: horizon,
      evaluationCutoff,
      outcomes,
      ambiguousOutcomes,
      coverageIntervals: normalizedCoverage,
    });
    if (!["positive", "negative"].includes(classification.status)) {
      exclusions[classification.status] += 1;
      continue;
    }
    rows.push({
      prediction_ref: exactRef(prediction),
      model_version: prediction.data.model.version,
      issued_at: prediction.data.issued_at,
      knowledge_cutoff: prediction.data.knowledge_cutoff,
      window_start: classification.start,
      window_end: classification.end,
      probability:
        prediction.data.slots[horizon - 1].reset_by_end_probability,
      label: classification.status === "positive" ? 1 : 0,
      outcome_refs: classification.outcomeRefs,
    });
  }
  return buildProbabilityThresholdProfileFromRows({
    rows,
    horizonHours: horizon,
    evaluationCutoff,
    modelRelease,
    minimumWindows,
    minimumEvents,
    exclusions,
    binCount,
    thresholdStep,
    lineage,
    sourceMode: "as_issued",
    emptyReason: "no_mature_covered_as_issued_windows",
  });
}

/**
 * Builds the complete precomputed calibration-profiles/1 artifact covering
 * all UI notification slider horizons (28 horizons by default).
 */
export function buildCalibrationProfilesArtifact({
  rowsByHorizon = new Map(),
  horizons = UI_NOTIFICATION_HORIZON_HOURS,
  evaluationCutoff,
  generatedAt = new Date().toISOString(),
  modelVersion,
  artifactHash,
  modelRelease = MODEL_VERSION_PREFIX,
  computeBackend = "node-cpu",
  sourceMode = "walk_forward",
  minimumWindows = 1008,
  minimumEvents = 20,
  lineage = {},
  emptyReason = "no_walk_forward_windows",
}) {
  const normalizedHorizons = [
    ...new Set(horizons.map(parseProbabilityProfileHorizon)),
  ].sort((left, right) => left - right);
  const horizonMap = {};
  for (const horizon of normalizedHorizons) {
    const entry = rowsByHorizon instanceof Map
      ? rowsByHorizon.get(horizon)
      : (rowsByHorizon?.[String(horizon)] ?? rowsByHorizon?.[horizon]);
    const rows = Array.isArray(entry) ? entry : (entry?.rows ?? []);
    const exclusions = Array.isArray(entry) ? {} : (entry?.exclusions ?? {});
    horizonMap[String(horizon)] = buildProbabilityThresholdProfileFromRows({
      rows,
      horizonHours: horizon,
      evaluationCutoff,
      modelRelease,
      minimumWindows,
      minimumEvents,
      exclusions,
      lineage,
      sourceMode,
      emptyReason,
    });
  }
  return {
    schema_version: CALIBRATION_PROFILES_SCHEMA_VERSION,
    generated_at: new Date(generatedAt).toISOString(),
    evaluation_cutoff: new Date(evaluationCutoff).toISOString(),
    model_version: modelVersion,
    artifact_hash: artifactHash,
    model_release: modelRelease,
    compute_backend: computeBackend,
    source_mode: sourceMode,
    horizons: horizonMap,
  };
}
