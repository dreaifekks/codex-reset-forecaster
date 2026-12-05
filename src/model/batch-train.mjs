import { randomUUID } from "node:crypto";
import fs from "node:fs/promises";
import path from "node:path";
import { hashLabel } from "../core/hash.mjs";
import { addHours, clamp, toUtcIso } from "../core/time.mjs";
import { UI_NOTIFICATION_HORIZON_HOURS } from "../core/calibration-contract.mjs";
import {
  averagePrecision,
  calibrationFit,
  falseAlertsByMonth,
  medianPolicyPeakAbsoluteError,
} from "./diagnostics.mjs";
import {
  predictHazard,
  trainLogisticHazard,
} from "./logistic-hazard.mjs";
import {
  applyAuthorityTimingMixture,
  DEFAULT_AUTHORITY_TIMING_WITHIN_WINDOW_BASELINE_POWER,
} from "./authority-timing.mjs";
import {
  MODEL_VERSION_PREFIX,
  modelReleaseFromVersion,
} from "./model-version.mjs";
import { modelVersionFor } from "./contract.mjs";
import {
  assertPortableModel,
  buildPortableRidgeModel,
  MODEL_BUNDLE_SCHEMA_VERSION,
  OFFLINE_EVALUATION_SUMMARY_SCHEMA_VERSION,
} from "./portable-model.mjs";
import {
  assessEvaluationSampleGate,
  selectFixedBudgetAlerts,
  summarizeFoldDispositions,
} from "./evaluation.mjs";
import { buildCalibrationProfilesArtifact } from "../query/probability-threshold-profile.mjs";
import { TRAINING_BUNDLE_SCHEMA_VERSION } from "./dataset-export.mjs";

function mean(values) {
  return values.length === 0
    ? null
    : values.reduce((sum, value) => sum + value, 0) / values.length;
}

function median(values) {
  if (values.length === 0) return null;
  const sorted = [...values].sort((left, right) => left - right);
  const middle = Math.floor(sorted.length / 2);
  return sorted.length % 2
    ? sorted[middle]
    : (sorted[middle - 1] + sorted[middle]) / 2;
}

function overlaps(start, end, range) {
  return Date.parse(start) < Date.parse(range.end) &&
    Date.parse(end) > Date.parse(range.start);
}

function sortByProbability(rows) {
  return [...rows].sort((left, right) =>
    right.probability - left.probability || left.anchor.localeCompare(right.anchor),
  );
}

function calibrationBucketsFor(rows) {
  const buckets = Array.from({ length: 10 }, (_, index) => ({
    lower: index / 10,
    upper: (index + 1) / 10,
    predictions: [],
    labels: [],
  }));
  for (const row of rows) {
    const index = Math.min(9, Math.floor(row.probability * 10));
    buckets[index].predictions.push(row.probability);
    buckets[index].labels.push(row.label);
  }
  return buckets.map((bucket) => ({
    lower: bucket.lower,
    upper: bucket.upper,
    count: bucket.labels.length,
    mean_prediction: mean(bucket.predictions),
    observed_rate: mean(bucket.labels),
  }));
}

async function readJson(filePath) {
  const text = await fs.readFile(filePath, "utf8");
  return JSON.parse(text);
}

async function writeJsonAtomic(filePath, value) {
  await fs.mkdir(path.dirname(filePath), { recursive: true });
  const tempPath = `${filePath}.tmp.${process.pid}.${randomUUID()}`;
  await fs.writeFile(tempPath, `${JSON.stringify(value, null, 2)}\n`, "utf8");
  await fs.rename(tempPath, filePath);
}

function trainingOptionsFromManifest(manifest) {
  const hp = manifest.model_hyperparameters;
  return {
    lambda: hp.lambda,
    initialStep: hp.learning_rate,
    gradientTolerance: hp.gradient_tolerance,
    objectiveTolerance: hp.objective_tolerance,
    hessianStep: hp.hessian_step,
    standardizedFeatureClip: hp.standardized_feature_clip,
    maxIterations: hp.max_iterations,
    coefficientPriors: manifest.priors?.coefficient_priors ?? {},
    featureSupportPolicy: manifest.feature_support_policy,
  };
}

function evaluateAnchorCumulativeProbabilities(foldModel, anchorEntry, rowPool) {
  const anchorDate = new Date(anchorEntry.anchor);
  const slotIndices = anchorEntry.slot_row_indices;
  const refractory = anchorEntry.refractory_multipliers;
  const hazardEntries = slotIndices.map((poolIndex, offset) => {
    const start = addHours(anchorDate, offset);
    const rawHazard = predictHazard(foldModel, rowPool[poolIndex]).probability;
    const multiplier = Array.isArray(refractory) ? refractory[offset] : 1;
    return {
      start: toUtcIso(start),
      end: toUtcIso(addHours(start, 1)),
      hazard: clamp(rawHazard, 0, 1) * multiplier,
      interval80: null,
    };
  });

  let conditionedEntries = hazardEntries;
  const auth = anchorEntry.authority_timing;
  if (auth && auth.asserted_time_range && Number.isFinite(auth.prior_reliability)) {
    let allocationHazardEntries = hazardEntries;
    if (
      Array.isArray(auth.allocation_row_indices) &&
      auth.allocation_row_indices.length > 0 &&
      Number.isInteger(auth.allocation_start_offset)
    ) {
      const allocRef = auth.allocation_refractory_multipliers;
      allocationHazardEntries = auth.allocation_row_indices.map((poolIndex, idx) => {
        const start = addHours(anchorDate, auth.allocation_start_offset + idx);
        const rawHazard = predictHazard(foldModel, rowPool[poolIndex]).probability;
        const multiplier = Array.isArray(allocRef) ? allocRef[idx] : 1;
        return {
          start: toUtcIso(start),
          end: toUtcIso(addHours(start, 1)),
          hazard: clamp(rawHazard, 0, 1) * multiplier,
          interval80: null,
        };
      });
    }
    conditionedEntries = applyAuthorityTimingMixture({
      hazardEntries,
      allocationHazardEntries,
      assertedTimeRange: auth.asserted_time_range,
      phase: auth.phase ?? null,
      priorReliability: auth.prior_reliability,
      baselinePower:
        auth.baseline_power ??
        DEFAULT_AUTHORITY_TIMING_WITHIN_WINDOW_BASELINE_POWER,
      signalRef: auth.signal_ref ?? null,
    }).hazardEntries;
  }

  let survival = 1;
  const cumulativeBySlot = new Array(conditionedEntries.length);
  for (let i = 0; i < conditionedEntries.length; i += 1) {
    survival *= 1 - clamp(conditionedEntries[i].hazard, 0, 1);
    cumulativeBySlot[i] = clamp(1 - survival, 0, 1);
  }
  return cumulativeBySlot;
}

/**
 * Trains a compute-agnostic model-bundle/1 from an exported training-bundle/1
 * directory using the built-in Node CPU BFGS ridge logistic hazard solver.
 * Reads ONLY from `datasetDir`; never accesses canonical data_dir.
 */
export async function trainModelBundleFromDataset({
  datasetDir,
  outputDir,
  now = new Date(),
  computeBackend = "node-cpu",
} = {}) {
  if (!datasetDir || !outputDir) {
    throw new TypeError("trainModelBundleFromDataset requires datasetDir and outputDir");
  }
  const trainedAt = new Date(now);
  if (Number.isNaN(trainedAt.getTime())) {
    throw new TypeError("Invalid training timestamp");
  }
  const manifest = await readJson(path.join(datasetDir, "manifest.json"));
  if (manifest?.schema_version !== TRAINING_BUNDLE_SCHEMA_VERSION) {
    throw new Error(
      `Unsupported training bundle schema_version: ${manifest?.schema_version}`,
    );
  }
  const trainDataset = await readJson(
    path.join(datasetDir, manifest.files.train_dataset),
  );
  const walkForwardDoc = await readJson(
    path.join(datasetDir, manifest.files.walk_forward_folds),
  );

  const featureNames = manifest.feature_names;
  const trainOptions = trainingOptionsFromManifest(manifest);

  const fullExamples = [
    ...(trainDataset.negative_examples ?? []).map((entry) => ({
      type: "negative",
      row: entry.row,
      slot: entry.slot,
    })),
    ...(trainDataset.event_intervals ?? []).map((entry) => ({
      type: "event_interval",
      rows: entry.rows,
      exposures: entry.exposures,
      outcome_ref: entry.outcome_ref,
      interval: entry.interval,
    })),
  ];

  const eventCount = (trainDataset.event_intervals ?? []).length;
  const minimumOutcomes = manifest.model_hyperparameters?.minimum_outcomes ?? 3;
  if (eventCount < minimumOutcomes) {
    throw new Error(
      `Training bundle has ${eventCount} confirmed covered outcomes; need at least ${minimumOutcomes}`,
    );
  }

  const fitted = trainLogisticHazard(fullExamples, featureNames, trainOptions);
  if (!fitted.converged) {
    throw new Error(
      `Offline ridge optimization did not converge (${fitted.stop_reason}; gradient_norm=${fitted.gradient_norm})`,
    );
  }

  const versionIdentity = modelVersionFor({
    fitArtifactHash: fitted.artifact_hash,
    modelContractHash: manifest.model_contract_hash,
    algorithmSignature:
      manifest.training_algorithm_signature ?? manifest.model_contract_hash,
  });

  // Walk-forward evaluation + 28-horizon calibration rows from walk_forward_folds.json
  const rowPool = walkForwardDoc.row_pool ?? [];
  const wfPolicy = manifest.walk_forward_policy;
  const topCount = wfPolicy.top_window_hours_per_week;
  const calibrationHorizons =
    manifest.calibration_horizons ?? [...UI_NOTIFICATION_HORIZON_HOURS];
  const rowsByHorizon = new Map(calibrationHorizons.map((h) => [h, []]));

  const evaluatedFolds = [];
  const rejectedFolds = [...(walkForwardDoc.rejected_folds ?? [])];
  const foldDispositions = [];
  const allRows = [];
  const allAlertRows = [];
  const eventResults = [];

  for (const existingDisposition of walkForwardDoc.fold_dispositions ?? []) {
    if (existingDisposition.status === "rejected") {
      foldDispositions.push({ ...existingDisposition });
    }
  }

  for (const fold of walkForwardDoc.folds ?? []) {
    const foldExamples = [
      ...(fold.train?.negative_row_indices ?? []).map((idx) => ({
        type: "negative",
        row: rowPool[idx],
      })),
      ...(fold.train?.event_intervals ?? []).map((entry) => ({
        type: "event_interval",
        rows: entry.row_indices.map((idx) => rowPool[idx]),
        exposures: entry.exposures,
      })),
    ];

    let foldModel;
    try {
      foldModel = trainLogisticHazard(foldExamples, featureNames, trainOptions);
    } catch (error) {
      const rejection = {
        origin: fold.origin,
        end: fold.end,
        reason: "challenger_training_failed",
        diagnostic_hash: hashLabel({
          reason: "challenger_training_failed",
          error: String(error?.message ?? error),
        }),
      };
      rejectedFolds.push(rejection);
      foldDispositions.push({
        origin: fold.origin,
        end: fold.end,
        status: "rejected",
        reason: rejection.reason,
        diagnostic_hash: rejection.diagnostic_hash,
      });
      continue;
    }

    if (!foldModel.converged) {
      const rejection = {
        origin: fold.origin,
        end: fold.end,
        reason: "challenger_nonconverged",
        stop_reason: foldModel.stop_reason,
        diagnostic_hash: hashLabel({
          reason: "challenger_nonconverged",
          stop_reason: foldModel.stop_reason,
        }),
      };
      rejectedFolds.push(rejection);
      foldDispositions.push({
        origin: fold.origin,
        end: fold.end,
        status: "rejected",
        reason: rejection.reason,
        diagnostic_hash: rejection.diagnostic_hash,
      });
      continue;
    }

    const foldModelVersion = modelVersionFor({
      fitArtifactHash: foldModel.artifact_hash,
      modelContractHash: manifest.model_contract_hash,
      algorithmSignature:
        manifest.training_algorithm_signature ?? manifest.model_contract_hash,
    }).modelVersion.replace("reset-model/", "walk-forward/");

    const foldRows = [];
    for (const anchorEntry of fold.anchors ?? []) {
      const cumulative = evaluateAnchorCumulativeProbabilities(
        foldModel,
        anchorEntry,
        rowPool,
      );
      if (anchorEntry.label_4h !== null && cumulative.length >= 4) {
        foldRows.push({
          fold_origin: fold.origin,
          anchor: anchorEntry.anchor,
          window_end: anchorEntry.window_end_4h,
          probability: cumulative[3],
          baseline_probability: fold.baseline_4h,
          label: anchorEntry.label_4h,
        });
      }
      const calLabels = anchorEntry.calibration_labels ?? {};
      for (const h of calibrationHorizons) {
        const cal = calLabels[String(h)];
        if (!cal || cumulative.length < h) continue;
        rowsByHorizon.get(h).push({
          window_start: anchorEntry.anchor,
          window_end: toUtcIso(addHours(anchorEntry.anchor, h)),
          probability: cumulative[h - 1],
          label: cal.label,
          outcome_refs: cal.outcome_refs ?? [],
        });
      }
    }

    if (foldRows.length < topCount) {
      const rejection = {
        origin: fold.origin,
        end: fold.end,
        reason: "insufficient_scorable_anchors_for_fixed_alert_budget",
        scorable_anchor_count: foldRows.length,
        diagnostic_hash: hashLabel({
          reason: "insufficient_scorable_anchors_for_fixed_alert_budget",
          scorable_anchor_count: foldRows.length,
        }),
      };
      rejectedFolds.push(rejection);
      foldDispositions.push({
        origin: fold.origin,
        end: fold.end,
        status: "rejected",
        reason: rejection.reason,
        diagnostic_hash: rejection.diagnostic_hash,
      });
      continue;
    }

    const alerts = selectFixedBudgetAlerts(foldRows, topCount);
    const ranked = sortByProbability(foldRows);
    const foldEvents = fold.events ?? [];
    for (const event of foldEvents) {
      const eventStart = Date.parse(event.occurred_time_range.start);
      const eligibleRows = foldRows.filter((row) =>
        Date.parse(row.anchor) < eventStart &&
        overlaps(row.anchor, row.window_end, event.occurred_time_range),
      );
      if (eligibleRows.length === 0) continue;
      const matching = alerts.filter((alert) =>
        Date.parse(alert.anchor) < eventStart &&
        overlaps(alert.anchor, alert.window_end, event.occurred_time_range),
      );
      const highestPrior = sortByProbability(eligibleRows)[0] ?? null;
      const policyPeak = sortByProbability(
        alerts.filter((alert) => Date.parse(alert.anchor) < eventStart),
      )[0] ?? null;
      const highestPriorRank = highestPrior
        ? ranked.findIndex((row) => row.anchor === highestPrior.anchor) + 1
        : null;
      const leadHours = matching.length === 0
        ? null
        : Math.max(...matching.map((alert) =>
            (eventStart - Date.parse(alert.anchor)) / 3_600_000,
          ));
      eventResults.push({
        outcome_ref: event.outcome_ref,
        occurred_time_range: event.occurred_time_range,
        fold_origin: fold.origin,
        hit: matching.length > 0,
        settlement: matching.length > 0 ? "hit" : "miss",
        useful_lead_hours: leadHours,
        maximum_prior_probability: highestPrior?.probability ?? 0,
        highest_prior_rank: highestPriorRank,
        alert_rank_cutoff: Math.min(topCount, ranked.length),
        forecast_issued_at: highestPrior?.anchor ?? fold.origin,
        ranked_window: highestPrior
          ? {
              start: highestPrior.anchor,
              end: highestPrior.window_end,
              probability: highestPrior.probability,
            }
          : null,
        policy_peak_window: policyPeak
          ? {
              start: policyPeak.anchor,
              end: policyPeak.window_end,
              probability: policyPeak.probability,
            }
          : null,
        model_version: foldModelVersion,
      });
    }

    const foldBrier = mean(
      foldRows.map((row) => (row.probability - row.label) ** 2),
    );
    const foldCalibration = calibrationBucketsFor(foldRows);
    const foldEce = foldRows.length === 0
      ? null
      : foldCalibration.reduce((sum, bucket) =>
          sum + (bucket.count === 0
            ? 0
            : (bucket.count / foldRows.length) *
              Math.abs(bucket.mean_prediction - bucket.observed_rate)), 0);
    const foldLabelFingerprint = hashLabel(
      [...foldRows]
        .sort((left, right) => left.anchor.localeCompare(right.anchor))
        .map((row) => ({
          anchor: row.anchor,
          window_end: row.window_end,
          label: row.label,
        })),
    );
    const evaluatedFold = {
      origin: fold.origin,
      end: fold.end,
      label_fingerprint: foldLabelFingerprint,
      training_event_count: fold.training_event_count,
      training_exposure_hours: fold.training_exposure_hours,
      training_data_hash: foldModel.training_data_hash,
      model_version: foldModelVersion,
      evaluated_windows: foldRows.length,
      event_count: foldEvents.length,
      unscorable_event_count: fold.unscorable_event_count ?? 0,
      censored_ambiguous_outcome_count:
        fold.censored_ambiguous_outcome_count ?? 0,
      top_window_count: topCount,
      selected_alert_count: alerts.length,
      required_anchor_count: fold.required_anchor_count,
      covered_anchor_count: fold.covered_anchor_count,
      coverage_fraction: fold.coverage_fraction,
      brier_score: foldBrier,
      expected_calibration_error: foldEce,
      calibration: foldCalibration,
      evaluated_window_hash: hashLabel(foldRows),
    };
    evaluatedFolds.push(evaluatedFold);
    foldDispositions.push({
      origin: evaluatedFold.origin,
      end: evaluatedFold.end,
      status: "accepted",
      evaluated_window_hash: evaluatedFold.evaluated_window_hash,
    });
    allRows.push(...foldRows);
    allAlertRows.push(...alerts);
  }

  foldDispositions.sort((left, right) => left.origin.localeCompare(right.origin));

  const brier = mean(allRows.map((row) => (row.probability - row.label) ** 2));
  const baselineBrier = mean(
    allRows.map((row) => (row.baseline_probability - row.label) ** 2),
  );
  const brierSkill = brier === null || baselineBrier === null || baselineBrier === 0
    ? null
    : 1 - brier / baselineBrier;
  const logLoss = mean(allRows.map((row) => {
    const probability = clamp(row.probability, 1e-12, 1 - 1e-12);
    return -(row.label * Math.log(probability) +
      (1 - row.label) * Math.log(1 - probability));
  }));
  const eventWindowRecall = eventResults.length === 0
    ? null
    : eventResults.filter((event) => event.hit).length / eventResults.length;
  const falseAlerts = allAlertRows.filter((row) => row.label === 0).length;
  const calibrationBuckets = calibrationBucketsFor(allRows);
  const expectedCalibrationError = allRows.length === 0
    ? null
    : calibrationBuckets.reduce((sum, bucket) =>
        sum + (bucket.count === 0
          ? 0
          : (bucket.count / allRows.length) *
            Math.abs(bucket.mean_prediction - bucket.observed_rate)), 0);
  const calibrationRegression = allRows.length > 0
    ? calibrationFit(allRows)
    : { intercept: null, slope: null };
  const sampleGate = assessEvaluationSampleGate(
    {
      evaluated_windows: allRows.length,
      evaluated_events: eventResults.length,
    },
    {
      minimum_live_evaluation_windows: wfPolicy.minimum_live_evaluation_windows,
      minimum_live_evaluation_events: wfPolicy.minimum_live_evaluation_events,
    },
  );
  const dispositionSummary = summarizeFoldDispositions(foldDispositions);
  const gate = {
    minimum_event_window_recall: wfPolicy.minimum_event_window_recall,
    require_brier_skill_above: wfPolicy.require_brier_skill_above,
    maximum_expected_calibration_error:
      wfPolicy.maximum_expected_calibration_error,
    event_window_recall_passed:
      eventWindowRecall !== null &&
      eventWindowRecall >= wfPolicy.minimum_event_window_recall,
    brier_skill_passed:
      brierSkill !== null && brierSkill > wfPolicy.require_brier_skill_above,
    calibration_passed:
      expectedCalibrationError !== null &&
      expectedCalibrationError <= wfPolicy.maximum_expected_calibration_error,
    coverage_passed:
      evaluatedFolds.length > 0 &&
      rejectedFolds.every((fold) => fold.reason !== "incomplete_fold_coverage") &&
      evaluatedFolds.every((fold) => fold.coverage_fraction === 1),
    fold_disposition_passed:
      evaluatedFolds.length > 0 && dispositionSummary.passed,
    ...sampleGate,
  };
  gate.passed = gate.event_window_recall_passed &&
    gate.brier_skill_passed &&
    gate.calibration_passed &&
    gate.coverage_passed &&
    gate.fold_disposition_passed &&
    gate.sample_threshold_passed;

  const validationStatus = gate.passed ? "validated" : "provisional";

  const portableModel = buildPortableRidgeModel(fitted, {
    validationStatus,
    computeBackend,
    modelVersion: versionIdentity.modelVersion,
    modelContractHash: manifest.model_contract_hash,
    evaluationContractHash: manifest.evaluation_contract_hash,
    featureSchemaVersion: manifest.feature_schema_version,
    configHash: manifest.config_hash,
    trainingCutoff: manifest.knowledge_cutoff,
    trainedAt: trainedAt.toISOString(),
    calibrator: manifest.model_hyperparameters?.calibrator ?? null,
    lineage: manifest.lineage ?? {},
  });
  assertPortableModel(portableModel, {
    featureNames,
    featureSchemaVersion: manifest.feature_schema_version,
    modelContractHash: manifest.model_contract_hash,
    requireConverged: true,
  });

  const metrics = {
    evaluated_windows: allRows.length,
    evaluated_events: eventResults.length,
    event_window_recall: eventWindowRecall,
    brier_score: brier,
    baseline_brier_score: baselineBrier,
    brier_skill: brierSkill,
    expected_calibration_error: expectedCalibrationError,
    calibration_intercept: calibrationRegression.intercept,
    calibration_slope: calibrationRegression.slope,
    average_precision: allRows.length > 0 ? averagePrecision(allRows) : null,
    log_loss: logLoss,
    false_high_probability_alerts: falseAlerts,
    false_high_probability_alerts_by_month:
      falseAlertsByMonth(allAlertRows, -Infinity),
    false_alerts_top_n_policy: falseAlerts,
    false_probability_ge_0_5_windows:
      allRows.filter((row) => row.probability >= 0.5 && row.label === 0).length,
    median_useful_lead_hours: median(
      eventResults
        .map((event) => event.useful_lead_hours)
        .filter((value) => value !== null),
    ),
    median_policy_peak_absolute_error_hours:
      medianPolicyPeakAbsoluteError(eventResults),
  };

  const evaluationSummary = {
    schema_version: OFFLINE_EVALUATION_SUMMARY_SCHEMA_VERSION,
    evaluation_version: "reset-evaluation/0.4.0",
    mode: "walk_forward",
    evidence_mode: manifest.evidence_mode,
    generated_at: trainedAt.toISOString(),
    evaluation_cutoff: manifest.evaluation_cutoff,
    compute_backend: computeBackend,
    validation_status: validationStatus,
    outcome_coverage_providers: [...manifest.outcome_coverage_providers],
    model: {
      model_version: portableModel.model_version,
      artifact_hash: portableModel.artifact_hash,
      architecture: portableModel.architecture,
      compute_backend: computeBackend,
      feature_schema_version: portableModel.feature_schema_version,
      model_contract_hash: portableModel.model_contract_hash,
      training_cutoff: portableModel.training_cutoff,
    },
    alert_policy: {
      type: "fixed_top_n_per_fold",
      budget: topCount,
      tie_breaker: "earlier_anchor",
    },
    folds: evaluatedFolds,
    rejected_folds: rejectedFolds,
    fold_dispositions: foldDispositions,
    provenance: {
      config_hash: manifest.config_hash,
      model_contract_hash: manifest.model_contract_hash,
      evaluation_contract_hash: manifest.evaluation_contract_hash,
      feature_schema_version: manifest.feature_schema_version,
      fold_signature: hashLabel(evaluatedFolds),
      fold_disposition_hash: dispositionSummary.disposition_hash,
      evaluation_sample_hash: hashLabel(allRows),
      outcome_refs:
        manifest.lineage?.evaluation_outcome_refs ??
        manifest.lineage?.training_outcome_snapshot_refs ??
        [],
      coverage_assertion_refs:
        manifest.lineage?.evaluation_coverage_assertion_refs ??
        manifest.lineage?.training_coverage_assertion_refs ??
        [],
    },
    metrics,
    calibration: calibrationBuckets,
    events: eventResults,
    gate,
  };

  const modelRelease =
    modelReleaseFromVersion(portableModel.model_version) ?? MODEL_VERSION_PREFIX;
  const calibrationProfiles = buildCalibrationProfilesArtifact({
    rowsByHorizon,
    horizons: calibrationHorizons,
    evaluationCutoff: manifest.evaluation_cutoff,
    generatedAt: trainedAt.toISOString(),
    modelVersion: portableModel.model_version,
    artifactHash: portableModel.artifact_hash,
    modelRelease,
    computeBackend,
    sourceMode: "walk_forward",
    minimumWindows: wfPolicy.minimum_live_evaluation_windows,
    minimumEvents: wfPolicy.minimum_live_evaluation_events,
    lineage: {
      training_cutoff: manifest.knowledge_cutoff,
      model_contract_hash: manifest.model_contract_hash,
      fold_signature: hashLabel(evaluatedFolds),
    },
    emptyReason: evaluatedFolds.length === 0
      ? "walk_forward_folds_unavailable"
      : "no_mature_covered_windows",
  });

  const bundleManifest = {
    schema_version: MODEL_BUNDLE_SCHEMA_VERSION,
    created_at: trainedAt.toISOString(),
    model_version: portableModel.model_version,
    artifact_hash: portableModel.artifact_hash,
    architecture: portableModel.architecture,
    compute_backend: computeBackend,
    validation_status: validationStatus,
    training_cutoff: portableModel.training_cutoff,
    feature_schema_version: portableModel.feature_schema_version,
    model_contract_hash: portableModel.model_contract_hash,
    files: {
      model: "model.json",
      evaluation_summary: "evaluation-summary.json",
      calibration_profiles: "calibration-profiles.json",
    },
  };

  await fs.mkdir(outputDir, { recursive: true });
  await Promise.all([
    writeJsonAtomic(path.join(outputDir, "manifest.json"), bundleManifest),
    writeJsonAtomic(path.join(outputDir, "model.json"), portableModel),
    writeJsonAtomic(
      path.join(outputDir, "evaluation-summary.json"),
      evaluationSummary,
    ),
    writeJsonAtomic(
      path.join(outputDir, "calibration-profiles.json"),
      calibrationProfiles,
    ),
  ]);

  return {
    output_dir: path.resolve(outputDir),
    manifest: bundleManifest,
    model: portableModel,
    evaluation_summary: evaluationSummary,
    calibration_profiles: calibrationProfiles,
  };
}
