import fs from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { ceilHour } from "../core/time.mjs";
import {
  CALIBRATION_PROFILES_SCHEMA_VERSION,
  NOTIFICATION_THRESHOLD_CALIBRATION_VERSION,
  UI_NOTIFICATION_HORIZON_HOURS,
} from "../core/calibration-contract.mjs";
import { SqliteStore } from "../store/sqlite-store.mjs";
import { FEATURE_NAMES, buildInMemoryForecastFeatures } from "./features.mjs";
import { evaluationContractHash, modelContractHash } from "./contract.mjs";
import { assessEvaluationSampleGate } from "./evaluation.mjs";
import {
  assertPortableModel,
  MODEL_BUNDLE_SCHEMA_VERSION,
  OFFLINE_EVALUATION_SUMMARY_SCHEMA_VERSION,
} from "./portable-model.mjs";
import { assessLiveForecastPromotionGuard } from "./live-forecast-guard.mjs";
import { verifiedCoverageAssertionRevisions } from "../pipeline/coverage.mjs";
import { processRecords } from "../pipeline/run.mjs";
import { assessEvaluationLineageFreshness } from "../runtime/readiness.mjs";
import { createPublicationLedger } from "../notifications/ledger.mjs";
import { createPublicationProjector } from "../notifications/projector.mjs";
import {
  createForecastInputProjector,
  createForecastInputStream,
} from "../notifications/forecast-input.mjs";

const SAME_FOLD_REGRESSION_TOLERANCE = 1e-12;

function isUtcTimestamp(value) {
  return typeof value === "string" &&
    value.endsWith("Z") &&
    Number.isFinite(Date.parse(value));
}

function isPlainObject(value) {
  return Boolean(value && typeof value === "object" && !Array.isArray(value));
}

function foldWindowKey(fold) {
  if (
    !isPlainObject(fold) ||
    typeof fold.origin !== "string" ||
    typeof fold.end !== "string" ||
    !Number.isInteger(fold.evaluated_windows) ||
    fold.evaluated_windows <= 0
  ) {
    return null;
  }
  return `${fold.origin}|${fold.end}`;
}

function foldsShareIdenticalLabels(prevFold, nextFold) {
  const prevFp =
    typeof prevFold.label_fingerprint === "string" && prevFold.label_fingerprint.length > 0
      ? prevFold.label_fingerprint
      : null;
  const nextFp =
    typeof nextFold.label_fingerprint === "string" && nextFold.label_fingerprint.length > 0
      ? nextFold.label_fingerprint
      : null;
  // Both sides must carry an identical non-empty label_fingerprint; a legacy
  // fold missing label_fingerprint is never treated as label-equal.
  if (!prevFp || !nextFp) return false;
  return prevFp === nextFp && prevFold.evaluated_windows === nextFold.evaluated_windows;
}

function aggregateSharedFoldMetrics(folds) {
  if (!Array.isArray(folds) || folds.length === 0) return null;
  let totalWindows = 0;
  let brierSum = 0;
  for (const fold of folds) {
    const w = fold.evaluated_windows;
    if (!Number.isInteger(w) || w <= 0 || !Number.isFinite(fold.brier_score)) {
      return null;
    }
    totalWindows += w;
    brierSum += w * fold.brier_score;
  }
  if (totalWindows <= 0) return null;

  const hasExactBuckets = folds.every((fold) =>
    Array.isArray(fold.calibration) && fold.calibration.length === 10
  );
  let ece = null;
  if (hasExactBuckets) {
    const counts = new Array(10).fill(0);
    const predSums = new Array(10).fill(0);
    const obsSums = new Array(10).fill(0);
    let bucketTotal = 0;
    for (const fold of folds) {
      for (let i = 0; i < 10; i += 1) {
        const b = fold.calibration[i];
        const count = Number(b?.count ?? 0);
        if (!Number.isInteger(count) || count < 0) return null;
        if (count === 0) continue;
        if (
          !Number.isFinite(b.mean_prediction) ||
          !Number.isFinite(b.observed_rate)
        ) {
          return null;
        }
        counts[i] += count;
        predSums[i] += count * b.mean_prediction;
        obsSums[i] += count * b.observed_rate;
        bucketTotal += count;
      }
    }
    if (bucketTotal > 0) {
      ece = 0;
      for (let i = 0; i < 10; i += 1) {
        if (counts[i] === 0) continue;
        const meanPred = predSums[i] / counts[i];
        const obsRate = obsSums[i] / counts[i];
        ece += (counts[i] / bucketTotal) * Math.abs(meanPred - obsRate);
      }
    }
  } else if (folds.every((fold) => Number.isFinite(fold.expected_calibration_error))) {
    let eceSum = 0;
    for (const fold of folds) {
      eceSum += fold.evaluated_windows * fold.expected_calibration_error;
    }
    ece = eceSum / totalWindows;
  }
  if (!Number.isFinite(ece)) return null;
  return {
    brier_score: brierSum / totalWindows,
    expected_calibration_error: ece,
    evaluated_windows: totalWindows,
  };
}

function compareValidatedEvaluationsOnSharedFolds(previousEval, candidateEval) {
  if (!isPlainObject(previousEval) || !Array.isArray(previousEval.folds)) {
    return {
      allowed: false,
      reason: "no_shared_walk_forward_folds_for_validated_comparison",
      shared_fold_count: 0,
      label_revised_fold_count: 0,
    };
  }
  const prevMap = new Map();
  for (const fold of previousEval.folds) {
    const key = foldWindowKey(fold);
    if (key) prevMap.set(key, fold);
  }
  const nextMap = new Map();
  for (const fold of candidateEval?.folds ?? []) {
    const key = foldWindowKey(fold);
    if (key) nextMap.set(key, fold);
  }
  const overlappingKeys = [...prevMap.keys()].filter((key) => nextMap.has(key));
  if (overlappingKeys.length === 0) {
    return {
      allowed: false,
      reason: "no_shared_walk_forward_folds_for_validated_comparison",
      shared_fold_count: 0,
      label_revised_fold_count: 0,
    };
  }

  const matchedKeys = [];
  const labelRevisedKeys = [];
  for (const key of overlappingKeys) {
    if (foldsShareIdenticalLabels(prevMap.get(key), nextMap.get(key))) {
      matchedKeys.push(key);
    } else {
      labelRevisedKeys.push(key);
    }
  }

  if (matchedKeys.length === 0) {
    return {
      allowed: false,
      reason: "no_shared_walk_forward_folds_for_validated_comparison",
      shared_fold_count: 0,
      label_revised_fold_count: labelRevisedKeys.length,
    };
  }

  const identicalFoldSet =
    matchedKeys.length === prevMap.size &&
    matchedKeys.length === nextMap.size &&
    labelRevisedKeys.length === 0;
  let prevMetrics;
  let nextMetrics;
  if (identicalFoldSet) {
    prevMetrics = {
      brier_score: previousEval.metrics?.brier_score,
      expected_calibration_error:
        previousEval.metrics?.expected_calibration_error,
    };
    nextMetrics = {
      brier_score: candidateEval.metrics?.brier_score,
      expected_calibration_error:
        candidateEval.metrics?.expected_calibration_error,
    };
  } else {
    prevMetrics = aggregateSharedFoldMetrics(
      matchedKeys.map((key) => prevMap.get(key)),
    );
    nextMetrics = aggregateSharedFoldMetrics(
      matchedKeys.map((key) => nextMap.get(key)),
    );
    if (!prevMetrics || !nextMetrics) {
      return {
        allowed: false,
        reason: "shared_fold_metrics_unavailable",
        shared_fold_count: matchedKeys.length,
        label_revised_fold_count: labelRevisedKeys.length,
      };
    }
  }

  if (
    Number.isFinite(prevMetrics.brier_score) &&
    Number.isFinite(nextMetrics.brier_score) &&
    nextMetrics.brier_score >
      prevMetrics.brier_score + SAME_FOLD_REGRESSION_TOLERANCE
  ) {
    return {
      allowed: false,
      reason: "challenger_regressed_brier",
      shared_fold_count: matchedKeys.length,
      label_revised_fold_count: labelRevisedKeys.length,
      previous_brier_score: prevMetrics.brier_score,
      candidate_brier_score: nextMetrics.brier_score,
    };
  }
  if (
    Number.isFinite(prevMetrics.expected_calibration_error) &&
    Number.isFinite(nextMetrics.expected_calibration_error) &&
    nextMetrics.expected_calibration_error >
      prevMetrics.expected_calibration_error + SAME_FOLD_REGRESSION_TOLERANCE
  ) {
    return {
      allowed: false,
      reason: "challenger_regressed_calibration",
      shared_fold_count: matchedKeys.length,
      label_revised_fold_count: labelRevisedKeys.length,
      previous_expected_calibration_error:
        prevMetrics.expected_calibration_error,
      candidate_expected_calibration_error:
        nextMetrics.expected_calibration_error,
    };
  }
  return {
    allowed: true,
    shared_fold_count: matchedKeys.length,
    label_revised_fold_count: labelRevisedKeys.length,
  };
}

export function assertEvaluationSummary(evaluationSummary, model, config) {
  if (!isPlainObject(evaluationSummary)) {
    throw new Error("Model bundle evaluation-summary.json must be a JSON object");
  }
  const expectedModelContract = modelContractHash(config);
  const expectedEvalContract = evaluationContractHash(config);
  if (
    evaluationSummary.schema_version !== OFFLINE_EVALUATION_SUMMARY_SCHEMA_VERSION ||
    evaluationSummary.mode !== "walk_forward" ||
    !isUtcTimestamp(evaluationSummary.generated_at) ||
    !isUtcTimestamp(evaluationSummary.evaluation_cutoff) ||
    typeof evaluationSummary.compute_backend !== "string" ||
    evaluationSummary.compute_backend.trim().length === 0
  ) {
    throw new Error("Model bundle evaluation-summary.json envelope is invalid");
  }
  if (
    !isPlainObject(evaluationSummary.model) ||
    evaluationSummary.model.artifact_hash !== model.artifact_hash ||
    evaluationSummary.model.model_version !== model.model_version ||
    evaluationSummary.model.architecture !== model.architecture ||
    evaluationSummary.model.feature_schema_version !== config.feature_schema_version ||
    evaluationSummary.model.model_contract_hash !== expectedModelContract ||
    evaluationSummary.validation_status !== model.validation_status
  ) {
    throw new Error(
      "Model bundle evaluation-summary.json does not match model.json or runtime model contract",
    );
  }
  if (evaluationSummary.provenance?.evaluation_contract_hash !== expectedEvalContract) {
    throw new Error(
      "Model bundle evaluation-summary.json evaluation_contract_hash does not match runtime config",
    );
  }
  if (
    !isPlainObject(evaluationSummary.metrics) ||
    !isPlainObject(evaluationSummary.gate) ||
    typeof evaluationSummary.gate.passed !== "boolean" ||
    !Array.isArray(evaluationSummary.folds) ||
    !Array.isArray(evaluationSummary.events)
  ) {
    throw new Error(
      "Model bundle evaluation-summary.json is missing required metrics, gate, folds, or events",
    );
  }
  const sampleGate = assessEvaluationSampleGate(
    evaluationSummary.metrics,
    config.model,
  );
  if (model.validation_status === "validated") {
    if (evaluationSummary.gate.passed !== true) {
      throw new Error(
        "Validated model bundle requires evaluation-summary.json gate.passed === true",
      );
    }
    if (!sampleGate.sample_threshold_passed) {
      throw new Error(
        `Validated model bundle does not meet minimum evaluation sample thresholds ` +
        `(windows=${sampleGate.evaluated_windows}/${sampleGate.minimum_live_evaluation_windows}, ` +
        `events=${sampleGate.evaluated_events}/${sampleGate.minimum_live_evaluation_events})`,
      );
    }
  }
  return true;
}

export function assertCalibrationProfiles(calibrationProfiles, model) {
  if (!isPlainObject(calibrationProfiles)) {
    throw new Error("Model bundle calibration-profiles.json must be a JSON object");
  }
  if (
    calibrationProfiles.schema_version !== CALIBRATION_PROFILES_SCHEMA_VERSION ||
    !isUtcTimestamp(calibrationProfiles.generated_at) ||
    !isUtcTimestamp(calibrationProfiles.evaluation_cutoff) ||
    calibrationProfiles.artifact_hash !== model.artifact_hash ||
    calibrationProfiles.model_version !== model.model_version ||
    typeof calibrationProfiles.model_release !== "string" ||
    calibrationProfiles.model_release.trim().length === 0 ||
    !isPlainObject(calibrationProfiles.horizons)
  ) {
    throw new Error(
      "Model bundle calibration-profiles.json is invalid or does not match model.json",
    );
  }
  for (const h of UI_NOTIFICATION_HORIZON_HOURS) {
    const profile = calibrationProfiles.horizons[String(h)];
    if (
      !isPlainObject(profile) ||
      profile.schema_version !== NOTIFICATION_THRESHOLD_CALIBRATION_VERSION ||
      profile.horizon_hours !== h ||
      !["available", "preliminary", "insufficient"].includes(profile.status) ||
      !Number.isInteger(profile.sample_count) ||
      profile.sample_count < 0 ||
      !Number.isInteger(profile.event_count) ||
      profile.event_count < 0 ||
      !Array.isArray(profile.points) ||
      (profile.sample_count > 0 && profile.points.length === 0) ||
      !isPlainObject(profile.distribution_summary)
    ) {
      throw new Error(
        `Model bundle calibration-profiles.json has missing or invalid profile for horizon ${h}h`,
      );
    }
  }
  return true;
}

async function readJson(filePath) {
  const text = await fs.readFile(filePath, "utf8");
  return JSON.parse(text);
}

/**
 * Validates a model-bundle/1 directory against the active runtime contract
 * (manifest, portable model including required family & numerical smoke check,
 * evaluation summary contract & gate/sample thresholds, and all 28 horizon
 * calibration profiles).
 */
export async function validateModelBundle(bundleDir, config) {
  if (!bundleDir || typeof bundleDir !== "string") {
    throw new TypeError("validateModelBundle requires bundleDir");
  }
  const manifest = await readJson(path.join(bundleDir, "manifest.json"));
  if (
    !isPlainObject(manifest) ||
    manifest.schema_version !== MODEL_BUNDLE_SCHEMA_VERSION ||
    !isUtcTimestamp(manifest.created_at) ||
    !isUtcTimestamp(manifest.training_cutoff) ||
    typeof manifest.compute_backend !== "string" ||
    manifest.compute_backend.trim().length === 0
  ) {
    throw new Error(
      `Unsupported or malformed model bundle manifest: ${manifest?.schema_version}`,
    );
  }
  const files = manifest.files ?? {};
  for (const key of ["model", "evaluation_summary", "calibration_profiles"]) {
    if (typeof files[key] !== "string" || files[key].length === 0) {
      throw new Error(`Model bundle manifest missing files.${key}`);
    }
  }
  const [model, evaluationSummary, calibrationProfiles] = await Promise.all([
    readJson(path.join(bundleDir, files.model)),
    readJson(path.join(bundleDir, files.evaluation_summary)),
    readJson(path.join(bundleDir, files.calibration_profiles)),
  ]);

  assertPortableModel(model, {
    featureNames: FEATURE_NAMES,
    featureSchemaVersion: config.feature_schema_version,
    modelContractHash: modelContractHash(config),
    evaluationContractHash: evaluationContractHash(config),
    requireConverged: true,
  });

  if (
    manifest.artifact_hash !== model.artifact_hash ||
    manifest.model_version !== model.model_version ||
    manifest.architecture !== model.architecture ||
    manifest.validation_status !== model.validation_status ||
    manifest.feature_schema_version !== model.feature_schema_version ||
    manifest.model_contract_hash !== model.model_contract_hash ||
    manifest.training_cutoff !== model.training_cutoff
  ) {
    throw new Error("Model bundle manifest fields do not match model.json");
  }

  assertEvaluationSummary(evaluationSummary, model, config);
  assertCalibrationProfiles(calibrationProfiles, model);

  return {
    manifest,
    model,
    evaluationSummary,
    calibrationProfiles,
  };
}

async function readActiveEvaluationForModel(store, model) {
  if (!model?.artifact_hash) return null;
  const pointer = typeof store.readActiveBundlePointer === "function"
    ? await store.readActiveBundlePointer().catch(() => null)
    : null;
  if (
    pointer?.artifact_hash === model.artifact_hash &&
    typeof store.readVersionedBundleFile === "function"
  ) {
    const bundled = await store.readVersionedBundleFile(
      pointer.artifact_hash,
      "evaluation-summary.json",
      null,
    ).catch(() => null);
    if (bundled) return bundled;
  }
  const published = await store.readPublishedJson("evaluation-summary", null).catch(() => null);
  return published?.model?.artifact_hash === model.artifact_hash ? published : null;
}

/**
 * Validates and atomically deploys a model-bundle/1 into:
 *   - models/artifacts/<hash>.json (immutable archive)
 *   - models/bundles/<hash>/{manifest,model,evaluation-summary,calibration-profiles}.json
 *   - models/active-bundle.json (single atomic switch-point pointer)
 *   - models/active-model.json & published/{calibration-profiles,evaluation-summary}.json
 */
export async function publishModelBundle(store, config, {
  bundleDir,
  force = false,
  forceProvisional = false,
  skipLiveGuard = false,
  now = new Date(),
  assessPromotionGuard = assessLiveForecastPromotionGuard,
} = {}) {
  const publishedAt = new Date(now);
  if (Number.isNaN(publishedAt.getTime())) {
    throw new TypeError("Invalid publish timestamp");
  }
  const { manifest, model, evaluationSummary, calibrationProfiles } =
    await validateModelBundle(bundleDir, config);

  // Verify referenced outcome & coverage assertion revisions have not been
  // superseded or retracted in canonical storage before publishing as validated.
  if (force !== true && model.validation_status === "validated") {
    const [currentOutcomes, currentCoverageAssertions] = await Promise.all([
      store.all("reset_outcome"),
      verifiedCoverageAssertionRevisions(
        store,
        config.model.outcome_coverage_providers,
        { config },
      ),
    ]);
    const lineageFreshness = assessEvaluationLineageFreshness({
      evaluationSummary,
      model,
      currentOutcomes,
      currentCoverageAssertions,
    });
    if (!lineageFreshness.fresh) {
      return {
        published: false,
        reason: "evaluation_lineage_stale",
        reasons: lineageFreshness.reasons,
        model_version: model.model_version,
        artifact_hash: model.artifact_hash,
        validation_status: model.validation_status,
      };
    }
  }

  const allowProvisional =
    force === true ||
    forceProvisional === true ||
    config.runtime?.provisional_bootstrap?.enabled === true;
  if (model.validation_status !== "validated") {
    if (!allowProvisional) {
      return {
        published: false,
        reason: "provisional_model_requires_force_provisional_or_bootstrap",
        model_version: model.model_version,
        artifact_hash: model.artifact_hash,
        validation_status: model.validation_status,
        gate: evaluationSummary.gate,
      };
    }
    const minBootstrapOutcomes =
      config.runtime?.provisional_bootstrap?.minimum_outcomes ?? 1;
    if (force !== true && Number(model.event_count ?? 0) < minBootstrapOutcomes) {
      return {
        published: false,
        reason: "provisional_model_insufficient_outcomes",
        model_version: model.model_version,
        artifact_hash: model.artifact_hash,
        validation_status: model.validation_status,
        event_count: model.event_count,
        minimum_outcomes: minBootstrapOutcomes,
      };
    }
  }

  const previousActive = await store.readActiveModel({ invalidAsNull: true });
  let compatiblePrevious = null;
  if (previousActive) {
    try {
      assertPortableModel(previousActive, {
        featureNames: FEATURE_NAMES,
        featureSchemaVersion: config.feature_schema_version,
        modelContractHash: modelContractHash(config),
        requireConverged: true,
      });
      compatiblePrevious = previousActive;
    } catch {
      compatiblePrevious = null;
    }
  }

  // Never downgrade an active validated model to provisional or replace it with
  // a model that regresses on the same walk-forward folds unless --force is set.
  if (
    force !== true &&
    compatiblePrevious &&
    compatiblePrevious.validation_status === "validated"
  ) {
    if (model.validation_status !== "validated") {
      return {
        published: false,
        reason: "cannot_replace_validated_model_with_provisional",
        model_version: model.model_version,
        artifact_hash: model.artifact_hash,
        validation_status: model.validation_status,
        active_model_version: compatiblePrevious.model_version,
        active_artifact_hash: compatiblePrevious.artifact_hash,
      };
    }
    const previousEval = await readActiveEvaluationForModel(
      store,
      compatiblePrevious,
    );
    const comparison = compareValidatedEvaluationsOnSharedFolds(
      previousEval,
      evaluationSummary,
    );
    if (!comparison.allowed) {
      return {
        published: false,
        reason: comparison.reason,
        ...(comparison.reason === "no_shared_walk_forward_folds_for_validated_comparison"
          ? {
              message:
                "Candidate validated model has no shared walk-forward folds with identical label_fingerprint against the active validated model; pass --force to override.",
            }
          : {}),
        shared_fold_count: comparison.shared_fold_count,
        ...(comparison.label_revised_fold_count !== undefined
          ? { label_revised_fold_count: comparison.label_revised_fold_count }
          : {}),
        model_version: model.model_version,
        artifact_hash: model.artifact_hash,
        active_model_version: compatiblePrevious.model_version,
        active_artifact_hash: compatiblePrevious.artifact_hash,
        ...(comparison.previous_brier_score !== undefined
          ? {
              previous_brier_score: comparison.previous_brier_score,
              candidate_brier_score: comparison.candidate_brier_score,
            }
          : {}),
        ...(comparison.previous_expected_calibration_error !== undefined
          ? {
              previous_expected_calibration_error:
                comparison.previous_expected_calibration_error,
              candidate_expected_calibration_error:
                comparison.candidate_expected_calibration_error,
            }
          : {}),
      };
    }
  }

  let guardDecision = null;
  if (
    !skipLiveGuard &&
    config.model.live_forecast_promotion_guard?.enabled === true
  ) {
    const horizonStart = ceilHour(publishedAt);
    const featureData = await buildInMemoryForecastFeatures(store, config, {
      knowledgeCutoff: publishedAt,
      horizonStart,
      horizonHours: 168,
    });
    guardDecision = assessPromotionGuard({
      candidate: model,
      previous: compatiblePrevious,
      snapshots: featureData.slots,
      policy: config.model.live_forecast_promotion_guard,
    });
    if (!guardDecision.passed) {
      return {
        published: false,
        reason: "live_forecast_promotion_guard_blocked",
        model_version: model.model_version,
        artifact_hash: model.artifact_hash,
        validation_status: model.validation_status,
        guard_decision: guardDecision,
      };
    }
  }

  const deployedModel = {
    ...model,
    promoted_at: publishedAt.toISOString(),
    promotion_evaluation: {
      validation_status: model.validation_status,
      compute_backend: model.compute_backend,
      architecture: model.architecture,
      event_window_recall: evaluationSummary.metrics?.event_window_recall ?? null,
      brier_score: evaluationSummary.metrics?.brier_score ?? null,
      brier_skill: evaluationSummary.metrics?.brier_skill ?? null,
      expected_calibration_error:
        evaluationSummary.metrics?.expected_calibration_error ?? null,
      evaluated_windows: evaluationSummary.metrics?.evaluated_windows ?? 0,
      evaluated_events: evaluationSummary.metrics?.evaluated_events ?? 0,
      forced_provisional: model.validation_status !== "validated" &&
        (force === true || forceProvisional === true),
    },
  };

  // 1. Stage immutable archive and complete versioned bundle directory FIRST
  await store.writeModelArtifact(model.artifact_hash, deployedModel);
  await store.writeVersionedBundle(model.artifact_hash, {
    manifest,
    model: deployedModel,
    evaluationSummary,
    calibrationProfiles,
  });

  // 2. Single atomic activation switch via models/active-bundle.json
  await store.writeActiveBundlePointer({
    schema_version: "active-bundle-pointer/1",
    artifact_hash: model.artifact_hash,
    model_version: model.model_version,
    bundle_dir: `bundles/${model.artifact_hash}`,
    published_at: publishedAt.toISOString(),
  });

  // 3. Update mirror files for backward-compatible direct readers
  await store.writeActiveModel(deployedModel, { keepBundlePointer: true });
  await store.writePublishedJson("calibration-profiles", calibrationProfiles);
  await store.writePublishedJson("evaluation-summary", evaluationSummary);

  return {
    published: true,
    reason: model.validation_status === "validated"
      ? "validated_bundle_published"
      : "provisional_bundle_published",
    published_at: publishedAt.toISOString(),
    manifest,
    model: deployedModel,
    evaluation_summary: evaluationSummary,
    calibration_profiles: calibrationProfiles,
    guard_decision: guardDecision,
  };
}

async function copyDirRecursiveIfExists(src, dst) {
  let entries;
  try {
    entries = await fs.readdir(src, { withFileTypes: true });
  } catch (error) {
    if (error.code === "ENOENT") return;
    throw error;
  }
  await fs.mkdir(dst, { recursive: true });
  for (const entry of entries) {
    const srcPath = path.join(src, entry.name);
    const dstPath = path.join(dst, entry.name);
    if (entry.isDirectory()) {
      await copyDirRecursiveIfExists(srcPath, dstPath);
    } else if (entry.isFile()) {
      await fs.copyFile(srcPath, dstPath);
    }
  }
}

/**
 * Offline canonical rule reprocessing.
 * - Default (apply=false): runs a read-only shadow replay in an isolated temp
 *   directory and returns a diff summary without modifying `store`.
 * - With apply=true: clears normalization cursor for the active extractor
 *   version and appends new revisions only where extracted records changed.
 */
export async function reprocessCanonical(store, config, {
  apply = false,
  now = new Date(),
  fullHistory = true,
  baselineNotifications = false,
  resetReviewAssessor = null,
  resetReviewClock = undefined,
} = {}) {
  const reprocessAt = new Date(now);
  if (Number.isNaN(reprocessAt.getTime())) {
    throw new TypeError("Invalid reprocess timestamp");
  }
  if (baselineNotifications && !apply) {
    throw new TypeError("reprocessCanonical baselineNotifications requires apply=true");
  }
  if (apply) {
    const beforeCounts = {
      signals: (await store.all("normalized_signal", { latestOnly: false })).length,
      event_candidates: (await store.all("event_candidate", { latestOnly: false })).length,
      outcomes: (await store.all("reset_outcome", { latestOnly: false })).length,
    };
    await store.clearNormalizationCursors();
    const processing = await processRecords(store, config, {
      now: reprocessAt,
      fullHistory,
      ...(resetReviewAssessor ? { resetReviewAssessor } : {}),
      ...(resetReviewClock ? { resetReviewClock } : {}),
    });
    const afterCounts = {
      signals: (await store.all("normalized_signal", { latestOnly: false })).length,
      event_candidates: (await store.all("event_candidate", { latestOnly: false })).length,
      outcomes: (await store.all("reset_outcome", { latestOnly: false })).length,
    };
    let notificationBaseline = null;
    if (baselineNotifications) {
      const completedMs = Date.parse(processing.resetReview?.completed_at);
      const baselineAt = new Date(
        Math.max(
          reprocessAt.getTime(),
          Number.isFinite(completedMs) ? completedMs : reprocessAt.getTime(),
        ),
      );
      if (config.runtime?.publication?.enabled === true) {
        const ledger = createPublicationLedger(store);
        const pubProjector = createPublicationProjector({
          store,
          config,
          ledger,
        });
        const pubResult = await pubProjector.project({
          snapshot: null,
          emittedAt: baselineAt,
          allowInitialize: true,
          baselineOnly: true,
        });
        const inputStream = createForecastInputStream(store, {
          retainedInputs:
            config.runtime?.publication?.forecast_input_retention ?? 2016,
          clock: () => baselineAt,
        });
        const inputProjector = createForecastInputProjector({
          store,
          config,
          stream: inputStream,
        });
        const outcomeGate = await inputProjector.stream.currentOutcomeRevisionGate();
        notificationBaseline = {
          baselined: true,
          notifications_emitted: pubResult.events.length,
          publication_cursor: pubResult.cursor,
          baselined_outcomes: pubResult.baselined_outcomes ?? 0,
          outcome_revision_gate_token: outcomeGate.revision_token,
          baselined_at: baselineAt.toISOString(),
        };
      } else {
        notificationBaseline = {
          baselined: false,
          reason: "publication_disabled",
          notifications_emitted: 0,
        };
      }
    }
    return {
      mode: "apply",
      applied: true,
      full_history: fullHistory,
      reprocessed_at: reprocessAt.toISOString(),
      revisions_appended: {
        normalized_signal: afterCounts.signals - beforeCounts.signals,
        event_candidate: afterCounts.event_candidates - beforeCounts.event_candidates,
        reset_outcome: afterCounts.outcomes - beforeCounts.outcomes,
      },
      processing_summary: {
        normalized: processing.normalized?.normalized ?? 0,
        reset_review: processing.resetReview ?? { reviewed: 0, confirmed: 0, pending: 0 },
        outcomes_appended: processing.outcomes?.adjudicated ?? 0,
      },
      ...(notificationBaseline ? { notification_baseline: notificationBaseline } : {}),
    };
  }

  // Dry-run shadow replay in an isolated temp directory (real store is strictly read-only)
  const tempRoot = await fs.mkdtemp(path.join(os.tmpdir(), "reset-reprocess-"));
  let shadowStore = null;
  try {
    shadowStore = new SqliteStore(tempRoot);
    await fs.mkdir(shadowStore.canonicalDir, { recursive: true });
    if (typeof store.backupTo === "function") {
      await store.backupTo(shadowStore.dbPath);
    }
    await copyDirRecursiveIfExists(store.blobsDir, shadowStore.blobsDir);
    if (store.stateDir) {
      await copyDirRecursiveIfExists(store.stateDir, shadowStore.stateDir);
    }
    await shadowStore.init();
    await shadowStore.clearNormalizationCursors();

    const beforeCounts = {
      signals: (await shadowStore.all("normalized_signal", { latestOnly: false })).length,
      event_candidates: (await shadowStore.all("event_candidate", { latestOnly: false })).length,
      outcomes: (await shadowStore.all("reset_outcome", { latestOnly: false })).length,
    };
    const processing = await processRecords(shadowStore, config, {
      now: reprocessAt,
      fullHistory,
      ...(resetReviewAssessor ? { resetReviewAssessor } : {}),
      ...(resetReviewClock ? { resetReviewClock } : {}),
    });
    const afterCounts = {
      signals: (await shadowStore.all("normalized_signal", { latestOnly: false })).length,
      event_candidates: (await shadowStore.all("event_candidate", { latestOnly: false })).length,
      outcomes: (await shadowStore.all("reset_outcome", { latestOnly: false })).length,
    };
    return {
      mode: "dry_run",
      applied: false,
      full_history: fullHistory,
      reprocessed_at: reprocessAt.toISOString(),
      would_append_revisions: {
        normalized_signal: afterCounts.signals - beforeCounts.signals,
        event_candidate: afterCounts.event_candidates - beforeCounts.event_candidates,
        reset_outcome: afterCounts.outcomes - beforeCounts.outcomes,
      },
      processing_summary: {
        normalized: processing.normalized?.normalized ?? 0,
        reset_review: processing.resetReview ?? { reviewed: 0, confirmed: 0, pending: 0 },
        outcomes_appended: processing.outcomes?.adjudicated ?? 0,
      },
    };
  } finally {
    shadowStore?.close();
    await fs.rm(tempRoot, { recursive: true, force: true });
  }
}
