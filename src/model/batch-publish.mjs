import fs from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { ceilHour } from "../core/time.mjs";
import {
  CALIBRATION_PROFILES_SCHEMA_VERSION,
  NOTIFICATION_THRESHOLD_CALIBRATION_VERSION,
  UI_NOTIFICATION_HORIZON_HOURS,
} from "../core/calibration-contract.mjs";
import { JsonlStore } from "../store/jsonl-store.mjs";
import { FEATURE_NAMES, buildInMemoryForecastFeatures } from "./features.mjs";
import { evaluationContractHash, modelContractHash } from "./contract.mjs";
import { assessEvaluationSampleGate } from "./evaluation.mjs";
import {
  assertPortableModel,
  MODEL_BUNDLE_SCHEMA_VERSION,
  OFFLINE_EVALUATION_SUMMARY_SCHEMA_VERSION,
} from "./portable-model.mjs";
import { assessLiveForecastPromotionGuard } from "./live-forecast-guard.mjs";
import { processRecords } from "../pipeline/run.mjs";

const SAME_FOLD_REGRESSION_TOLERANCE = 1e-12;

function isUtcTimestamp(value) {
  return typeof value === "string" &&
    value.endsWith("Z") &&
    Number.isFinite(Date.parse(value));
}

function isPlainObject(value) {
  return Boolean(value && typeof value === "object" && !Array.isArray(value));
}

function foldScopeSignature(folds) {
  if (!Array.isArray(folds) || folds.length === 0) return null;
  return folds
    .map((fold) => `${fold?.origin ?? ""}|${fold?.end ?? ""}|${fold?.evaluated_windows ?? ""}`)
    .join(",");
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
    const prevFoldScope = foldScopeSignature(previousEval?.folds);
    const nextFoldScope = foldScopeSignature(evaluationSummary.folds);
    if (prevFoldScope && nextFoldScope && prevFoldScope === nextFoldScope) {
      const prevBrier = previousEval.metrics?.brier_score;
      const nextBrier = evaluationSummary.metrics?.brier_score;
      if (
        Number.isFinite(prevBrier) &&
        Number.isFinite(nextBrier) &&
        nextBrier > prevBrier + SAME_FOLD_REGRESSION_TOLERANCE
      ) {
        return {
          published: false,
          reason: "challenger_regressed_brier",
          model_version: model.model_version,
          artifact_hash: model.artifact_hash,
          previous_brier_score: prevBrier,
          candidate_brier_score: nextBrier,
        };
      }
      const prevEce = previousEval.metrics?.expected_calibration_error;
      const nextEce = evaluationSummary.metrics?.expected_calibration_error;
      if (
        Number.isFinite(prevEce) &&
        Number.isFinite(nextEce) &&
        nextEce > prevEce + SAME_FOLD_REGRESSION_TOLERANCE
      ) {
        return {
          published: false,
          reason: "challenger_regressed_calibration",
          model_version: model.model_version,
          artifact_hash: model.artifact_hash,
          previous_expected_calibration_error: prevEce,
          candidate_expected_calibration_error: nextEce,
        };
      }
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

async function copyIfExists(src, dst) {
  try {
    await fs.mkdir(path.dirname(dst), { recursive: true });
    await fs.copyFile(src, dst);
    await fs.chmod(dst, 0o644);
    return true;
  } catch (error) {
    if (error.code === "ENOENT") return false;
    throw error;
  }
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
} = {}) {
  const reprocessAt = new Date(now);
  if (Number.isNaN(reprocessAt.getTime())) {
    throw new TypeError("Invalid reprocess timestamp");
  }
  if (apply) {
    const beforeCounts = {
      signals: (await store.all("normalized_signal", { latestOnly: false })).length,
      impact_episodes: (await store.all("impact_episode", { latestOnly: false })).length,
      event_candidates: (await store.all("event_candidate", { latestOnly: false })).length,
      outcomes: (await store.all("reset_outcome", { latestOnly: false })).length,
    };
    await store.writeState("normalization", { versions: {} });
    const processing = await processRecords(store, config, { now: reprocessAt });
    const afterCounts = {
      signals: (await store.all("normalized_signal", { latestOnly: false })).length,
      impact_episodes: (await store.all("impact_episode", { latestOnly: false })).length,
      event_candidates: (await store.all("event_candidate", { latestOnly: false })).length,
      outcomes: (await store.all("reset_outcome", { latestOnly: false })).length,
    };
    return {
      mode: "apply",
      applied: true,
      reprocessed_at: reprocessAt.toISOString(),
      revisions_appended: {
        normalized_signal: afterCounts.signals - beforeCounts.signals,
        impact_episode: afterCounts.impact_episodes - beforeCounts.impact_episodes,
        event_candidate: afterCounts.event_candidates - beforeCounts.event_candidates,
        reset_outcome: afterCounts.outcomes - beforeCounts.outcomes,
      },
      processing_summary: {
        normalized: processing.normalized?.normalized ?? 0,
        outcomes_appended: processing.outcomes?.created ?? processing.outcomes?.appended ?? 0,
      },
    };
  }

  // Dry-run shadow replay in an isolated temp directory (real store is strictly read-only)
  const tempRoot = await fs.mkdtemp(path.join(os.tmpdir(), "reset-reprocess-"));
  try {
    const shadowStore = new JsonlStore(tempRoot);
    const canonicalTypes = [
      "raw_observation",
      "normalized_signal",
      "impact_episode",
      "event_candidate",
      "reset_outcome",
    ];
    for (const type of canonicalTypes) {
      await copyIfExists(store.recordPath(type), shadowStore.recordPath(type));
    }
    await copyIfExists(
      store.auditPath("coverage_assertion"),
      shadowStore.auditPath("coverage_assertion"),
    );
    await copyDirRecursiveIfExists(store.blobsDir, shadowStore.blobsDir);
    await shadowStore.init();

    const beforeCounts = {
      signals: (await shadowStore.all("normalized_signal", { latestOnly: false })).length,
      impact_episodes: (await shadowStore.all("impact_episode", { latestOnly: false })).length,
      event_candidates: (await shadowStore.all("event_candidate", { latestOnly: false })).length,
      outcomes: (await shadowStore.all("reset_outcome", { latestOnly: false })).length,
    };
    const processing = await processRecords(shadowStore, config, { now: reprocessAt });
    const afterCounts = {
      signals: (await shadowStore.all("normalized_signal", { latestOnly: false })).length,
      impact_episodes: (await shadowStore.all("impact_episode", { latestOnly: false })).length,
      event_candidates: (await shadowStore.all("event_candidate", { latestOnly: false })).length,
      outcomes: (await shadowStore.all("reset_outcome", { latestOnly: false })).length,
    };
    return {
      mode: "dry_run",
      applied: false,
      reprocessed_at: reprocessAt.toISOString(),
      would_append_revisions: {
        normalized_signal: afterCounts.signals - beforeCounts.signals,
        impact_episode: afterCounts.impact_episodes - beforeCounts.impact_episodes,
        event_candidate: afterCounts.event_candidates - beforeCounts.event_candidates,
        reset_outcome: afterCounts.outcomes - beforeCounts.outcomes,
      },
      processing_summary: {
        normalized: processing.normalized?.normalized ?? 0,
      },
    };
  } finally {
    await fs.rm(tempRoot, { recursive: true, force: true });
  }
}
