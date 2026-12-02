import fs from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { ceilHour } from "../core/time.mjs";
import {
  CALIBRATION_PROFILES_SCHEMA_VERSION,
  UI_NOTIFICATION_HORIZON_HOURS,
} from "../core/calibration-contract.mjs";
import { JsonlStore } from "../store/jsonl-store.mjs";
import { FEATURE_NAMES, buildInMemoryForecastFeatures } from "./features.mjs";
import { modelContractHash } from "./contract.mjs";
import {
  assertPortableModel,
  MODEL_BUNDLE_SCHEMA_VERSION,
  OFFLINE_EVALUATION_SUMMARY_SCHEMA_VERSION,
} from "./portable-model.mjs";
import { assessLiveForecastPromotionGuard } from "./live-forecast-guard.mjs";
import { processRecords } from "../pipeline/run.mjs";

async function readJson(filePath) {
  const text = await fs.readFile(filePath, "utf8");
  return JSON.parse(text);
}

/**
 * Validates a model-bundle/1 directory against the active runtime contract
 * (feature names, feature schema version, model contract hash, portable model
 * hash & finite numerical smoke inference, evaluation summary, and 28-horizon
 * calibration profiles).
 */
export async function validateModelBundle(bundleDir, config) {
  if (!bundleDir || typeof bundleDir !== "string") {
    throw new TypeError("validateModelBundle requires bundleDir");
  }
  const manifest = await readJson(path.join(bundleDir, "manifest.json"));
  if (manifest?.schema_version !== MODEL_BUNDLE_SCHEMA_VERSION) {
    throw new Error(
      `Unsupported model bundle schema_version: ${manifest?.schema_version}`,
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
    requireConverged: true,
  });

  if (
    manifest.artifact_hash !== model.artifact_hash ||
    manifest.model_version !== model.model_version ||
    manifest.architecture !== model.architecture ||
    manifest.validation_status !== model.validation_status ||
    manifest.feature_schema_version !== model.feature_schema_version ||
    manifest.model_contract_hash !== model.model_contract_hash
  ) {
    throw new Error("Model bundle manifest fields do not match model.json");
  }

  if (
    evaluationSummary?.schema_version !==
      OFFLINE_EVALUATION_SUMMARY_SCHEMA_VERSION ||
    evaluationSummary.model?.artifact_hash !== model.artifact_hash ||
    evaluationSummary.validation_status !== model.validation_status
  ) {
    throw new Error(
      "Model bundle evaluation-summary.json is invalid or does not match model.json",
    );
  }

  if (
    calibrationProfiles?.schema_version !== CALIBRATION_PROFILES_SCHEMA_VERSION ||
    calibrationProfiles.artifact_hash !== model.artifact_hash ||
    !calibrationProfiles.horizons ||
    typeof calibrationProfiles.horizons !== "object" ||
    Array.isArray(calibrationProfiles.horizons)
  ) {
    throw new Error(
      "Model bundle calibration-profiles.json is invalid or does not match model.json",
    );
  }
  const missingHorizons = UI_NOTIFICATION_HORIZON_HOURS.filter(
    (h) => !Object.hasOwn(calibrationProfiles.horizons, String(h)),
  );
  if (missingHorizons.length > 0) {
    throw new Error(
      `Model bundle calibration-profiles.json is missing required UI horizons: ${missingHorizons.join(", ")}`,
    );
  }

  return {
    manifest,
    model,
    evaluationSummary,
    calibrationProfiles,
  };
}

/**
 * Validates and atomically deploys a model-bundle/1 into:
 *   - models/artifacts/<hash>.json (immutable archive)
 *   - models/active-model.json (hot-reloaded by forecaster-collector)
 *   - published/calibration-profiles.json (hot-reloaded by forecaster-web)
 *   - published/evaluation-summary.json (read by forecaster-collector & web)
 */
export async function publishModelBundle(store, config, {
  bundleDir,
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
    forceProvisional === true ||
    config.runtime?.provisional_bootstrap?.enabled === true;
  if (model.validation_status !== "validated" && !allowProvisional) {
    return {
      published: false,
      reason: "provisional_model_requires_force_provisional_or_bootstrap",
      model_version: model.model_version,
      artifact_hash: model.artifact_hash,
      validation_status: model.validation_status,
      gate: evaluationSummary.gate,
    };
  }

  let guardDecision = null;
  if (
    !skipLiveGuard &&
    config.model.live_forecast_promotion_guard?.enabled === true
  ) {
    const previousActive = await store.readActiveModel({ invalidAsNull: true });
    const horizonStart = ceilHour(publishedAt);
    const featureData = await buildInMemoryForecastFeatures(store, config, {
      knowledgeCutoff: publishedAt,
      horizonStart,
      horizonHours: 168,
    });
    let compatiblePrevious = null;
    if (previousActive) {
      try {
        assertPortableModel(previousActive, {
          featureNames: FEATURE_NAMES,
          featureSchemaVersion: config.feature_schema_version,
        });
        compatiblePrevious = previousActive;
      } catch {
        compatiblePrevious = null;
      }
    }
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
      forced_provisional: model.validation_status !== "validated" && forceProvisional,
    },
  };

  await store.writeModelArtifact(model.artifact_hash, deployedModel);
  await store.writeActiveModel(deployedModel);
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
    await shadowStore.init();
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
