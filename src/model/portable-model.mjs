import { sha256, stableStringify } from "../core/hash.mjs";
import { clamp } from "../core/time.mjs";
import { FEATURE_TRANSFORM_VERSION } from "./logistic-hazard.mjs";
import { MODEL_ARTIFACT_VERSION, MODEL_VERSION_PREFIX } from "./model-version.mjs";

export const PORTABLE_MODEL_SCHEMA_VERSION = "portable-model/1";
export const MODEL_BUNDLE_SCHEMA_VERSION = "model-bundle/1";
export const OFFLINE_EVALUATION_SUMMARY_SCHEMA_VERSION = "offline-evaluation-summary/1";
export const RIDGE_ARCHITECTURE = "ridge_logistic_hazard/1";
export const SUPPORTED_ARCHITECTURES = Object.freeze([RIDGE_ARCHITECTURE]);
const CRITICAL_80 = 1.2815515655446004;

export function sigmoid(value) {
  if (value >= 0) {
    const exp = Math.exp(-value);
    return 1 / (1 + exp);
  }
  const exp = Math.exp(value);
  return exp / (1 + exp);
}

export function computePortableModelHash(model) {
  const payload = structuredClone(model);
  delete payload.artifact_hash;
  delete payload.promoted_at;
  delete payload.promotion_evaluation;
  return sha256(stableStringify(payload));
}

export function isPortableModel(model) {
  return model?.schema_version === PORTABLE_MODEL_SCHEMA_VERSION &&
    SUPPORTED_ARCHITECTURES.includes(model?.architecture);
}

export function standardizePortableRow(model, row) {
  const transform = model.feature_transform;
  const mean = transform.mean;
  const scale = transform.scale;
  const clip = transform.standardized_feature_clip;
  const activeMask = transform.active_mask;
  const out = new Array(mean.length);
  for (let index = 0; index < mean.length; index += 1) {
    if (activeMask && activeMask[index] === false) {
      out[index] = 0;
      continue;
    }
    const raw = Number(row[index] ?? 0);
    if (!Number.isFinite(raw)) {
      throw new TypeError(`Non-finite feature value at index ${index}`);
    }
    out[index] = clamp((raw - mean[index]) / scale[index], -clip, clip);
  }
  return out;
}

export function assertPortableModel(model, {
  featureNames = null,
  featureSchemaVersion = null,
  modelContractHash = null,
  evaluationContractHash = null,
  requireConverged = false,
} = {}) {
  if (!model || typeof model !== "object" || Array.isArray(model)) {
    throw new Error("Portable model artifact is required");
  }
  if (model.schema_version !== PORTABLE_MODEL_SCHEMA_VERSION) {
    throw new Error(
      `Unsupported portable model schema_version: ${model.schema_version}`,
    );
  }
  if (!SUPPORTED_ARCHITECTURES.includes(model.architecture)) {
    throw new Error(`Unsupported portable model architecture: ${model.architecture}`);
  }
  if (typeof model.family !== "string" || model.family.trim().length === 0) {
    throw new Error("Portable model family is required");
  }
  if (typeof model.artifact_version !== "string" || model.artifact_version.trim().length === 0) {
    throw new Error("Portable model artifact_version is required");
  }
  if (typeof model.model_version !== "string" || model.model_version.trim().length === 0) {
    throw new Error("Portable model model_version is required");
  }
  if (typeof model.compute_backend !== "string" || model.compute_backend.trim().length === 0) {
    throw new Error("Portable model compute_backend is required");
  }
  if (typeof model.training_data_hash !== "string" || model.training_data_hash.trim().length === 0) {
    throw new Error("Portable model training_data_hash is required");
  }
  if (!/^[a-f0-9]{64}$/.test(model.artifact_hash ?? "")) {
    throw new Error("Portable model artifact_hash must be a lowercase SHA-256 digest");
  }
  if (computePortableModelHash(model) !== model.artifact_hash) {
    throw new Error("Portable model artifact_hash does not match its immutable payload");
  }
  if (!Array.isArray(model.feature_names) || model.feature_names.length === 0) {
    throw new Error("Portable model feature_names must be a non-empty array");
  }
  if (
    featureNames &&
    JSON.stringify(model.feature_names) !== JSON.stringify(featureNames)
  ) {
    throw new Error("Portable model feature_names do not match runtime feature schema");
  }
  if (
    featureSchemaVersion &&
    model.feature_schema_version !== featureSchemaVersion
  ) {
    throw new Error("Portable model feature_schema_version mismatch");
  }
  if (
    modelContractHash &&
    model.model_contract_hash !== modelContractHash
  ) {
    throw new Error("Portable model model_contract_hash mismatch");
  }
  if (
    evaluationContractHash &&
    model.evaluation_contract_hash &&
    model.evaluation_contract_hash !== evaluationContractHash
  ) {
    throw new Error("Portable model evaluation_contract_hash mismatch");
  }
  if (requireConverged && model.converged !== true) {
    throw new Error(`Portable model did not converge (${model.stop_reason ?? "unknown"})`);
  }
  if (!["provisional", "validated"].includes(model.validation_status)) {
    throw new Error("Portable model validation_status must be provisional or validated");
  }
  if (
    typeof model.trained_at !== "string" ||
    !model.trained_at.endsWith("Z") ||
    !Number.isFinite(Date.parse(model.trained_at))
  ) {
    throw new Error("Portable model trained_at must be RFC 3339 UTC");
  }
  if (
    typeof model.training_cutoff !== "string" ||
    !model.training_cutoff.endsWith("Z") ||
    !Number.isFinite(Date.parse(model.training_cutoff))
  ) {
    throw new Error("Portable model training_cutoff must be RFC 3339 UTC");
  }
  if (!Number.isInteger(model.event_count) || model.event_count < 1) {
    throw new Error("Portable model event_count must be a positive integer");
  }
  if (!Number.isInteger(model.example_count) || model.example_count < 1) {
    throw new Error("Portable model example_count must be a positive integer");
  }
  if (
    !model.uncertainty ||
    typeof model.uncertainty !== "object" ||
    !["available", "unavailable"].includes(model.uncertainty.status)
  ) {
    throw new Error("Portable model uncertainty status is invalid");
  }
  if (
    model.calibrator_version !== "identity-hourly-hazard/1" ||
    (model.calibrator && model.calibrator.method !== "identity")
  ) {
    throw new Error("Portable model calibrator is unsupported");
  }

  const featureCount = model.feature_names.length;
  const ft = model.feature_transform;
  if (
    !ft ||
    ft.version !== FEATURE_TRANSFORM_VERSION ||
    !Number.isFinite(ft.standardized_feature_clip) ||
    ft.standardized_feature_clip <= 0 ||
    !Array.isArray(ft.mean) ||
    ft.mean.length !== featureCount ||
    !ft.mean.every(Number.isFinite) ||
    !Array.isArray(ft.scale) ||
    ft.scale.length !== featureCount ||
    !ft.scale.every((value) => Number.isFinite(value) && value > 0) ||
    !Array.isArray(ft.active_mask) ||
    ft.active_mask.length !== featureCount ||
    !ft.active_mask.every((value) => typeof value === "boolean")
  ) {
    throw new Error("Portable model feature_transform is invalid");
  }

  const params = model.parameters;
  if (!params || typeof params !== "object" || Array.isArray(params)) {
    throw new Error("Portable model parameters object is missing");
  }

  if (
    !Number.isFinite(params.intercept) ||
    !Array.isArray(params.weights) ||
    params.weights.length !== featureCount ||
    !params.weights.every(Number.isFinite)
  ) {
    throw new Error("Ridge portable model intercept or weights are invalid");
  }
  const dim = featureCount + 1;
  if (params.covariance !== undefined && params.covariance !== null) {
    if (
      !Array.isArray(params.covariance) ||
      params.covariance.length !== dim ||
      !params.covariance.every(
        (row) => Array.isArray(row) && row.length === dim && row.every(Number.isFinite),
      )
    ) {
      throw new Error("Ridge portable model covariance matrix is invalid");
    }
  }
  if (
    params.covariance_diagonal !== undefined &&
    params.covariance_diagonal !== null
  ) {
    if (
      !Array.isArray(params.covariance_diagonal) ||
      params.covariance_diagonal.length !== dim ||
      !params.covariance_diagonal.every((v) => Number.isFinite(v) && v >= 0)
    ) {
      throw new Error("Ridge portable model covariance_diagonal is invalid");
    }
  }

  // Numerical sanity smoke forward pass on a zero vector
  const smoke = predictPortableHazard(model, Array(featureCount).fill(0));
  if (
    !Number.isFinite(smoke.probability) ||
    smoke.probability < 0 ||
    smoke.probability > 1
  ) {
    throw new Error("Portable model smoke inference produced non-finite or out-of-range hazard");
  }
  return true;
}

export function predictPortableHazard(model, row) {
  if (!isPortableModel(model)) {
    throw new TypeError("Expected a portable-model/1 artifact");
  }
  const z = standardizePortableRow(model, row);
  const params = model.parameters;

  let linear = params.intercept;
  for (let index = 0; index < z.length; index += 1) {
    linear += params.weights[index] * z[index];
  }
  const probability = sigmoid(linear);
  if (!Number.isFinite(probability)) {
    throw new Error("Portable ridge inference produced non-finite probability");
  }
  const x = [1, ...z];
  let variance = null;
  if (Array.isArray(params.covariance)) {
    variance = 0;
    for (let l = 0; l < x.length; l += 1) {
      const covRow = params.covariance[l];
      for (let r = 0; r < x.length; r += 1) {
        variance += x[l] * covRow[r] * x[r];
      }
    }
  } else if (Array.isArray(params.covariance_diagonal)) {
    variance = 0;
    for (let i = 0; i < x.length; i += 1) {
      variance += x[i] * x[i] * params.covariance_diagonal[i];
    }
  }
  if (variance === null || model.uncertainty?.status === "unavailable") {
    return {
      probability,
      logit: linear,
      interval80: null,
      uncertainty: {
        status: "unavailable",
        reason: model.uncertainty?.reason ?? "model_covariance_unavailable",
      },
    };
  }
  const standardError = Math.sqrt(Math.max(0, variance));
  return {
    probability,
    logit: linear,
    interval80: [
      sigmoid(linear - CRITICAL_80 * standardError),
      sigmoid(linear + CRITICAL_80 * standardError),
    ],
    uncertainty: { status: "available" },
  };
}

/**
 * Wraps a fitted v1 ridge model artifact (from trainLogisticHazard / v1 champion.json)
 * into a hash-verified portable-model/1 (ridge_logistic_hazard/1) artifact.
 */
export function buildPortableRidgeModel(legacyOrFitted, {
  validationStatus = "provisional",
  computeBackend = "node-cpu",
  modelVersion = null,
  modelContractHash = null,
  evaluationContractHash = null,
  featureSchemaVersion = null,
  configHash = null,
  trainingCutoff = null,
  trainedAt = null,
  calibrator = null,
  lineage = {},
} = {}) {
  const featureNames = [...legacyOrFitted.feature_names];
  const activeMask = featureNames.map((_, index) => {
    const supportFeature = legacyOrFitted.feature_support?.features?.[index];
    if (supportFeature) return supportFeature.status === "active";
    return true;
  });
  const clip = Number(
    legacyOrFitted.feature_transform?.standardized_feature_clip ?? 3,
  );
  const covariance = legacyOrFitted.covariance ?? null;
  const covarianceDiagonal = Array.isArray(covariance)
    ? covariance.map((row, idx) => Math.max(0, Number(row[idx] ?? 0)))
    : null;
  const resolvedCalibrator = calibrator ?? legacyOrFitted.calibrator ?? {
    version: "identity-hourly-hazard/1",
    method: "identity",
    fit_source: "none",
  };
  const resolvedCutoff = trainingCutoff ??
    legacyOrFitted.training_cutoff ??
    new Date().toISOString();
  const base = {
    schema_version: PORTABLE_MODEL_SCHEMA_VERSION,
    architecture: RIDGE_ARCHITECTURE,
    family: "ridge_logistic_discrete_time_hazard",
    artifact_version: legacyOrFitted.artifact_version ?? MODEL_ARTIFACT_VERSION,
    model_version: modelVersion ?? legacyOrFitted.model_version ??
      `${MODEL_VERSION_PREFIX}-${sha256(legacyOrFitted.weights).slice(0, 12)}`,
    compute_backend: computeBackend,
    validation_status: validationStatus,
    trained_at: trainedAt ?? legacyOrFitted.trained_at ?? new Date().toISOString(),
    training_cutoff: resolvedCutoff,
    feature_schema_version: featureSchemaVersion ??
      legacyOrFitted.feature_schema_version ?? "reset-features/0.3.3",
    feature_names: featureNames,
    model_contract_hash: modelContractHash ?? legacyOrFitted.model_contract_hash ??
      `sha256:${"0".repeat(64)}`,
    evaluation_contract_hash: evaluationContractHash ??
      legacyOrFitted.evaluation_contract_hash ?? null,
    config_hash: configHash ?? legacyOrFitted.config_hash ?? null,
    training_data_hash: legacyOrFitted.training_data_hash ??
      sha256(stableStringify(legacyOrFitted.weights)),
    converged: legacyOrFitted.converged !== false,
    stop_reason: legacyOrFitted.stop_reason ?? "gradient_tolerance",
    iterations: legacyOrFitted.iterations ?? 0,
    objective: legacyOrFitted.objective ?? null,
    gradient_norm: legacyOrFitted.gradient_norm ?? null,
    event_count: Number(legacyOrFitted.event_count ?? 1),
    example_count: Number(legacyOrFitted.example_count ?? 1),
    lambda: legacyOrFitted.lambda ?? null,
    feature_transform: {
      version: FEATURE_TRANSFORM_VERSION,
      standardized_feature_clip: clip,
      mean: [...legacyOrFitted.means],
      scale: [...legacyOrFitted.scales],
      active_mask: activeMask,
    },
    parameters: {
      intercept: Number(legacyOrFitted.weights[0]),
      weights: legacyOrFitted.weights.slice(1).map(Number),
      covariance,
      covariance_diagonal: covarianceDiagonal,
    },
    feature_support: legacyOrFitted.feature_support ?? null,
    coefficient_prior_policy: legacyOrFitted.coefficient_prior_policy ?? null,
    raw_coefficient_priors: legacyOrFitted.raw_coefficient_priors ?? null,
    coefficient_priors: legacyOrFitted.coefficient_priors ?? null,
    calibrator_version: resolvedCalibrator.version ?? "identity-hourly-hazard/1",
    calibrator: resolvedCalibrator,
    uncertainty: legacyOrFitted.uncertainty ?? (covariance
      ? { status: "available", method: "inverse_observed_analytical_hessian" }
      : { status: "unavailable", reason: "model_covariance_unavailable" }),
    ...(lineage.training_outcome_snapshot_refs
      ? {
          training_outcome_snapshot_refs: lineage.training_outcome_snapshot_refs,
          training_outcome_snapshot_hash: lineage.training_outcome_snapshot_hash ?? null,
        }
      : legacyOrFitted.training_outcome_snapshot_refs
        ? {
            training_outcome_snapshot_refs: legacyOrFitted.training_outcome_snapshot_refs,
            training_outcome_snapshot_hash: legacyOrFitted.training_outcome_snapshot_hash ?? null,
          }
        : {}),
    ...(lineage.training_coverage_assertion_refs
      ? {
          training_coverage_assertion_refs: lineage.training_coverage_assertion_refs,
          training_coverage_assertion_snapshot_hash:
            lineage.training_coverage_assertion_snapshot_hash ?? null,
        }
      : legacyOrFitted.training_coverage_assertion_refs
        ? {
            training_coverage_assertion_refs: legacyOrFitted.training_coverage_assertion_refs,
            training_coverage_assertion_snapshot_hash:
              legacyOrFitted.training_coverage_assertion_snapshot_hash ?? null,
          }
        : {}),
  };
  base.artifact_hash = computePortableModelHash(base);
  return base;
}

export function predictAnyModelHazard(model, row) {
  return predictPortableHazard(model, row);
}
