import { extractorContract } from "../core/extractor-contract.mjs";
import { hashLabel } from "../core/hash.mjs";
import {
  predictionRequiresPostOutcomeRefractory,
} from "../core/prediction-contract.mjs";
import { assertCanonicalRecord } from "../core/validate-record.mjs";
import { modelContractHash } from "./contract.mjs";
import { FEATURE_NAMES } from "./features.mjs";
import { assertModelCompatibility } from "./logistic-hazard.mjs";
import { assertPortableModel, isPortableModel } from "./portable-model.mjs";

export function assessPredictionIntegrity({
  prediction,
  model: suppliedModel = null,
  champion = null,
  config,
}) {
  const reasons = [];
  if (!prediction?.data) {
    return { valid: false, reasons: ["prediction_missing"] };
  }
  try {
    assertCanonicalRecord(prediction);
  } catch {
    reasons.push("prediction_schema_invalid");
  }
  if (
    predictionRequiresPostOutcomeRefractory(prediction) &&
    prediction.data.post_outcome_refractory === undefined
  ) {
    reasons.push("prediction_post_outcome_refractory_missing");
  }
  const modelArtifact = suppliedModel ?? champion;
  if (!modelArtifact) {
    return { valid: false, reasons: ["prediction_model_missing"] };
  }
  try {
    if (isPortableModel(modelArtifact)) {
      assertPortableModel(modelArtifact, {
        featureNames: FEATURE_NAMES,
        featureSchemaVersion: config.feature_schema_version,
        modelContractHash: modelContractHash(config),
        requireConverged: true,
      });
    } else {
      assertModelCompatibility(modelArtifact, {
        featureNames: FEATURE_NAMES,
        featureSchemaVersion: config.feature_schema_version,
        modelContractHash: modelContractHash(config),
        requireConverged: true,
      });
    }
  } catch {
    reasons.push("prediction_model_incompatible");
  }
  const predictionModel = prediction.data.model ?? {};
  if (
    prediction.data.event_process !== "first_reset" ||
    prediction.data.base_slot !== "PT1H" ||
    prediction.data.display_horizon !== "PT4H" ||
    hashLabel(prediction.data.scope ?? null) !== hashLabel(config.target ?? null)
  ) {
    reasons.push("prediction_contract_mismatch");
  }
  if (predictionModel.version !== modelArtifact.model_version) {
    reasons.push("prediction_model_version_mismatch");
  }
  if (predictionModel.artifact_hash !== modelArtifact.artifact_hash) {
    reasons.push("prediction_model_artifact_mismatch");
  }
  if (predictionModel.model_contract_hash !== modelArtifact.model_contract_hash) {
    reasons.push("prediction_model_contract_mismatch");
  }
  if (predictionModel.training_cutoff !== modelArtifact.training_cutoff) {
    reasons.push("prediction_training_cutoff_mismatch");
  }
  const slots = prediction.data.slots;
  if (!Array.isArray(slots) || slots.length !== 168) {
    reasons.push("prediction_slot_count_mismatch");
  }
  if (
    prediction.data.horizon?.start !== slots?.[0]?.start ||
    prediction.data.horizon?.end !== slots?.at(-1)?.end ||
    prediction.data.horizon?.boundary !== "[start,end)"
  ) {
    reasons.push("prediction_horizon_mismatch");
  }
  const summary = prediction.data.feature_summary;
  const extractor = extractorContract(config);
  if (
    !summary ||
    summary.feature_schema_version !== config.feature_schema_version ||
    summary.config_hash !== config.config_hash ||
    summary.extractor_semantic_policy_hash !== extractor.semantic_policy_hash ||
    summary.slot_count !== slots?.length ||
    summary.feature_count !== FEATURE_NAMES.length
  ) {
    reasons.push("prediction_feature_summary_mismatch");
  }
  return {
    valid: reasons.length === 0,
    reasons: [...new Set(reasons)],
    checked_slot_count: slots?.length ?? 0,
    checked_model_version: modelArtifact.model_version ?? null,
    checked_model_artifact_hash: modelArtifact.artifact_hash ?? null,
  };
}
