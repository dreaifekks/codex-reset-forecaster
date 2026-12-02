import { hashLabel } from "./hash.mjs";
import {
  OUTCOME_ADJUDICATOR_VERSION,
  OUTCOME_LABEL_POLICY_VERSION,
} from "./outcome-contract.mjs";

export const SERVING_SNAPSHOT_SCHEMA_VERSION = "serving-snapshot/4";
export const SUPPORTED_SERVING_SNAPSHOT_SCHEMA_VERSIONS = new Set([
  "serving-snapshot/2",
  "serving-snapshot/3",
  SERVING_SNAPSHOT_SCHEMA_VERSION,
]);

export function servingSnapshotConfig(config) {
  const servingRuntime = {
    required_source_providers: config.runtime?.required_source_providers ?? null,
    forecast_fresh_age_hours:
      config.runtime?.forecast_fresh_age_hours ?? null,
    forecast_stale_age_hours:
      config.runtime?.forecast_stale_age_hours ?? null,
    provisional_bootstrap: config.runtime?.provisional_bootstrap ?? null,
    scheduler_interval_minutes:
      config.runtime?.scheduler_interval_minutes ?? null,
  };
  const snapshotConfig = {
    config_hash: config.config_hash ?? hashLabel(config),
    config_version: config.config_version ?? null,
    feature_schema_version: config.feature_schema_version ?? null,
    outcome_label_policy_version: OUTCOME_LABEL_POLICY_VERSION,
    outcome_adjudicator_version: OUTCOME_ADJUDICATOR_VERSION,
    runtime: servingRuntime,
  };
  return {
    ...snapshotConfig,
    serving_config_hash: hashLabel(snapshotConfig),
  };
}

export function predictionReference(prediction) {
  return prediction
    ? {
        record_id: prediction.record_id,
        revision: prediction.revision,
      }
    : null;
}

export function samePredictionReference(left, right) {
  return left?.record_id === right?.record_id &&
    left?.revision === right?.revision;
}

export function isServingSnapshotUsable(snapshot, { config }) {
  const expectedConfig = servingSnapshotConfig(config);
  if (
    !snapshot ||
    !SUPPORTED_SERVING_SNAPSHOT_SCHEMA_VERSIONS.has(snapshot.schema_version) ||
    snapshot.config_hash !== expectedConfig.config_hash ||
    snapshot.serving_config_hash !== expectedConfig.serving_config_hash ||
    !Number.isFinite(Date.parse(snapshot.materialized_at))
  ) {
    return false;
  }
  if (
    !samePredictionReference(
      snapshot.prediction_ref,
      predictionReference(snapshot.prediction),
    ) ||
    snapshot.prediction_hash !== (
      snapshot.prediction ? hashLabel(snapshot.prediction) : null
    )
  ) {
    return false;
  }
  return true;
}

export function completedRuntimeState(runtimeState) {
  if (!runtimeState || typeof runtimeState !== "object") return {};
  return {
    last_success_at: runtimeState.last_success_at ?? null,
    last_failure_at: runtimeState.last_failure_at ?? null,
    last_run_duration_ms: runtimeState.last_run_duration_ms ?? null,
    last_status: runtimeState.last_status ?? null,
    last_waiting: runtimeState.last_waiting ?? null,
    last_promotion_guard: runtimeState.last_promotion_guard ?? null,
    last_prediction_id: runtimeState.last_prediction_id ?? null,
    last_model_version: runtimeState.last_model_version ?? null,
    last_model_artifact_hash: runtimeState.last_model_artifact_hash ?? null,
    last_collection: runtimeState.last_collection ?? null,
    last_timing: runtimeState.last_timing ?? null,
    last_error: runtimeState.last_error ?? null,
  };
}

export function runtimeWatermark(runtimeState) {
  const completed = completedRuntimeState(runtimeState);
  return {
    last_success_at: completed.last_success_at ?? null,
    last_failure_at: completed.last_failure_at ?? null,
    last_status: completed.last_status ?? null,
    last_prediction_id: completed.last_prediction_id ?? null,
    state_hash: hashLabel(completed),
  };
}
