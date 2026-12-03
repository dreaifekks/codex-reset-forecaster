import { hashLabel } from "../core/hash.mjs";
import {
  DEFAULT_LIVE_FORECAST_PROMOTION_GUARD_POLICY,
  LIVE_FORECAST_PROMOTION_GUARD_VERSION,
  assertLiveForecastPromotionGuardPolicy,
} from "../core/model-policies.mjs";
import {
  isPortableModel,
  predictPortableHazard,
} from "./portable-model.mjs";

export {
  DEFAULT_LIVE_FORECAST_PROMOTION_GUARD_POLICY,
  LIVE_FORECAST_PROMOTION_GUARD_VERSION,
  assertLiveForecastPromotionGuardPolicy,
};

function modelRef(model) {
  if (!model) return null;
  return {
    model_version: model.model_version ?? null,
    artifact_hash: model.artifact_hash ?? null,
    model_contract_hash: model.model_contract_hash ?? null,
    training_cutoff: model.training_cutoff ?? null,
  };
}

function snapshotRef(snapshot, index) {
  if (snapshot?.record_id && Number.isInteger(snapshot?.revision)) {
    return {
      record_id: snapshot.record_id,
      revision: snapshot.revision,
    };
  }
  return {
    slot_index: snapshot?.slot_index ?? index,
    target_start: snapshot?.data?.target?.start ?? snapshot?.target?.start ?? null,
  };
}

function featureRow(snapshot, featureNames) {
  if (Array.isArray(snapshot?.row) && snapshot.row.length === featureNames.length) {
    if (!snapshot.row.every(Number.isFinite)) {
      throw new TypeError("Forecast slot row must contain finite numbers");
    }
    return snapshot.row;
  }
  const featureMap = snapshot?.data?.features ?? snapshot?.features;
  return featureNames.map((name) => {
    const value = Number(featureMap?.[name] ?? 0);
    if (!Number.isFinite(value)) {
      throw new TypeError(`Forecast snapshot feature ${name} must be finite`);
    }
    return value;
  });
}

function assertPortableCandidate(model, label) {
  if (
    !isPortableModel(model) ||
    !Array.isArray(model.feature_names) ||
    model.feature_names.length === 0
  ) {
    throw new TypeError(`${label} model must be a portable ridge_logistic_hazard/1 model`);
  }
  const ft = model.feature_transform;
  const featureCount = model.feature_names.length;
  if (
    !Number.isFinite(ft?.standardized_feature_clip) ||
    ft.standardized_feature_clip <= 0 ||
    !Array.isArray(ft?.mean) ||
    !Array.isArray(ft?.scale) ||
    ft.mean.length !== featureCount ||
    ft.scale.length !== featureCount ||
    ft.mean.some((v) => !Number.isFinite(v)) ||
    ft.scale.some((v) => !Number.isFinite(v) || v <= 0)
  ) {
    throw new TypeError(`${label} portable model has an invalid feature transform`);
  }
}

/**
 * Pure numerical safety check for live forecast promotion:
 * - all hourly hazards finite and within [0, 1]
 * - derived cumulative probabilities finite, within [0, 1], and monotonically non-decreasing
 * - non-degenerate output (not identically 0 or identically 1 across the horizon)
 */
export function assessLiveForecastPromotionGuard({
  candidate,
  previous = null,
  snapshots,
  policy = DEFAULT_LIVE_FORECAST_PROMOTION_GUARD_POLICY,
} = {}) {
  if (!Array.isArray(snapshots) || snapshots.length === 0) {
    throw new TypeError("Live forecast promotion guard requires feature snapshots");
  }
  assertLiveForecastPromotionGuardPolicy(policy);
  assertPortableCandidate(candidate, "Candidate");
  if (previous) {
    assertPortableCandidate(previous, "Previous");
    if (
      candidate.feature_names.length !== previous.feature_names.length ||
      candidate.feature_names.some((name, idx) => name !== previous.feature_names[idx])
    ) {
      throw new TypeError(
        "Candidate and previous models must use the same ordered features",
      );
    }
  }

  const snapshotRefs = snapshots.map((snap, idx) => snapshotRef(snap, idx));
  const candidateHazards = snapshots.map((snapshot) =>
    predictPortableHazard(candidate, featureRow(snapshot, candidate.feature_names)).probability
  );

  const blockers = [];
  const hasInvalidHazard = candidateHazards.some(
    (h) => !Number.isFinite(h) || h < 0 || h > 1,
  );
  if (hasInvalidHazard) {
    blockers.push("non_finite_hazard_output");
  }

  let survival = 1;
  let prevCumulative = 0;
  let invalidCumulative = false;
  let minHazard = Infinity;
  let maxHazard = -Infinity;
  const cumulative = [];
  for (const h of candidateHazards) {
    if (Number.isFinite(h)) {
      if (h < minHazard) minHazard = h;
      if (h > maxHazard) maxHazard = h;
    }
    survival *= 1 - h;
    const c = 1 - survival;
    if (!Number.isFinite(c) || c < -1e-12 || c > 1 + 1e-12 || c + 1e-12 < prevCumulative) {
      invalidCumulative = true;
    }
    prevCumulative = c;
    cumulative.push(c);
  }
  if (invalidCumulative && !blockers.includes("non_finite_hazard_output")) {
    blockers.push("invalid_cumulative_probability");
  }

  if (
    !hasInvalidHazard &&
    policy.enabled &&
    (maxHazard <= 0 || minHazard >= 1)
  ) {
    blockers.push("degenerate_constant_hazard");
  }

  const rolling4h = cumulative[Math.min(3, cumulative.length - 1)] ?? null;
  return {
    schema_version: LIVE_FORECAST_PROMOTION_GUARD_VERSION,
    mode: policy.enabled ? "numerical_safety" : "disabled",
    passed: blockers.length === 0,
    blockers,
    candidate: modelRef(candidate),
    previous: modelRef(previous),
    snapshot_set: {
      snapshot_count: snapshots.length,
      snapshot_refs_hash: hashLabel(snapshotRefs),
      first_snapshot_ref: snapshotRefs[0],
      last_snapshot_ref: snapshotRefs.at(-1),
      target: {
        start: (snapshots[0]?.data?.target ?? snapshots[0]?.target)?.start ?? null,
        end: (snapshots.at(-1)?.data?.target ?? snapshots.at(-1)?.target)?.end ?? null,
      },
    },
    numerical_summary: {
      slot_count: candidateHazards.length,
      min_hazard: Number.isFinite(minHazard) ? minHazard : null,
      max_hazard: Number.isFinite(maxHazard) ? maxHazard : null,
      rolling_4h_probability: Number.isFinite(rolling4h) ? rolling4h : null,
      horizon_cumulative_probability: Number.isFinite(cumulative.at(-1))
        ? cumulative.at(-1)
        : null,
    },
  };
}
