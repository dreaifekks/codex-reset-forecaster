export const AUTHORITY_TIMING_POLICY_VERSION =
  "authority-timing-first-event-mixture/2";
export const AUTHORITY_TIMING_RELIABILITY_BASIS =
  "versioned_prior_non_exhaustive_statement_history";
export const AUTHORITY_TIMING_WITHIN_WINDOW_MASS_BASIS =
  "tempered_baseline_first_event_mass";
export const DEFAULT_AUTHORITY_TIMING_WITHIN_WINDOW_BASELINE_POWER = 0.5;

export const POST_OUTCOME_REFRACTORY_POLICY_VERSION =
  "post-outcome-refractory-piecewise-hazard-multiplier/1";
export const POST_OUTCOME_REFRACTORY_SELECTION_BASIS =
  "latest_eligible_confirmed_outcome_available_at_cutoff";
export const POST_OUTCOME_REFRACTORY_TIME_BASIS =
  "occurred_time_range_end";
export const POST_OUTCOME_REFRACTORY_PRIOR_BASIS =
  "versioned_non_learned_minimum_inter_event_prior";

export const POST_OUTCOME_EVIDENCE_POLICY_VERSION =
  "post-outcome-evidence-carryover/1";

export const DEFAULT_POST_OUTCOME_EVIDENCE_POLICY = Object.freeze({
  version: POST_OUTCOME_EVIDENCE_POLICY_VERSION,
  consume_outcome_lineage: true,
  pre_outcome_multiplier: 0.5,
});

export const LIVE_FORECAST_PROMOTION_GUARD_VERSION =
  "live-forecast-promotion-guard/2";

export const DEFAULT_LIVE_FORECAST_PROMOTION_GUARD_POLICY = Object.freeze({
  version: LIVE_FORECAST_PROMOTION_GUARD_VERSION,
  enabled: true,
  comparison_hours: 4,
  probability_ratio: 10,
  probability_ratio_denominator_floor: 1e-6,
  minimum_candidate_probability: 0.5,
  minimum_absolute_probability_increase: 0.25,
  minimum_combined_positive_clip_logit_contribution: 3,
  maximum_cumulative_probability_by_horizon: Object.freeze({
    4: 0.8,
    24: 0.98,
    72: 0.995,
  }),
  block_on_out_of_distribution_probability_anomaly: true,
});

export const FEATURE_SUPPORT_POLICY_VERSION = "feature-support-gate/1";

export const DEFAULT_FEATURE_SUPPORT_POLICY = Object.freeze({
  version: FEATURE_SUPPORT_POLICY_VERSION,
  enabled: false,
  minimum_nonzero_positive_events: 3,
  minimum_nonzero_negative_hours: 24,
  maximum_absolute_pairwise_correlation: 0.995,
  nonzero_epsilon: 1e-12,
});

function assertRecoveryCurve(curve) {
  if (!Array.isArray(curve) || curve.length < 2) {
    throw new TypeError(
      "Post-outcome refractory recovery_curve must contain at least two knots",
    );
  }
  for (const [index, knot] of curve.entries()) {
    if (
      !knot ||
      !Number.isFinite(knot.elapsed_hours) ||
      knot.elapsed_hours < 0 ||
      !Number.isFinite(knot.multiplier) ||
      knot.multiplier < 0 ||
      knot.multiplier > 1
    ) {
      throw new TypeError(
        "Post-outcome refractory knots require non-negative elapsed_hours and multipliers in [0,1]",
      );
    }
    if (index > 0) {
      const previous = curve[index - 1];
      if (
        knot.elapsed_hours <= previous.elapsed_hours ||
        knot.multiplier < previous.multiplier
      ) {
        throw new TypeError(
          "Post-outcome refractory recovery_curve must increase in time and recover monotonically",
        );
      }
    }
  }
  if (
    curve[0].elapsed_hours !== 0 ||
    curve[0].multiplier >= 1 ||
    curve.at(-1).multiplier !== 1
  ) {
    throw new TypeError(
      "Post-outcome refractory recovery_curve must start below one at zero hours and end at one",
    );
  }
}

export function assertPostOutcomeRefractoryPolicy(policy) {
  if (
    policy?.version !== POST_OUTCOME_REFRACTORY_POLICY_VERSION ||
    typeof policy.enabled !== "boolean" ||
    policy.outcome_selection_basis !==
      POST_OUTCOME_REFRACTORY_SELECTION_BASIS ||
    policy.time_basis !== POST_OUTCOME_REFRACTORY_TIME_BASIS ||
    policy.prior_basis !== POST_OUTCOME_REFRACTORY_PRIOR_BASIS
  ) {
    throw new TypeError(
      "model.post_outcome_refractory must use the supported piecewise hourly-hazard multiplier policy",
    );
  }
  assertRecoveryCurve(policy.recovery_curve);
}

export function assertPostOutcomeEvidencePolicy(policy) {
  if (
    policy?.version !== POST_OUTCOME_EVIDENCE_POLICY_VERSION ||
    typeof policy.consume_outcome_lineage !== "boolean" ||
    !Number.isFinite(policy.pre_outcome_multiplier) ||
    policy.pre_outcome_multiplier < 0 ||
    policy.pre_outcome_multiplier > 1
  ) {
    throw new TypeError(
      "model.evidence_carryover must use the supported post-outcome evidence policy",
    );
  }
}

export function assertLiveForecastPromotionGuardPolicy(policy) {
  const probabilities = [
    policy?.probability_ratio_denominator_floor,
    policy?.minimum_candidate_probability,
    policy?.minimum_absolute_probability_increase,
  ];
  const horizonLimits = policy?.maximum_cumulative_probability_by_horizon;
  const requiredHorizons = ["4", "24", "72"];
  if (
    policy?.version !== LIVE_FORECAST_PROMOTION_GUARD_VERSION ||
    typeof policy.enabled !== "boolean" ||
    !Number.isInteger(policy.comparison_hours) ||
    policy.comparison_hours < 1 ||
    !Number.isFinite(policy.probability_ratio) ||
    policy.probability_ratio <= 1 ||
    !Number.isFinite(policy.probability_ratio_denominator_floor) ||
    policy.probability_ratio_denominator_floor <= 0 ||
    probabilities.some((value) =>
      !Number.isFinite(value) || value < 0 || value > 1
    ) ||
    !Number.isFinite(
      policy.minimum_combined_positive_clip_logit_contribution,
    ) ||
    policy.minimum_combined_positive_clip_logit_contribution <= 0 ||
    typeof policy.block_on_out_of_distribution_probability_anomaly !==
      "boolean" ||
    !horizonLimits ||
    typeof horizonLimits !== "object" ||
    Array.isArray(horizonLimits) ||
    Object.keys(horizonLimits).length !== requiredHorizons.length ||
    requiredHorizons.some((horizon) =>
      !Object.hasOwn(horizonLimits, horizon) ||
      !Number.isFinite(horizonLimits[horizon]) ||
      horizonLimits[horizon] <= 0 ||
      horizonLimits[horizon] >= 1
    ) ||
    !(
      horizonLimits["4"] < horizonLimits["24"] &&
      horizonLimits["24"] < horizonLimits["72"]
    )
  ) {
    throw new TypeError(
      "model.live_forecast_promotion_guard must use the supported versioned thresholds",
    );
  }
}

export function assertFeatureSupportPolicy(policy) {
  if (
    policy?.version !== FEATURE_SUPPORT_POLICY_VERSION ||
    typeof policy.enabled !== "boolean" ||
    !Number.isInteger(policy.minimum_nonzero_positive_events) ||
    policy.minimum_nonzero_positive_events < 1 ||
    !Number.isInteger(policy.minimum_nonzero_negative_hours) ||
    policy.minimum_nonzero_negative_hours < 1 ||
    !Number.isFinite(policy.maximum_absolute_pairwise_correlation) ||
    policy.maximum_absolute_pairwise_correlation <= 0 ||
    policy.maximum_absolute_pairwise_correlation > 1 ||
    !Number.isFinite(policy.nonzero_epsilon) ||
    policy.nonzero_epsilon <= 0
  ) {
    throw new TypeError(
      "model.feature_support must use the supported versioned support thresholds",
    );
  }
}
