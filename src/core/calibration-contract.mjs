export const PROBABILITY_THRESHOLD_PROFILE_VERSION =
  "probability-threshold-profile/1";
export const NOTIFICATION_THRESHOLD_CALIBRATION_VERSION =
  "notification-threshold-calibration/1";
export const NOTIFICATION_CALIBRATION_COMPACT_VERSION =
  "notification-threshold-calibration-compact/1";
export const CALIBRATION_PROFILES_SCHEMA_VERSION = "calibration-profiles/1";

export const UI_NOTIFICATION_HORIZON_HOURS = Object.freeze([
  ...Array.from({ length: 12 }, (_, index) => index + 1),
  ...Array.from({ length: 9 }, (_, index) => 16 + index * 4),
  ...Array.from({ length: 4 }, (_, index) => 60 + index * 12),
  ...Array.from({ length: 3 }, (_, index) => 120 + index * 24),
]);

export function parseProbabilityProfileHorizon(value) {
  const text = String(value ?? "").trim();
  if (!/^\d+$/.test(text)) {
    throw new RangeError("horizon_hours must be an integer from 1 through 168");
  }
  const horizonHours = Number(text);
  if (horizonHours < 1 || horizonHours > 168) {
    throw new RangeError("horizon_hours must be an integer from 1 through 168");
  }
  return horizonHours;
}

export function projectNotificationCalibration(profile) {
  if (!profile || typeof profile !== "object") {
    throw new TypeError("Probability calibration profile is invalid");
  }
  return {
    schema_version: NOTIFICATION_CALIBRATION_COMPACT_VERSION,
    profile_schema_version: profile.schema_version,
    detail_schema_version: profile.detail_schema_version,
    reason: profile.reason,
    preliminary: profile.preliminary,
    horizon_hours: profile.horizon_hours,
    evaluation_cutoff: profile.evaluation_cutoff,
    model_release: profile.model_release,
    status: profile.status,
    sample_count: profile.sample_count,
    min_sample_count: profile.min_sample_count,
    event_count: profile.event_count,
    min_event_count: profile.min_event_count,
    sample_gate: profile.sample_gate,
    distribution_summary: profile.distribution_summary,
    points: (Array.isArray(profile.points) ? profile.points : []).map((point) => ({
      probability: point.probability,
      density: point.density,
      confidence_above: point.confidence_above,
      historical_hit_rate_above: point.historical_hit_rate_above,
      sample_count_above: point.sample_count_above,
      confidence_interval: point.confidence_interval,
      point_sample_gate: point.point_sample_gate,
    })),
  };
}
