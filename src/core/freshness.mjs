import { normalizeProviderCoverageWaiting } from "./coverage-waiting.mjs";
import { requiredSourceProviderIds } from "./sources.mjs";

const HOUR_MS = 3_600_000;
const EXPECTED_FORECAST_HOURS = 168;
const EXACT_GATEWAY_UPSTREAMS = new Set(["socialdata"]);

const DYNAMIC_FORECAST_BLOCKERS = new Set([
  "forecast_missing",
  "forecast_fresh",
  "forecast_degraded",
  "forecast_stale",
  "forecast_invalid",
]);
const DYNAMIC_SOURCE_BLOCKERS = new Set([
  "required_source_not_fresh",
  "required_outcome_source_not_fresh",
  "exact_source_not_fresh",
]);

function finiteTimestamp(value) {
  const parsed = Date.parse(value);
  return Number.isFinite(parsed) ? parsed : null;
}

function isExactGatewayUpstream(upstream) {
  return EXACT_GATEWAY_UPSTREAMS.has(
    String(upstream ?? "grokbuild").trim().toLowerCase(),
  );
}

export function providerStateKey(name) {
  return `${name.replaceAll("_", "-")}-provider`;
}

function canonicalProviderId(name, provider, state) {
  if (typeof state?.provider === "string" && state.provider) return state.provider;
  if (typeof provider.provider_name === "string" && provider.provider_name) {
    return provider.provider_name;
  }
  if (name === "x_search_gateway") {
    const upstream = state?.upstream_provider ?? provider.upstream_provider ?? "unknown";
    return `x_search_gateway_${upstream}`;
  }
  return name;
}

function providerRoles(name, provider, state, outcomeProviders) {
  const roles = new Set();
  const capabilities = new Set(provider.capabilities ?? []);
  const upstream = state?.upstream_provider ?? provider.upstream_provider ?? null;
  const providerId = canonicalProviderId(name, provider, state);
  const isExactGateway =
    name === "x_search_gateway" &&
    isExactGatewayUpstream(upstream);
  if (outcomeProviders.has(providerId)) roles.add("required_outcome");
  if (
    (outcomeProviders.has(providerId) && name !== "x_search_gateway") ||
    name === "x" ||
    capabilities.has("exact_evidence") ||
    name.includes("historical") ||
    isExactGateway
  ) roles.add("exact");
  if (
    capabilities.has("context_discovery") ||
    name === "x_search_gateway" ||
    (provider.context_identities?.length ?? 0) > 0 ||
    (provider.context_queries?.length ?? 0) > 0 ||
    (provider.queries?.length ?? 0) > 0
  ) roles.add("context");
  return [...roles];
}

function providerMaximumAgeHours(name, provider) {
  if (Number.isFinite(provider.freshness_max_age_hours)) {
    return Number(provider.freshness_max_age_hours);
  }
  if (name.includes("historical")) {
    return Math.max(2, Number(provider.refresh_interval_hours ?? 24) * 1.25);
  }
  return 2.5;
}

function providerFreshness(name, provider, state = {}, now, outcomeProviders) {
  const safeState = state && typeof state === "object" ? state : {};
  const enabled = Boolean(provider.enabled);
  const roles = providerRoles(name, provider, safeState, outcomeProviders);
  const lastSuccess = safeState.last_success_at ?? null;
  const lastFailure = safeState.last_failure_at ?? safeState.last_partial_at ?? null;
  const successMs = finiteTimestamp(lastSuccess);
  const failureMs = finiteTimestamp(lastFailure);
  const nowMs = now.getTime();
  const ageHours = successMs === null ? null : Math.max(0, (nowMs - successMs) / HOUR_MS);
  const maximumAgeHours = providerMaximumAgeHours(name, provider);
  const failureIsCurrent = Boolean(
    safeState.last_error &&
    (failureMs === null || successMs === null || failureMs >= successMs),
  );
  let status = "disabled";
  if (enabled) {
    if (failureIsCurrent) status = "error";
    else if (successMs === null) status = "unknown";
    else if (ageHours > maximumAgeHours) status = "stale";
    else status = "fresh";
  }
  const result = {
    provider_id: canonicalProviderId(name, provider, safeState),
    enabled,
    roles,
    upstream_provider: safeState.upstream_provider ?? provider.upstream_provider ?? null,
    status,
    effective_stale: enabled && status !== "fresh",
    age_hours: ageHours,
    maximum_age_hours: maximumAgeHours,
    last_success_at: lastSuccess,
    last_failure_at: lastFailure,
    last_error: safeState.last_error ?? null,
    coverage_waiting: enabled
      ? normalizeProviderCoverageWaiting(safeState.coverage_waiting)
      : null,
  };
  if (
    roles.includes("context") &&
    (
      safeState.context_status ||
      safeState.last_context_success_at ||
      safeState.last_context_failure_at ||
      safeState.last_context_error
    )
  ) {
    const contextLastSuccess = safeState.last_context_success_at ?? null;
    const contextSuccessMs = finiteTimestamp(contextLastSuccess);
    const contextAgeHours = contextSuccessMs === null
      ? null
      : Math.max(0, (nowMs - contextSuccessMs) / HOUR_MS);
    let contextStatus = enabled ? safeState.context_status ?? "unknown" : "disabled";
    if (
      enabled &&
      contextStatus === "fresh" &&
      (contextSuccessMs === null || contextAgeHours > maximumAgeHours)
    ) {
      contextStatus = contextSuccessMs === null ? "unknown" : "stale";
    }
    result.role_freshness = {
      context: {
        status: contextStatus,
        effective_stale: enabled && contextStatus !== "fresh",
        age_hours: contextAgeHours,
        last_success_at: contextLastSuccess,
        last_failure_at: safeState.last_context_failure_at ?? null,
        last_error: safeState.last_context_error ?? null,
      },
    };
  }
  return result;
}

function freshnessGroup(role, providerStates, requiredNames = []) {
  const matching = Object.entries(providerStates)
    .filter(([, provider]) => provider.roles.includes(role))
    .map(([name, provider]) => ({
      name,
      ...provider,
      ...(provider.role_freshness?.[role] ?? {}),
    }));
  const required = new Set(requiredNames);
  for (const name of required) {
    if (!matching.some((provider) => provider.provider_id === name)) {
      matching.push({
        name,
        provider_id: name,
        enabled: false,
        roles: [role],
        status: "unavailable",
        effective_stale: true,
        age_hours: null,
        maximum_age_hours: null,
        last_success_at: null,
        last_failure_at: null,
        last_error: "provider_not_configured",
      });
    }
  }
  const enabled = matching.filter((provider) => provider.enabled);
  const statuses = enabled.map((provider) => provider.status);
  let status = "disabled";
  if (
    required.size > 0 &&
    matching.some((provider) => required.has(provider.provider_id) && !provider.enabled)
  ) {
    status = "unavailable";
  } else if (enabled.length > 0 && statuses.every((value) => value === "fresh")) {
    status = "fresh";
  } else if (statuses.includes("fresh") || statuses.includes("degraded")) {
    status = "degraded";
  } else if (statuses.includes("error")) {
    status = "error";
  } else if (statuses.includes("stale")) {
    status = "stale";
  } else if (statuses.includes("unknown")) {
    status = "unknown";
  }
  return {
    status,
    effective_stale: status !== "fresh",
    providers: matching.map((provider) => provider.name),
    last_success_at: matching
      .map((provider) => provider.last_success_at)
      .filter(Boolean)
      .sort()
      .at(-1) ?? null,
    last_error: matching
      .filter((provider) => provider.last_error)
      .sort((left, right) =>
        String(left.last_failure_at ?? "").localeCompare(String(right.last_failure_at ?? "")),
      )
      .at(-1)?.last_error ?? null,
  };
}

export function computeProviderFreshnessFromStates(providerStates = {}, config, now = new Date()) {
  const outcomeProviders = new Set(config.model?.outcome_coverage_providers ?? []);
  const providerEntries = Object.entries(config.providers ?? {})
    .filter(([, provider]) => provider && typeof provider === "object" && !Array.isArray(provider));
  const providers = Object.fromEntries(providerEntries.map(([name, provider]) => [
    name,
    providerFreshness(
      name,
      provider,
      providerStates?.[name] ?? {},
      now,
      outcomeProviders,
    ),
  ]));
  const requiredSources = requiredSourceProviderIds(config);
  for (const provider of Object.values(providers)) {
    provider.required_for_serving = requiredSources
      ? requiredSources.includes(provider.provider_id)
      : provider.roles.some((role) => ["required_outcome", "exact"].includes(role));
    if (requiredSources && provider.required_for_serving) provider.roles.push("required_source");
  }
  return {
    providers,
    groups: {
      ...(requiredSources ? {
        required_source: freshnessGroup("required_source", providers, requiredSources),
      } : {}),
      required_outcome: freshnessGroup(
        "required_outcome",
        providers,
        [...outcomeProviders],
      ),
      exact: freshnessGroup("exact", providers),
      context: freshnessGroup("context", providers),
    },
  };
}

export function sourceFreshnessBlockers(freshness) {
  if (freshness.groups.required_source) {
    return freshness.groups.required_source.status === "fresh"
      ? [] : ["required_source_not_fresh"];
  }
  const blockers = [];
  if (freshness.groups.required_outcome.status !== "fresh") {
    blockers.push("required_outcome_source_not_fresh");
  }
  if (freshness.groups.exact.status !== "fresh") {
    blockers.push("exact_source_not_fresh");
  }
  return blockers;
}

export function assessPredictionFreshness(prediction, config, now = new Date()) {
  const freshAgeHours = Number(config.runtime?.forecast_fresh_age_hours ?? 1.5);
  const staleAgeHours = Math.max(
    freshAgeHours,
    Number(config.runtime?.forecast_stale_age_hours ?? 3),
  );
  if (!prediction?.data) {
    return {
      status: "missing",
      effective_stale: true,
      reason_codes: ["forecast_missing"],
      age_hours: null,
      knowledge_lag_hours: null,
      remaining_horizon_hours: null,
      slot_count: 0,
      expected_slot_count: EXPECTED_FORECAST_HOURS,
      full_rolling_horizon: false,
      fresh_age_hours: freshAgeHours,
      stale_age_hours: staleAgeHours,
    };
  }
  const issuedMs = finiteTimestamp(prediction.data.issued_at);
  const cutoffMs = finiteTimestamp(prediction.data.knowledge_cutoff);
  const horizonStartMs = finiteTimestamp(prediction.data.horizon?.start);
  const horizonEndMs = finiteTimestamp(prediction.data.horizon?.end);
  const slots = Array.isArray(prediction.data.slots) ? prediction.data.slots : [];
  const nowMs = now.getTime();
  const ageHours = issuedMs === null ? null : (nowMs - issuedMs) / HOUR_MS;
  const knowledgeLagHours = cutoffMs === null ? null : (nowMs - cutoffMs) / HOUR_MS;
  const remainingHorizonHours = horizonEndMs === null ? null : (horizonEndMs - nowMs) / HOUR_MS;
  const contiguousSlots = slots.every((slot, index) => {
    const start = finiteTimestamp(slot.start);
    const end = finiteTimestamp(slot.end);
    if (start === null || end === null || end - start !== HOUR_MS) return false;
    if (index === 0) return horizonStartMs === null || start === horizonStartMs;
    return start === finiteTimestamp(slots[index - 1].end);
  });
  const declaredHours = horizonStartMs === null || horizonEndMs === null
    ? null
    : (horizonEndMs - horizonStartMs) / HOUR_MS;
  const fullRollingHorizon = slots.length === EXPECTED_FORECAST_HOURS &&
    declaredHours === EXPECTED_FORECAST_HOURS &&
    contiguousSlots &&
    finiteTimestamp(slots.at(-1)?.end) === horizonEndMs;
  const reasons = [];
  if (
    issuedMs === null ||
    cutoffMs === null ||
    horizonStartMs === null ||
    horizonEndMs === null ||
    !fullRollingHorizon
  ) reasons.push("invalid_horizon");
  if (issuedMs !== null && issuedMs - nowMs > 5 * 60_000) reasons.push("issued_in_future");
  if (cutoffMs !== null && cutoffMs - nowMs > 5 * 60_000) reasons.push("cutoff_in_future");
  if (remainingHorizonHours !== null && remainingHorizonHours <= 0) reasons.push("horizon_expired");
  if (ageHours !== null && ageHours > staleAgeHours) reasons.push("forecast_too_old");
  let status = "fresh";
  if (reasons.length > 0) status = reasons.includes("invalid_horizon") ? "invalid" : "stale";
  else if (
    ageHours === null ||
    ageHours > freshAgeHours ||
    knowledgeLagHours === null ||
    knowledgeLagHours > freshAgeHours + 0.5 ||
    remainingHorizonHours < EXPECTED_FORECAST_HOURS - staleAgeHours
  ) {
    status = "degraded";
    if (ageHours > freshAgeHours) reasons.push("forecast_aging");
    if (knowledgeLagHours > freshAgeHours + 0.5) reasons.push("knowledge_cutoff_lagging");
    if (remainingHorizonHours < EXPECTED_FORECAST_HOURS - staleAgeHours) {
      reasons.push("rolling_horizon_shortened");
    }
  }
  return {
    status,
    effective_stale: status !== "fresh",
    reason_codes: reasons,
    age_hours: ageHours,
    knowledge_lag_hours: knowledgeLagHours,
    remaining_horizon_hours: remainingHorizonHours,
    slot_count: slots.length,
    expected_slot_count: EXPECTED_FORECAST_HOURS,
    full_rolling_horizon: fullRollingHorizon,
    horizon_start: prediction.data.horizon?.start ?? null,
    horizon_end: prediction.data.horizon?.end ?? null,
    fresh_age_hours: freshAgeHours,
    stale_age_hours: staleAgeHours,
  };
}

export function runtimeFailureIsCurrent(runtimeState) {
  if (!runtimeState?.last_error) return false;
  const successAt = Date.parse(runtimeState.last_success_at ?? "");
  const failureAt = Date.parse(runtimeState.last_failure_at ?? "");
  return !Number.isFinite(failureAt) ||
    !Number.isFinite(successAt) ||
    failureAt >= successAt;
}

function withoutDynamicBlockers(blockers, { includePipeline = false } = {}) {
  return (blockers ?? []).filter((blocker) =>
    !DYNAMIC_FORECAST_BLOCKERS.has(blocker) &&
    !DYNAMIC_SOURCE_BLOCKERS.has(blocker) &&
    (includePipeline || blocker !== "pipeline_error")
  );
}

export function projectDynamicReadiness({
  readiness,
  prediction,
  providerFreshness,
  runtimeState = {},
  config,
  requestNow = new Date(),
}) {
  const currentForecast = assessPredictionFreshness(
    prediction,
    config,
    requestNow,
  );
  const servingBlockers = withoutDynamicBlockers(
    readiness.serving_blockers,
    { includePipeline: true },
  );
  if (!prediction) servingBlockers.push("forecast_missing");
  else if (["stale", "invalid", "missing"].includes(currentForecast.status)) {
    servingBlockers.push(`forecast_${currentForecast.status}`);
  }
  servingBlockers.push(...sourceFreshnessBlockers(providerFreshness));
  const uniqueServingBlockers = [...new Set(servingBlockers)];
  const forecastAvailable = Boolean(
    prediction &&
    readiness.prediction_integrity?.valid !== false &&
    !["stale", "invalid", "missing"].includes(currentForecast.status) &&
    withoutDynamicBlockers(readiness.serving_blockers, {
      includePipeline: true,
    }).length === 0,
  );
  const servingReady = forecastAvailable && uniqueServingBlockers.length === 0;

  const publicationBlockers = withoutDynamicBlockers(
    readiness.publication_blockers,
  );
  if (!prediction) publicationBlockers.push("forecast_missing");
  else if (currentForecast.status !== "fresh") {
    publicationBlockers.push(`forecast_${currentForecast.status}`);
  }
  publicationBlockers.push(...sourceFreshnessBlockers(providerFreshness));
  const failureIsCurrent = runtimeFailureIsCurrent(runtimeState);
  if (failureIsCurrent) publicationBlockers.push("pipeline_error");
  const uniquePublicationBlockers = [...new Set(publicationBlockers)];

  const pipelineStatus = runtimeState.current_run_started_at
    ? "running"
    : failureIsCurrent
      ? "error"
      : readiness.coverage_waiting
        ? "waiting_for_coverage"
        : readiness.evaluation_waiting
          ? "waiting_for_evaluation"
          : runtimeState.last_status === "promotion_blocked"
            ? "promotion_blocked"
            : runtimeState.last_success_at
              ? "completed"
              : "idle";
  const isProvisional =
    prediction?.data?.model?.validation_status === "provisional" ||
    readiness.provisional_model?.eligibility?.eligible === true;
  return {
    ...readiness,
    generated_at: requestNow.toISOString(),
    current_forecast: currentForecast,
    forecast_available: forecastAvailable,
    serving_ready: servingReady,
    serving_stage: !servingReady
      ? "blocked"
      : isProvisional
        ? "provisional"
        : "validated",
    serving_blockers: uniqueServingBlockers,
    provider_freshness: providerFreshness,
    publication_ready: uniquePublicationBlockers.length === 0,
    publication_blockers: uniquePublicationBlockers,
    pipeline_status: pipelineStatus,
    last_pipeline_success_at: runtimeState.last_success_at ?? null,
    last_pipeline_failure_at: runtimeState.last_failure_at ?? null,
    last_pipeline_error: runtimeState.last_error ?? null,
  };
}
