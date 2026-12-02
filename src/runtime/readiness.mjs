import { hashLabel } from "../core/hash.mjs";
import {
  coverageAssertions,
  normalizeCoverageIntervals,
  verifiedCoverageAssertionRevisions,
} from "../pipeline/coverage.mjs";
import { selectCurrentSignals } from "../pipeline/signal-selection.mjs";
import {
  buildOutcomeEligibilityContext,
  isEligibleConfirmedOutcome,
} from "../pipeline/outcomes.mjs";
import { confirmationIdentityIds } from "../core/sources.mjs";
import {
  assessPredictionFreshness,
  computeProviderFreshnessFromStates,
  providerStateKey,
  runtimeFailureIsCurrent,
  sourceFreshnessBlockers,
} from "../core/freshness.mjs";
import {
  aggregateCoverageWaiting,
  normalizeCoverageWaitingSummary,
} from "../core/coverage-waiting.mjs";
import { FEATURE_NAMES } from "../model/features.mjs";
import { evaluationContractHash, modelContractHash } from "../model/contract.mjs";
import {
  assertPortableModel,
  isPortableModel,
  OFFLINE_EVALUATION_SUMMARY_SCHEMA_VERSION,
} from "../model/portable-model.mjs";
import { assertModelCompatibility } from "../model/logistic-hazard.mjs";
import { assessPredictionIntegrity } from "../model/prediction-integrity.mjs";
import { assessEvaluationSampleGate } from "../model/evaluation.mjs";

export {
  assessPredictionFreshness,
  computeProviderFreshnessFromStates,
  runtimeFailureIsCurrent,
  sourceFreshnessBlockers,
};

const HOUR_MS = 3_600_000;
const SYNTHETIC_PROVIDERS = new Set(["demo", "fixture"]);

function coverageHours(intervals) {
  return intervals.reduce(
    (sum, interval) =>
      sum + (Date.parse(interval.end) - Date.parse(interval.start)) / HOUR_MS,
    0,
  );
}

function latestRevisions(records, identity = (record) => record.record_id) {
  const latest = new Map();
  for (const record of records) {
    const key = identity(record);
    const previous = latest.get(key);
    if (!previous || Number(record.revision) > Number(previous.revision)) {
      latest.set(key, record);
    }
  }
  return [...latest.values()];
}

function normalizedAssertionRefs(assertions) {
  return assertions
    .filter((assertion) =>
      assertion.adequacy === "negative_label_eligible" &&
      assertion.revoked !== true,
    )
    .map((assertion) => ({
      assertion_id: assertion.assertion_id,
      revision: assertion.revision,
    }))
    .sort((left, right) =>
      left.assertion_id.localeCompare(right.assertion_id) ||
      left.revision - right.revision,
    );
}

export async function readProviderStateSnapshots(store, config) {
  const providerEntries = Object.entries(config.providers ?? {})
    .filter(([, provider]) =>
      provider && typeof provider === "object" && !Array.isArray(provider)
    );
  const pairs = await Promise.all(
    providerEntries.map(async ([name]) => [
      name,
      await store.readState(providerStateKey(name), {}),
    ]),
  );
  return Object.fromEntries(pairs);
}

export async function getProviderFreshness(store, config, now = new Date()) {
  const states = await readProviderStateSnapshots(store, config);
  return computeProviderFreshnessFromStates(states, config, now);
}

export function assessActiveModelCompatibility(model, config) {
  if (!model) {
    return { compatible: false, reason: "active_model_missing" };
  }
  try {
    if (isPortableModel(model)) {
      assertPortableModel(model, {
        featureNames: FEATURE_NAMES,
        featureSchemaVersion: config.feature_schema_version,
        modelContractHash: modelContractHash(config),
        requireConverged: true,
      });
    } else {
      assertModelCompatibility(model, {
        featureNames: FEATURE_NAMES,
        featureSchemaVersion: config.feature_schema_version,
        modelContractHash: modelContractHash(config),
        requireConverged: true,
      });
    }
    return { compatible: true, reason: null };
  } catch (error) {
    return { compatible: false, reason: error.message };
  }
}

export function assessEvaluationLineageFreshness({
  evaluationSummary = null,
  model = null,
  currentOutcomes = null,
  currentCoverageAssertions = null,
} = {}) {
  const reasons = [];

  if (Array.isArray(currentOutcomes)) {
    const latestOutcomeById = new Map();
    for (const outcome of latestRevisions(currentOutcomes)) {
      latestOutcomeById.set(outcome.record_id, outcome);
    }
    const outcomeRefs = new Map();
    const registerOutcomeRef = (ref) => {
      if (
        !ref ||
        typeof ref.record_id !== "string" ||
        ref.record_id.length === 0 ||
        !Number.isInteger(ref.revision) ||
        ref.revision < 1
      ) {
        return;
      }
      const key = `${ref.record_id}@${ref.revision}`;
      const existing = outcomeRefs.get(key);
      if (!existing || (!existing.data_hash && ref.data_hash)) {
        outcomeRefs.set(key, {
          record_id: ref.record_id,
          revision: ref.revision,
          data_hash: ref.data_hash ?? null,
        });
      }
    };
    for (const ref of evaluationSummary?.provenance?.outcome_refs ?? []) {
      registerOutcomeRef(ref);
    }
    for (const event of evaluationSummary?.events ?? []) {
      registerOutcomeRef(event?.outcome_ref);
    }
    for (const ref of model?.training_outcome_snapshot_refs ?? []) {
      registerOutcomeRef(ref);
    }
    for (const ref of outcomeRefs.values()) {
      const latest = latestOutcomeById.get(ref.record_id);
      if (!latest) {
        reasons.push("referenced_outcome_missing");
      } else if (latest.revision !== ref.revision) {
        reasons.push("referenced_outcome_superseded");
      } else if (latest.data?.status !== "confirmed") {
        reasons.push("referenced_outcome_retracted");
      } else if (ref.data_hash && hashLabel(latest.data) !== ref.data_hash) {
        reasons.push("referenced_outcome_hash_mismatch");
      }
    }
  }

  if (Array.isArray(currentCoverageAssertions)) {
    const latestAssertionById = new Map();
    for (
      const assertion of latestRevisions(
        currentCoverageAssertions,
        (entry) => entry.assertion_id,
      )
    ) {
      latestAssertionById.set(assertion.assertion_id, assertion);
    }
    const coverageRefs = new Map();
    const registerCoverageRef = (ref) => {
      if (
        !ref ||
        typeof ref.assertion_id !== "string" ||
        ref.assertion_id.length === 0 ||
        !Number.isInteger(ref.revision) ||
        ref.revision < 1
      ) {
        return;
      }
      const key = `${ref.assertion_id}@${ref.revision}`;
      const existing = coverageRefs.get(key);
      if (!existing || (!existing.data_hash && ref.data_hash)) {
        coverageRefs.set(key, {
          assertion_id: ref.assertion_id,
          revision: ref.revision,
          data_hash: ref.data_hash ?? null,
        });
      }
    };
    for (const ref of evaluationSummary?.provenance?.coverage_assertion_refs ?? []) {
      registerCoverageRef(ref);
    }
    for (const ref of model?.training_coverage_assertion_refs ?? []) {
      registerCoverageRef(ref);
    }
    for (const ref of coverageRefs.values()) {
      const latest = latestAssertionById.get(ref.assertion_id);
      if (!latest) {
        reasons.push("referenced_coverage_assertion_missing");
      } else if (latest.revision !== ref.revision) {
        reasons.push("referenced_coverage_assertion_superseded");
      } else if (
        latest.revoked === true ||
        latest.adequacy !== "negative_label_eligible"
      ) {
        reasons.push("referenced_coverage_assertion_revoked");
      } else if (ref.data_hash && hashLabel(latest) !== ref.data_hash) {
        reasons.push("referenced_coverage_assertion_hash_mismatch");
      }
    }
  }

  const uniqueReasons = [...new Set(reasons)];
  return {
    fresh: uniqueReasons.length === 0,
    reasons: uniqueReasons,
  };
}

export function assessOfflineEvaluationCompatibility(
  evaluationSummary,
  config,
  activeModel = null,
  {
    currentOutcomes = null,
    currentCoverageAssertions = null,
  } = {},
) {
  if (!evaluationSummary) {
    return {
      compatible: false,
      invalidated: true,
      reasons: ["evaluation_missing"],
      warnings: [],
      evaluation_version: null,
    };
  }
  const reasons = [];
  if (
    evaluationSummary.schema_version !==
      OFFLINE_EVALUATION_SUMMARY_SCHEMA_VERSION
  ) {
    reasons.push("evaluation_schema_version_unsupported");
  }
  if (
    evaluationSummary.model?.feature_schema_version !==
      config.feature_schema_version
  ) {
    reasons.push("feature_schema_version_mismatch");
  }
  if (
    evaluationSummary.model?.model_contract_hash !== modelContractHash(config)
  ) {
    reasons.push("model_contract_hash_mismatch");
  }
  if (
    evaluationSummary.provenance?.evaluation_contract_hash &&
    evaluationSummary.provenance.evaluation_contract_hash !==
      evaluationContractHash(config)
  ) {
    reasons.push("evaluation_contract_hash_mismatch");
  }
  if (
    activeModel?.artifact_hash &&
    evaluationSummary.model?.artifact_hash !== activeModel.artifact_hash
  ) {
    reasons.push("active_model_artifact_mismatch");
  }
  if (
    Array.isArray(currentOutcomes) ||
    Array.isArray(currentCoverageAssertions)
  ) {
    const lineageFreshness = assessEvaluationLineageFreshness({
      evaluationSummary,
      model: activeModel,
      currentOutcomes,
      currentCoverageAssertions,
    });
    reasons.push(...lineageFreshness.reasons);
  }
  return {
    compatible: reasons.length === 0,
    invalidated: reasons.length > 0,
    reasons: [...new Set(reasons)],
    warnings: [],
    evaluation_version: evaluationSummary.evaluation_version ?? null,
  };
}

function predictionMatchesModel(prediction, model) {
  const pm = prediction?.data?.model;
  return Boolean(
    pm &&
    model &&
    pm.version === model.model_version &&
    pm.artifact_hash === model.artifact_hash &&
    pm.model_contract_hash === model.model_contract_hash &&
    pm.training_cutoff === model.training_cutoff,
  );
}

/**
 * Builds the collector's readiness summary from canonical facts, the active
 * portable model, the offline evaluation summary, provider states, and the
 * latest in-memory prediction. Never scans prediction.jsonl or feature_snapshot.jsonl.
 */
export async function buildCollectorReadiness(store, config, {
  now = new Date(),
  prediction = null,
  activeModel = null,
  activeModelError = null,
  evaluationSummary = null,
  runtimeState = null,
  providerStates = null,
  guardDecision = null,
  observations: preloadedObservations = null,
  signals: preloadedSignals = null,
  outcomes: preloadedOutcomes = null,
  assertions: preloadedAssertions = null,
  verifiedAssertions: preloadedVerifiedAssertions = null,
} = {}) {
  const [
    observationRevisions,
    signals,
    outcomes,
    assertions,
    assertionRevisions,
    resolvedProviderStates,
    resolvedRuntime,
    resolvedEvaluation,
  ] = await Promise.all([
    preloadedObservations ?? store.all("raw_observation", { latestOnly: false }),
    preloadedSignals ?? store.all("normalized_signal"),
    preloadedOutcomes ?? store.all("reset_outcome", { latestOnly: false }),
    preloadedAssertions ??
      coverageAssertions(store, config.model.outcome_coverage_providers),
    preloadedVerifiedAssertions ??
      verifiedCoverageAssertionRevisions(
        store,
        config.model.outcome_coverage_providers,
        { config },
      ),
    providerStates
      ? Promise.resolve(providerStates)
      : readProviderStateSnapshots(store, config),
    runtimeState
      ? Promise.resolve(runtimeState)
      : store.readState("collector-runtime", null).then((s) =>
          s ?? store.readState("runtime", {})
        ),
    evaluationSummary !== null
      ? Promise.resolve(evaluationSummary)
      : store.readPublishedJson("evaluation-summary", null),
  ]);

  const verifiedLatestAssertions = latestRevisions(
    assertionRevisions,
    (assertion) => assertion.assertion_id,
  );
  const coverage = normalizeCoverageIntervals(
    verifiedLatestAssertions.filter((assertion) =>
      assertion.adequacy === "negative_label_eligible" &&
      assertion.revoked !== true
    ),
  );
  const observations = latestRevisions(observationRevisions);
  const currentOutcomes = latestRevisions(outcomes);
  const outcomeEligibility = buildOutcomeEligibilityContext({
    observations: observationRevisions,
    signals,
    config,
  });
  const eligibleOutcomes = currentOutcomes.filter((outcome) =>
    isEligibleConfirmedOutcome(outcome, {
      ...outcomeEligibility,
      confirmationIdentityIds: confirmationIdentityIds(config),
    }),
  );

  const modelCompatibility = activeModelError
    ? {
        compatible: false,
        reason: `active_model_invalid: ${activeModelError.message}`,
      }
    : assessActiveModelCompatibility(activeModel, config);
  const activeValidationStatus = activeModel?.validation_status ?? null;
  const isValidatedModel = Boolean(
    modelCompatibility.compatible && activeValidationStatus === "validated",
  );
  const isProvisionalModel = Boolean(
    modelCompatibility.compatible && activeValidationStatus === "provisional",
  );

  const providerCounts = Object.fromEntries(
    [...Map.groupBy(
      observations,
      (record) => record.data.ingest_provider,
    ).entries()].map(([provider, records]) => [provider, records.length]),
  );
  const syntheticOnly = observations.length > 0 &&
    Object.keys(providerCounts).every((provider) =>
      SYNTHETIC_PROVIDERS.has(provider),
    );
  const providersEnabled = Object.fromEntries(
    Object.entries(config.providers ?? {})
      .filter(([, provider]) => provider && typeof provider === "object")
      .map(([name, provider]) => [name, Boolean(provider.enabled)]),
  );

  const providerFreshnessSummary = computeProviderFreshnessFromStates(
    resolvedProviderStates,
    config,
    now,
  );
  const evalCompatibility = assessOfflineEvaluationCompatibility(
    resolvedEvaluation,
    config,
    activeModel,
    {
      currentOutcomes,
      currentCoverageAssertions: verifiedLatestAssertions,
    },
  );
  const walkForwardSampleGate = assessEvaluationSampleGate(
    resolvedEvaluation?.metrics ?? { evaluated_windows: 0, evaluated_events: 0 },
    config.model,
  );
  const realWalkForwardAcceptanceProven = Boolean(
    evalCompatibility.compatible &&
    !syntheticOnly &&
    walkForwardSampleGate.sample_threshold_passed &&
    (resolvedEvaluation?.gate?.passed ?? false),
  );

  const currentForecast = assessPredictionFreshness(prediction, config, now);
  const predictionValidationStatus =
    prediction?.data?.model?.validation_status ?? null;
  const predictionMatchesActive = Boolean(
    modelCompatibility.compatible &&
    predictionMatchesModel(prediction, activeModel),
  );
  const effectiveGuard =
    guardDecision ?? resolvedRuntime?.last_promotion_guard ?? null;
  const guardBlocked = effectiveGuard?.passed === false;

  const predictionIntegrity = assessPredictionIntegrity({
    prediction,
    model: predictionMatchesActive ? activeModel : null,
    config,
  });

  const outcomeOnlyCoverage = normalizeCoverageIntervals(
    assertions
      .filter((assertion) =>
        assertion.adequacy === "outcome_only" && assertion.revoked !== true
      )
      .map((assertion) => ({ start: assertion.start, end: assertion.end })),
  );

  const failureIsCurrent = runtimeFailureIsCurrent(resolvedRuntime);
  const providerCoverageWaiting = aggregateCoverageWaiting(
    Object.values(providerFreshnessSummary.providers)
      .filter((provider) => provider.roles.includes("required_outcome"))
      .map((provider) => provider.coverage_waiting),
    { now },
  );
  const runtimeCoverageWaiting = normalizeCoverageWaitingSummary(
    resolvedRuntime?.last_waiting,
    { now },
  );
  const coverageWaiting = coverage.length === 0
    ? providerCoverageWaiting ?? runtimeCoverageWaiting
    : null;
  const pipelineStatus = resolvedRuntime?.current_run_started_at
    ? "running"
    : failureIsCurrent
      ? "error"
      : coverageWaiting
        ? "waiting_for_coverage"
        : resolvedRuntime?.last_status === "promotion_blocked"
          ? "promotion_blocked"
          : resolvedRuntime?.last_success_at
            ? "completed"
            : "idle";

  const servingBlockers = [];
  if (!prediction) {
    servingBlockers.push("forecast_missing");
  } else if (["stale", "invalid", "missing"].includes(currentForecast.status)) {
    servingBlockers.push(`forecast_${currentForecast.status}`);
  }
  if (!modelCompatibility.compatible) {
    servingBlockers.push("active_model_unavailable");
  } else if (prediction && !predictionMatchesActive) {
    servingBlockers.push("forecast_model_mismatch");
  }
  if (guardBlocked) {
    servingBlockers.push("provisional_guard_rejected");
  }
  if (prediction && predictionMatchesActive && !predictionIntegrity.valid) {
    servingBlockers.push("forecast_integrity_failed");
  }
  servingBlockers.push(...sourceFreshnessBlockers(providerFreshnessSummary));
  const uniqueServingBlockers = [...new Set(servingBlockers)];

  const forecastAvailable = Boolean(
    prediction &&
    modelCompatibility.compatible &&
    predictionMatchesActive &&
    predictionIntegrity.valid &&
    !guardBlocked &&
    !["stale", "invalid", "missing"].includes(currentForecast.status),
  );
  const servingReady = forecastAvailable && uniqueServingBlockers.length === 0;
  const servingStage = !servingReady
    ? "blocked"
    : isProvisionalModel || predictionValidationStatus === "provisional"
      ? "provisional"
      : "validated";

  const publicationBlockers = [];
  if (!modelCompatibility.compatible) {
    publicationBlockers.push("active_model_incompatible");
  }
  if (!isValidatedModel) {
    publicationBlockers.push("forecast_not_validated");
  }
  if (!prediction) {
    publicationBlockers.push("forecast_missing");
  } else if (currentForecast.status !== "fresh") {
    publicationBlockers.push(`forecast_${currentForecast.status}`);
  }
  if (prediction && !predictionIntegrity.valid) {
    publicationBlockers.push("forecast_integrity_failed");
  }
  if (syntheticOnly) publicationBlockers.push("synthetic_only");
  if (!realWalkForwardAcceptanceProven) {
    publicationBlockers.push("real_walk_forward_not_proven");
  }
  if (coverage.length === 0) {
    publicationBlockers.push(
      coverageWaiting
        ? "negative_label_coverage_pending"
        : "negative_label_coverage_missing",
    );
  }
  publicationBlockers.push(...sourceFreshnessBlockers(providerFreshnessSummary));
  if (failureIsCurrent) publicationBlockers.push("pipeline_error");
  const uniquePublicationBlockers = [...new Set(publicationBlockers)];

  return {
    generated_at: now.toISOString(),
    provider_enabled: Object.values(providersEnabled).some(Boolean),
    providers_enabled: providersEnabled,
    provider_record_counts: providerCounts,
    canonical_records: {
      raw_observations: observations.length,
      normalized_signals: selectCurrentSignals(signals).length,
      confirmed_outcomes: eligibleOutcomes.length,
      ineligible_legacy_outcomes:
        currentOutcomes.filter((outcome) => outcome.data.status === "confirmed")
          .length - eligibleOutcomes.length,
    },
    outcome_coverage: {
      status: coverage.length > 0
        ? "available"
        : coverageWaiting
          ? "waiting_for_stability"
          : "missing",
      waiting: coverageWaiting,
      providers: config.model.outcome_coverage_providers,
      negative_label_eligible: {
        purpose: "negative_labels_and_model_evaluation",
        intervals: coverage.length,
        hours: coverageHours(coverage),
        assertion_refs: normalizedAssertionRefs(verifiedLatestAssertions),
      },
      outcome_only: {
        purpose: "event_discovery_only_not_negative_labels",
        intervals: outcomeOnlyCoverage.length,
        hours: coverageHours(outcomeOnlyCoverage),
        assertion_refs: assertions
          .filter((assertion) =>
            assertion.adequacy === "outcome_only" && assertion.revoked !== true,
          )
          .map((assertion) => ({
            assertion_id: assertion.assertion_id,
            revision: assertion.revision,
          })),
      },
      intervals: coverage.length,
      hours: coverageHours(coverage),
    },
    model: {
      active_available: Boolean(activeModel),
      champion_available: isValidatedModel,
      version: activeModel?.model_version ?? null,
      artifact_hash: activeModel?.artifact_hash ?? null,
      architecture: activeModel?.architecture ?? null,
      compute_backend: activeModel?.compute_backend ?? null,
      validation_status: activeValidationStatus,
      trained_at: activeModel?.trained_at ?? null,
      training_cutoff: activeModel?.training_cutoff ?? null,
      compatibility: modelCompatibility,
      walk_forward_gate_passed: resolvedEvaluation?.gate?.passed ?? false,
      walk_forward_event_recall:
        resolvedEvaluation?.metrics?.event_window_recall ?? null,
      walk_forward_evidence_mode: resolvedEvaluation?.evidence_mode ?? null,
      walk_forward_compatibility: evalCompatibility,
      walk_forward_sample_gate: walkForwardSampleGate,
      real_walk_forward_acceptance_proven: realWalkForwardAcceptanceProven,
    },
    current_forecast: currentForecast,
    prediction_integrity: predictionIntegrity,
    forecast_available: forecastAvailable,
    serving_ready: servingReady,
    serving_stage: servingStage,
    serving_blockers: uniqueServingBlockers,
    provisional_model: {
      available: isProvisionalModel,
      version: isProvisionalModel ? activeModel?.model_version ?? null : null,
      artifact_hash: isProvisionalModel ? activeModel?.artifact_hash ?? null : null,
      training_cutoff: isProvisionalModel ? activeModel?.training_cutoff ?? null : null,
      compatibility: modelCompatibility,
      eligibility: {
        enabled: true,
        eligible: isProvisionalModel && servingReady,
        reason: isProvisionalModel
          ? (guardBlocked ? "provisional_guard_rejected" : null)
          : "validated_model_active",
        prediction_validation_status: predictionValidationStatus,
      },
    },
    provider_freshness: providerFreshnessSummary,
    publication_ready: uniquePublicationBlockers.length === 0,
    publication_blockers: uniquePublicationBlockers,
    pipeline_status: pipelineStatus,
    coverage_waiting: coverageWaiting,
    evaluation_waiting: null,
    promotion_guard: effectiveGuard,
    synthetic_only: syntheticOnly,
    last_pipeline_success_at: resolvedRuntime?.last_success_at ?? null,
    last_pipeline_failure_at: resolvedRuntime?.last_failure_at ?? null,
    last_pipeline_error: resolvedRuntime?.last_error ?? null,
  };
}

export async function getReadiness(store, config, { now = new Date() } = {}) {
  let activeModel = null;
  let activeModelError = null;
  try {
    activeModel = await store.readActiveModel();
  } catch (error) {
    activeModelError = error;
  }
  const snapshot = await store.readPublishedJson("serving-snapshot", null);
  return buildCollectorReadiness(store, config, {
    now,
    prediction: snapshot?.prediction ?? null,
    activeModel,
    activeModelError,
  });
}
