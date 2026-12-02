import fs from "node:fs/promises";
import { hashLabel } from "../core/hash.mjs";
import { ceilHour } from "../core/time.mjs";
import {
  extractorContract,
  matchesExtractorContract,
} from "../core/extractor-contract.mjs";
import {
  completedRuntimeState,
  predictionReference,
  runtimeWatermark,
  SERVING_SNAPSHOT_SCHEMA_VERSION,
  servingSnapshotConfig,
} from "../core/serving-snapshot-contract.mjs";
import {
  timestampFromXSnowflake,
  xStatusIdentity,
} from "../providers/raw.mjs";
import { RSSHUB_X_QUARANTINE_MEDIA_TYPE } from "../providers/rsshub-x-provider.mjs";
import {
  normalizeCoverageIntervals,
  verifiedCoverageAssertionRevisions,
} from "./coverage.mjs";
import { selectCurrentRelevantSignals } from "./signal-selection.mjs";
import { impactEpisodeContract } from "./impact-episodes.mjs";
import {
  collectConfiguredProviders,
  configuredCoverageWaiting,
  processRecords,
} from "./run.mjs";
import {
  confirmedOutcomeHistoryRow,
  exactRecordKey,
  latestEligibleConfirmedOutcomes,
  projectLatestOutcomeEligibility,
} from "../query/history-results.mjs";
import {
  assessActiveModelCompatibility,
  assessOfflineEvaluationCompatibility,
  buildCollectorReadiness,
  readProviderStateSnapshots,
} from "../runtime/readiness.mjs";
import { generateInMemoryForecast } from "../model/forecast.mjs";
import { assessLiveForecastPromotionGuard } from "../model/live-forecast-guard.mjs";
import { assessEvaluationSampleGate } from "../model/evaluation.mjs";
import { createPublicationLedger } from "../notifications/ledger.mjs";
import { createPublicationProjector } from "../notifications/projector.mjs";
import {
  createForecastInputProjector,
  createForecastInputStream,
} from "../notifications/forecast-input.mjs";
import {
  syncS3AfterCollectorRound,
  syncS3ModelPull,
} from "../storage/s3-sync.mjs";

const CORE_SIGNAL_ROLES = new Set([
  "official",
  "product_lead",
  "product_team_member",
]);
const CORE_PRODUCT_EVENTS = new Set(["release", "incident", "capacity_restore"]);
const CORE_PRODUCTS = new Set(["codex", "chatgpt", "chatgpt_work"]);
const CORE_PRODUCT_MENTION = /\b(?:codex|chatgpt(?:\s+work)?)\b/i;

const EVIDENCE_SOURCE_RANK = new Map([
  ["official", 5],
  ["product_lead", 4],
  ["product_team_member", 3],
  ["employee", 2],
  ["community", 1],
  ["media", 1],
  ["aggregator", 0],
  ["unknown", 0],
]);
const EVIDENCE_DERIVATION_RANK = new Map([
  ["primary_statement", 3],
  ["independent_observation", 3],
  ["quotes", 1],
  ["repost", 1],
  ["reply", 1],
  ["summarizes", 1],
  ["unknown", 0],
]);
const TIMELINE_PROVIDER_RANK = new Map([
  ["x", 4],
  ["rsshub_x_timeline", 3],
  ["timeline_jsonl", 2],
  ["historical_monitor", 1],
]);

async function statStampOrNull(filePath) {
  try {
    const stats = await fs.stat(filePath);
    return `${stats.ino}:${stats.size}:${stats.mtimeMs}`;
  } catch (error) {
    if (error.code === "ENOENT") return null;
    throw error;
  }
}

function latestCoverageByAssertionId(revisions) {
  const latest = new Map();
  for (const assertion of revisions) {
    if (!assertion?.assertion_id) continue;
    const previous = latest.get(assertion.assertion_id);
    if (!previous || assertion.revision > previous.revision) {
      latest.set(assertion.assertion_id, assertion);
    }
  }
  return [...latest.values()];
}

async function readActiveModelAndBundle(store) {
  const pointer = typeof store.readActiveBundlePointer === "function"
    ? await store.readActiveBundlePointer().catch(() => null)
    : null;
  if (
    pointer?.artifact_hash &&
    typeof store.readVersionedBundleFile === "function"
  ) {
    const pinnedHash = pointer.artifact_hash;
    const [model, evaluationSummary] = await Promise.all([
      typeof store.readVersionedBundleModel === "function"
        ? store.readVersionedBundleModel(pinnedHash)
        : store.readVersionedBundleFile(pinnedHash, "model.json", null),
      store.readVersionedBundleFile(
        pinnedHash,
        "evaluation-summary.json",
        null,
      ),
    ]);
    if (model) {
      return {
        model,
        evaluationSummary,
        fromBundle: true,
      };
    }
  }
  const model = await store.readActiveModel();
  return {
    model,
    evaluationSummary: null,
    fromBundle: false,
  };
}

/**
 * fs.stat-cached hot-reloader for <data_dir>/models/active-bundle.json
 * and <data_dir>/models/active-model.json.
 * Swapping the active bundle via `batch publish-model` atomically loads the
 * matched model + evaluation summary on the next collector tick without restart.
 */
export function createActiveModelLoader(store) {
  let lastStamp = null;
  let cachedModel = null;
  let cachedEvaluationSummary = null;
  let cachedFromBundle = false;
  let cachedError = null;

  async function load() {
    const [bundleStamp, activeStamp] = await Promise.all([
      typeof store.activeBundlePointerPath === "function"
        ? statStampOrNull(store.activeBundlePointerPath())
        : Promise.resolve(null),
      statStampOrNull(store.activeModelPath()),
    ]);
    if (!bundleStamp && !activeStamp) {
      lastStamp = null;
      cachedModel = null;
      cachedEvaluationSummary = null;
      cachedFromBundle = false;
      cachedError = null;
      return {
        model: null,
        evaluationSummary: null,
        fromBundle: false,
        error: null,
        reloaded: false,
      };
    }
    const stamp = `${bundleStamp ?? "none"}|${activeStamp ?? "none"}`;
    if (stamp === lastStamp) {
      return {
        model: cachedModel,
        evaluationSummary: cachedEvaluationSummary,
        fromBundle: cachedFromBundle,
        error: cachedError,
        reloaded: false,
      };
    }
    try {
      const loaded = await readActiveModelAndBundle(store);
      lastStamp = stamp;
      cachedModel = loaded.model;
      cachedEvaluationSummary = loaded.evaluationSummary;
      cachedFromBundle = loaded.fromBundle;
      cachedError = null;
      return {
        model: loaded.model,
        evaluationSummary: loaded.evaluationSummary,
        fromBundle: loaded.fromBundle,
        error: null,
        reloaded: true,
      };
    } catch (error) {
      lastStamp = stamp;
      cachedModel = null;
      cachedEvaluationSummary = null;
      cachedFromBundle = false;
      cachedError = error;
      return {
        model: null,
        evaluationSummary: null,
        fromBundle: false,
        error,
        reloaded: true,
      };
    }
  }

  return { load };
}

function configuredConfirmationIdentityIds(config) {
  return new Set(
    Object.values(config.providers ?? {})
      .flatMap((provider) => provider?.confirmation_identities ?? [])
      .map((identity) => identity.identity_id)
      .filter(Boolean),
  );
}

function isCoreSignal(signal, observation, confirmationIds) {
  const { claim, provenance } = signal.data;
  if (
    provenance.source_role === "aggregator" ||
    (provenance.derivation && provenance.derivation !== "primary_statement")
  ) return false;
  if (confirmationIds.has(provenance.source_identity_id)) return true;
  return (
    CORE_SIGNAL_ROLES.has(provenance.source_role) &&
    claim.scope.vendor === "openai" &&
    CORE_PRODUCTS.has(claim.scope.product) &&
    CORE_PRODUCT_EVENTS.has(claim.event_type) &&
    CORE_PRODUCT_MENTION.test(observation?.data.content.text ?? "")
  );
}

export function evidenceTierForSignal(signal, observation, config) {
  if (signal.data.claim.impact) return "experience";
  if (signal.data.claim.competitive_context) return "competition";
  return isCoreSignal(signal, observation, configuredConfirmationIdentityIds(config))
    ? "core"
    : "other_context";
}

function evidencePreference(signal) {
  const provenance = signal.data.provenance;
  return [
    EVIDENCE_SOURCE_RANK.get(provenance.source_role) ?? 0,
    EVIDENCE_DERIVATION_RANK.get(provenance.derivation) ?? 0,
    Number.isFinite(Date.parse(provenance.source_published_at)) ? 1 : 0,
    signal.data.available_at,
    signal.created_at,
    signal.record_id,
  ];
}

function compareEvidencePreference(left, right) {
  const leftRank = evidencePreference(left);
  const rightRank = evidencePreference(right);
  for (let index = 0; index < leftRank.length; index += 1) {
    if (leftRank[index] > rightRank[index]) return 1;
    if (leftRank[index] < rightRank[index]) return -1;
  }
  return 0;
}

function uniqueEvidenceRoots(signals) {
  const selected = new Map();
  for (const signal of signals) {
    const key = signal.data.provenance.independence_group_id;
    const previous = selected.get(key);
    if (!previous || compareEvidencePreference(signal, previous) > 0) {
      selected.set(key, signal);
    }
  }
  return [...selected.values()];
}

function observationPublishedAt(observation) {
  const statusId = xStatusIdentity(observation?.data.canonical_url);
  if (statusId) {
    try {
      return timestampFromXSnowflake(statusId);
    } catch {
      // Fall through to stored timestamp.
    }
  }
  return observation?.data.published_at ?? null;
}

function evidenceDisplayTime(signal, observationsByRef) {
  const observation = observationsByRef.get(
    exactRecordKey(signal.data.observation_refs[0]),
  );
  return observationPublishedAt(observation) ??
    signal.data.provenance.source_published_at ??
    signal.data.available_at;
}

function sortEvidenceForDisplay(signals, observationsByRef) {
  return [...signals].sort((left, right) =>
    evidenceDisplayTime(right, observationsByRef)
      .localeCompare(evidenceDisplayTime(left, observationsByRef)) ||
    right.data.available_at.localeCompare(left.data.available_at) ||
    right.created_at.localeCompare(left.created_at) ||
    right.record_id.localeCompare(left.record_id)
  );
}

function sortEvidenceItems(items) {
  return [...items].sort((left, right) =>
    (right.source?.published_at ?? right.available_at)
      .localeCompare(left.source?.published_at ?? left.available_at) ||
    right.available_at.localeCompare(left.available_at) ||
    right.created_at.localeCompare(left.created_at) ||
    right.signal_ref.record_id.localeCompare(left.signal_ref.record_id)
  );
}

function quarantinedTimelinePayload(observation) {
  if (
    observation.data.content?.media_type !== RSSHUB_X_QUARANTINE_MEDIA_TYPE
  ) return null;
  try {
    const payload = JSON.parse(observation.data.content.text);
    return payload && typeof payload === "object" && !Array.isArray(payload)
      ? payload
      : null;
  } catch {
    return null;
  }
}

function timelineObservationText(observation) {
  if (observation.data.content?.media_type === "text/plain") {
    return String(observation.data.content.text ?? "").trim();
  }
  const payload = quarantinedTimelinePayload(observation);
  return typeof payload?.source_text === "string"
    ? payload.source_text.trim()
    : "";
}

function compareTimelineObservations(left, right) {
  const safeRelationRank = Number(
    left.data.content?.media_type !== RSSHUB_X_QUARANTINE_MEDIA_TYPE,
  ) - Number(
    right.data.content?.media_type !== RSSHUB_X_QUARANTINE_MEDIA_TYPE,
  );
  if (safeRelationRank !== 0) return safeRelationRank;
  const providerRank = (
    TIMELINE_PROVIDER_RANK.get(left.data.ingest_provider) ?? 0
  ) - (
    TIMELINE_PROVIDER_RANK.get(right.data.ingest_provider) ?? 0
  );
  if (providerRank !== 0) return providerRank;
  if (left.revision !== right.revision) return left.revision - right.revision;
  return String(left.data.fetched_at ?? left.created_at ?? "")
    .localeCompare(String(right.data.fetched_at ?? right.created_at ?? ""));
}

function compareTimelineSignals(left, right) {
  return left.created_at.localeCompare(right.created_at) ||
    left.revision - right.revision ||
    left.record_id.localeCompare(right.record_id);
}

function confirmationTimeline(observations, signals, config) {
  const confirmationIds = configuredConfirmationIdentityIds(config);
  const signalsByObservationRef = new Map();
  for (const signal of signals) {
    const reference = signal.data.observation_refs?.[0];
    if (!reference) continue;
    const key = exactRecordKey(reference);
    const previous = signalsByObservationRef.get(key);
    if (!previous || compareTimelineSignals(previous, signal) < 0) {
      signalsByObservationRef.set(key, signal);
    }
  }
  const observationsByStatus = new Map();
  for (const observation of observations) {
    const displayText = timelineObservationText(observation);
    if (
      !confirmationIds.has(observation.data.author?.identity_id) ||
      !displayText
    ) continue;
    const statusId = xStatusIdentity(
      observation.data.canonical_url ?? observation.data.provider_item_id,
    );
    if (!statusId) continue;
    const group = observationsByStatus.get(statusId) ?? [];
    group.push(observation);
    observationsByStatus.set(statusId, group);
  }
  return [...observationsByStatus.entries()]
    .map(([statusId, groupedObservations]) => {
      const selectedObservation = [...groupedObservations]
        .sort(compareTimelineObservations)
        .at(-1);
      const matchedSignal = groupedObservations
        .map((observation) =>
          signalsByObservationRef.get(exactRecordKey(observation))
        )
        .filter(Boolean)
        .sort(compareTimelineSignals)
        .at(-1) ?? null;
      const relevance = matchedSignal?.data.extraction?.relevance ?? null;
      const quarantine = quarantinedTimelinePayload(selectedObservation);
      const earliestFirstSeenAt = groupedObservations
        .map((observation) => observation.data.first_seen_at)
        .filter((value) =>
          typeof value === "string" && Number.isFinite(Date.parse(value))
        )
        .sort()
        .at(0) ?? selectedObservation.data.first_seen_at ?? null;
      return {
        observation_ref: {
          record_id: selectedObservation.record_id,
          revision: selectedObservation.revision,
        },
        status_id: statusId,
        canonical_url: selectedObservation.data.canonical_url,
        published_at: observationPublishedAt(selectedObservation),
        first_seen_at: earliestFirstSeenAt,
        fetched_at: selectedObservation.data.fetched_at ?? null,
        display_handle: selectedObservation.data.author.display_handle ?? null,
        text: timelineObservationText(selectedObservation),
        ingest_provider: selectedObservation.data.ingest_provider,
        matched_signal: Boolean(matchedSignal),
        reset_review_status:
          matchedSignal?.data.extraction?.reset_review?.decision ?? null,
        reset_review_reason:
          matchedSignal?.data.extraction?.reset_review?.reason ?? null,
        matched_signal_ref: matchedSignal
          ? { record_id: matchedSignal.record_id, revision: matchedSignal.revision }
          : null,
        event_type: matchedSignal?.data.claim?.event_type ?? null,
        relevance: relevance?.decision ?? (
          quarantine ? "pending_context" : "unclassified"
        ),
        relevance_reason:
          relevance?.reason_code ?? quarantine?.reason_code ?? null,
        quarantined_relation: Boolean(quarantine),
        forecast_feature_eligible:
          matchedSignal?.data.provenance?.feature_eligible !== false &&
          Boolean(matchedSignal),
      };
    })
    .sort((left, right) =>
      String(right.published_at ?? "").localeCompare(
        String(left.published_at ?? ""),
      ) || right.status_id.localeCompare(left.status_id)
    )
    .slice(0, 12);
}

function matchesImpactPolicy(episode, policy, expectedContractHash) {
  const parameters = episode.data.policy_parameters;
  return policy?.enabled === true &&
    episode.producer?.config_hash === expectedContractHash &&
    episode.data.policy_config_hash === expectedContractHash &&
    episode.data.policy_version === policy.version &&
    parameters?.cluster_gap_hours === policy.cluster_gap_hours &&
    parameters?.active_evidence_ttl_hours ===
      policy.active_evidence_ttl_hours &&
    parameters?.freshness_half_life_hours ===
      policy.freshness_half_life_hours;
}

function latestImpactEpisodes(episodes, policy, expectedContractHash) {
  return episodes
    .filter((episode) =>
      matchesImpactPolicy(episode, policy, expectedContractHash)
    )
    .sort((left, right) => {
      const pressureDifference =
        (Number.isFinite(Number(right.data.current_pressure))
          ? Number(right.data.current_pressure)
          : Number.NEGATIVE_INFINITY) -
        (Number.isFinite(Number(left.data.current_pressure))
          ? Number(left.data.current_pressure)
          : Number.NEGATIVE_INFINITY);
      if (pressureDifference !== 0) return pressureDifference;
      return String(right.data.last_independent_update_at ?? "")
        .localeCompare(String(left.data.last_independent_update_at ?? "")) ||
        right.revision - left.revision ||
        right.record_id.localeCompare(left.record_id);
    })
    .slice(0, 8)
    .map((episode) => ({
      episode_ref: {
        record_id: episode.record_id,
        revision: episode.revision,
      },
      state: episode.data.state,
      trend: episode.data.trend,
      category:
        episode.data.category ?? episode.data.current_impact?.category ?? null,
      as_of: episode.data.as_of,
      policy_version: episode.data.policy_version,
      policy_config_hash: episode.data.policy_config_hash,
      update_kind: episode.data.update_kind,
      current_pressure: episode.data.current_pressure,
      peak_pressure: episode.data.peak_pressure,
      pressure_components: episode.data.pressure_components,
      current_impact: episode.data.current_impact,
      first_observed_at: episode.data.first_observed_at,
      last_independent_update_at: episode.data.last_independent_update_at,
      evidence: episode.data.evidence,
    }));
}

function combinedEvidencePartition(forecastEvidence, pendingEvidence) {
  return {
    core: [...forecastEvidence.core, ...pendingEvidence.core],
    experience: [
      ...forecastEvidence.experience,
      ...pendingEvidence.experience,
    ],
    competition: [
      ...forecastEvidence.competition,
      ...pendingEvidence.competition,
    ],
    other_context: [
      ...forecastEvidence.other_context,
      ...pendingEvidence.other_context,
    ],
    items: sortEvidenceItems([
      ...forecastEvidence.items,
      ...pendingEvidence.items,
    ]),
  };
}

/**
 * Builds the recent evidence projection for published/serving-snapshot.json.
 * Note: removes the deprecated `community` compatibility group (v0.8.0 breaking cleanup).
 */
export async function buildRecentEvidenceProjection(
  store,
  config,
  {
    prediction = null,
    at = new Date(),
    signals: preloadedSignals = null,
    observations: preloadedObservations = null,
    impactEpisodes: preloadedImpactEpisodes = null,
  } = {},
) {
  const [signals, observations, impactEpisodes] = await Promise.all([
    preloadedSignals ?? store.all("normalized_signal", { latestOnly: false }),
    preloadedObservations ?? store.all("raw_observation", { latestOnly: false }),
    preloadedImpactEpisodes ?? (config.impact_tracking?.enabled === true
      ? store.all("impact_episode")
      : Promise.resolve([])),
  ]);
  const observationsByRef = new Map(
    observations.map((item) => [exactRecordKey(item), item]),
  );
  const expectedExtractor = extractorContract(config);
  const currentExtractorSignals = signals.filter((signal) =>
    matchesExtractorContract(signal, expectedExtractor)
  );
  const timeline = confirmationTimeline(
    observations,
    currentExtractorSignals,
    config,
  );
  const impactEpisodeContractHash = hashLabel(impactEpisodeContract(config));
  const currentImpactEpisodes = latestImpactEpisodes(
    impactEpisodes,
    config.impact_tracking,
    impactEpisodeContractHash,
  );
  const latestImpactAsOf = currentImpactEpisodes
    .map((episode) => episode.as_of)
    .filter(Boolean)
    .sort()
    .at(-1) ?? null;
  const materializedAt = at instanceof Date ? new Date(at) : new Date(at);
  if (!Number.isFinite(materializedAt.getTime())) {
    throw new TypeError("Invalid evidence projection time");
  }
  const knowledgeCutoff = prediction?.data.knowledge_cutoff ??
    materializedAt.toISOString();
  const cutoffMs = Date.parse(knowledgeCutoff);
  const current = sortEvidenceForDisplay(
    uniqueEvidenceRoots(
      selectCurrentRelevantSignals(
        currentExtractorSignals.filter((signal) =>
          Date.parse(signal.data.available_at) <= cutoffMs &&
          Date.parse(signal.created_at) <= cutoffMs,
        ),
      ),
    ),
    observationsByRef,
  );
  const pending = sortEvidenceForDisplay(
    uniqueEvidenceRoots(
      selectCurrentRelevantSignals(currentExtractorSignals).filter((signal) =>
        Date.parse(signal.data.available_at) > cutoffMs ||
        Date.parse(signal.created_at) > cutoffMs,
      ),
    ),
    observationsByRef,
  );
  const withTier = (items) =>
    items.map((signal) => {
      const observation = observationsByRef.get(
        exactRecordKey(signal.data.observation_refs[0]),
      );
      return {
        signal,
        tier: evidenceTierForSignal(signal, observation, config),
      };
    });
  const toItem = (signal, pendingNextForecast = false) => {
    const observation = observationsByRef.get(
      exactRecordKey(signal.data.observation_refs[0]),
    );
    const forecastFeatureEligible =
      signal.data.provenance.feature_eligible !== false;
    return {
      signal_ref: { record_id: signal.record_id, revision: signal.revision },
      available_at: signal.data.available_at,
      created_at: signal.created_at,
      known_at_forecast_cutoff: !pendingNextForecast,
      included_in_forecast: !pendingNextForecast && forecastFeatureEligible,
      pending_next_forecast: pendingNextForecast,
      event_type: signal.data.claim.event_type,
      phase: signal.data.claim.phase,
      scope: signal.data.claim.scope,
      impact: signal.data.claim.impact ?? null,
      competitive_context: signal.data.claim.competitive_context ?? null,
      category: evidenceTierForSignal(signal, observation, config),
      forecast_feature_eligible: forecastFeatureEligible,
      source_role: signal.data.provenance.source_role,
      source_identity_id: signal.data.provenance.source_identity_id,
      derivation: signal.data.provenance.derivation,
      independence_group_id: signal.data.provenance.independence_group_id,
      source: observation
        ? {
            canonical_url: observation.data.canonical_url,
            display_handle: observation.data.author.display_handle,
            text: observation.data.content.text,
            published_at: observationPublishedAt(observation),
            first_seen_at: observation.data.first_seen_at,
            ingest_provider: observation.data.ingest_provider,
          }
        : null,
    };
  };
  const partition = (tiered, pendingNextForecast) => {
    const byTier = (tier) =>
      tiered
        .filter((item) => item.tier === tier)
        .map((item) => item.signal)
        .slice(0, 6)
        .map((signal) => toItem(signal, pendingNextForecast));
    const core = byTier("core");
    const experience = byTier("experience");
    const competition = byTier("competition");
    const otherContext = byTier("other_context");
    return {
      core,
      experience,
      competition,
      other_context: otherContext,
      items: sortEvidenceItems([
        ...core,
        ...experience,
        ...competition,
        ...otherContext,
      ]),
    };
  };
  const forecast = partition(withTier(current), false);
  const pendingNextForecast = partition(withTier(pending), true);
  return {
    knowledge_cutoff: knowledgeCutoff,
    aligned_to_latest_prediction: Boolean(prediction),
    forecast,
    pending_next_forecast: pendingNextForecast,
    all: combinedEvidencePartition(forecast, pendingNextForecast),
    timeline,
    impact_episodes: currentImpactEpisodes,
    impact_tracking: {
      enabled: config.impact_tracking?.enabled === true,
      policy_version: config.impact_tracking?.version ?? null,
      contract_hash: impactEpisodeContractHash,
      latest_episode_as_of: latestImpactAsOf,
      episode_count: currentImpactEpisodes.length,
    },
  };
}

export function buildEvaluationResultView(
  evaluationSummary,
  config,
  activeModel,
  lineageContext = {},
) {
  if (!evaluationSummary) {
    return {
      evaluation: null,
      compatibility: null,
      invalidated: [],
      reporting_status: null,
      sample_gate: null,
      metric_availability: { brier_skill: false },
      reporting_view: null,
    };
  }
  const compatibility = assessOfflineEvaluationCompatibility(
    evaluationSummary,
    config,
    activeModel,
    lineageContext,
  );
  if (!compatibility.compatible) {
    return {
      evaluation: null,
      compatibility: null,
      invalidated: [{ name: "offline_walk_forward", ...compatibility }],
      reporting_status: null,
      sample_gate: null,
      metric_availability: { brier_skill: false },
      reporting_view: null,
    };
  }
  const sampleGate = assessEvaluationSampleGate(
    evaluationSummary.metrics ?? { evaluated_windows: 0, evaluated_events: 0 },
    config.model,
  );
  const mature = sampleGate.sample_threshold_passed &&
    evaluationSummary.gate?.passed === true;
  return {
    evaluation: evaluationSummary,
    compatibility,
    invalidated: [],
    reporting_status: mature ? "mature" : "preliminary",
    sample_gate: sampleGate,
    metric_availability: {
      brier_skill: Number.isFinite(evaluationSummary.metrics?.brier_skill),
    },
    reporting_view: null,
  };
}

export function buildEvaluationEventViewsFromRecords({
  outcomes,
  observations,
  signals,
  config,
  evaluationResult,
}) {
  const observationByRef = new Map(
    observations.map((item) => [exactRecordKey(item), item]),
  );
  const outcomeByRef = new Map(
    outcomes.map((item) => [exactRecordKey(item), item]),
  );
  const latestConfirmed = latestEligibleConfirmedOutcomes({
    outcomes,
    observations,
    signals,
    config,
  }).map((item) => item.outcome);

  const rowsFor = (reportingScope) => {
    const evaluation = evaluationResult?.evaluation;
    const scoredEvents = reportingScope
      ? evaluationResult?.reporting_view?.status === "available"
        ? evaluationResult.reporting_view.events
        : []
      : evaluation?.events ?? [];
    const evaluationByRef = new Map(
      scoredEvents.map((item) => [exactRecordKey(item.outcome_ref), item]),
    );
    const referencedOutcomes = scoredEvents
      .map((item) => outcomeByRef.get(exactRecordKey(item.outcome_ref)))
      .filter(Boolean);
    const selectedOutcomes = reportingScope
      ? referencedOutcomes
      : [
          ...new Map(
            [...referencedOutcomes, ...latestConfirmed].map((outcome) => [
              exactRecordKey(outcome),
              outcome,
            ]),
          ).values(),
        ];
    return [...selectedOutcomes]
      .sort((left, right) =>
        right.data.occurred_time_range.start.localeCompare(
          left.data.occurred_time_range.start,
        ),
      )
      .map((outcome) => ({
        ...confirmedOutcomeHistoryRow(outcome, observationByRef),
        evaluation: evaluationByRef.get(exactRecordKey(outcome)) ?? null,
      }));
  };

  return {
    all_history: rowsFor(false),
    reporting: rowsFor(true),
  };
}

function pipelineClock(now, clock) {
  const fixedNow = now === null || now === undefined ? null : new Date(now);
  if (fixedNow && Number.isNaN(fixedNow.getTime())) {
    throw new TypeError("Invalid fixed collector time");
  }
  return () => {
    const value = fixedNow ?? new Date(clock());
    if (Number.isNaN(value.getTime())) {
      throw new TypeError("Collector clock returned an invalid time");
    }
    return new Date(value);
  };
}

/**
 * Single Plane 2 collector round:
 * 1. Collect configured online sources (if collect=true)
 * 2. Extract, review, link, adjudicate canonical records (if process=true)
 * 3. Hot-load models/active-model.json & run <1ms in-memory 168-slot inference
 * 4. Atomically write published/serving-snapshot.json
 * 5. Project published/publication-events.jsonl & bounded published/forecast-inputs.jsonl
 * 6. Update state/collector-runtime.json heartbeat & run metrics
 */
export async function collectAndProject(store, config, {
  now = null,
  clock = () => new Date(),
  collect = true,
  process: shouldProcess = true,
  projectNotifications = true,
  providerInstances = {},
  modelLoader = null,
  publicationProjector = null,
  forecastInputProjector = null,
  assessPromotionGuard = assessLiveForecastPromotionGuard,
  s3Sync = null,
  s3Client = null,
  logger = console,
} = {}) {
  const currentTime = pipelineClock(now, clock);
  const startedAt = currentTime();
  const previousRuntime = (await store.readState("collector-runtime", null)) ?? {};
  const previousSnapshot = await store.readPublishedJson("serving-snapshot", null);

  await store.writeState("collector-runtime", {
    ...previousRuntime,
    pid: process.pid,
    heartbeat_at: startedAt.toISOString(),
    current_run_started_at: startedAt.toISOString(),
    last_run_started_at: startedAt.toISOString(),
  });

  const timing = {
    started_at: startedAt.toISOString(),
    collection_completed_at: null,
    processing_completed_at: null,
    knowledge_cutoff: null,
    horizon_start: null,
    forecast_issued_at: null,
    completed_at: null,
  };

  let collection = null;
  let processing = null;
  let coverageWaiting = null;
  let guardDecision = null;
  let forecast = null;
  let status = "completed";
  let runError = null;
  let modelReloaded = false;

  try {
    if (collect) {
      collection = await collectConfiguredProviders(store, config, {
        instances: providerInstances,
      });
      timing.collection_completed_at = currentTime().toISOString();
    }
    if (shouldProcess) {
      processing = await processRecords(store, config, { now: currentTime() });
      timing.processing_completed_at = currentTime().toISOString();
    }

    const s3SyncEnabled =
      s3Sync !== false && config.runtime?.s3_sync?.enabled === true;

    const knowledgeCutoff = currentTime();
    const horizonStart = ceilHour(knowledgeCutoff);
    timing.knowledge_cutoff = knowledgeCutoff.toISOString();
    timing.horizon_start = horizonStart.toISOString();

    const [
      signals,
      outcomes,
      observations,
      impactEpisodes,
      coverageRevisions,
      providerStates,
      publishedEvaluationSummary,
      loadedModel,
    ] = await Promise.all([
      store.all("normalized_signal", { latestOnly: false }),
      store.all("reset_outcome", { latestOnly: false }),
      store.all("raw_observation", { latestOnly: false }),
      config.impact_tracking?.enabled === true
        ? store.all("impact_episode")
        : Promise.resolve([]),
      verifiedCoverageAssertionRevisions(
        store,
        config.model.outcome_coverage_providers,
        { config },
      ),
      readProviderStateSnapshots(store, config),
      store.readPublishedJson("evaluation-summary", null),
      modelLoader
        ? modelLoader.load()
        : readActiveModelAndBundle(store)
            .then((loaded) => ({ ...loaded, error: null, reloaded: true }))
            .catch((error) => ({
              model: null,
              evaluationSummary: null,
              fromBundle: false,
              error,
              reloaded: false,
            })),
    ]);

    modelReloaded = loadedModel.reloaded === true;
    const activeModel = loadedModel.model;
    const activeModelError = loadedModel.error;
    const evaluationSummary = loadedModel.fromBundle
      ? loadedModel.evaluationSummary
      : publishedEvaluationSummary;
    const modelCompat = activeModelError
      ? { compatible: false, reason: activeModelError.message }
      : assessActiveModelCompatibility(activeModel, config);

    coverageWaiting = await configuredCoverageWaiting(
      store,
      config,
      collection,
      knowledgeCutoff,
    );
    const latestAssertions = latestCoverageByAssertionId(coverageRevisions);
    const adequateCoverage = normalizeCoverageIntervals(
      latestAssertions.filter((assertion) =>
        assertion.adequacy === "negative_label_eligible" &&
        assertion.revoked !== true
      ),
    );

    let prediction = previousSnapshot?.prediction ?? null;
    if (coverageWaiting && adequateCoverage.length === 0 && !activeModel) {
      status = "waiting_for_coverage";
    } else if (activeModel && modelCompat.compatible) {
      const generated = await generateInMemoryForecast(store, config, {
        model: activeModel,
        validationStatus: activeModel.validation_status ?? "validated",
        knowledgeCutoff,
        horizonStart,
        clock: currentTime,
        signals,
        outcomes,
        observations,
        coverageAssertionRecords: coverageRevisions,
        enforceGuard: config.model.live_forecast_promotion_guard?.enabled === true,
        assessGuard: assessPromotionGuard,
      });
      guardDecision = generated.guard_decision ?? null;
      if (generated.blocked || guardDecision?.passed === false) {
        status = "promotion_blocked";
      } else {
        forecast = generated;
        prediction = generated.prediction;
        timing.horizon_start = prediction.data.horizon.start;
        timing.forecast_issued_at = prediction.data.issued_at;
      }
    } else {
      status = "no_active_model";
    }

    const finishedAt = currentTime();
    timing.completed_at = finishedAt.toISOString();

    const runtimeState = {
      ...previousRuntime,
      pid: process.pid,
      heartbeat_at: finishedAt.toISOString(),
      current_run_started_at: null,
      last_run_started_at: startedAt.toISOString(),
      last_success_at: finishedAt.toISOString(),
      last_run_duration_ms: Math.max(0, finishedAt.getTime() - startedAt.getTime()),
      last_status: status,
      last_waiting: coverageWaiting,
      last_promotion_guard: guardDecision ?? previousRuntime.last_promotion_guard ?? null,
      last_prediction_id: prediction?.record_id ?? previousRuntime.last_prediction_id ?? null,
      last_model_version: activeModel?.model_version ?? null,
      last_model_artifact_hash: activeModel?.artifact_hash ?? null,
      last_collection: collection,
      last_timing: timing,
      last_error: null,
    };

    const readiness = await buildCollectorReadiness(store, config, {
      now: finishedAt,
      prediction,
      activeModel,
      activeModelError,
      evaluationSummary,
      runtimeState,
      providerStates,
      guardDecision,
      observations,
      signals,
      outcomes,
      assertions: latestAssertions,
      verifiedAssertions: coverageRevisions,
    });

    const outcomeProjection = projectLatestOutcomeEligibility({
      outcomes,
      observations,
      signals,
      config,
    });
    const historyResults = outcomeProjection
      .filter((item) => item.verification)
      .sort((left, right) =>
        right.outcome.data.occurred_time_range.start.localeCompare(
          left.outcome.data.occurred_time_range.start,
        ) ||
        right.outcome.data.known_at.localeCompare(left.outcome.data.known_at) ||
        left.outcome.record_id.localeCompare(right.outcome.record_id) ||
        right.outcome.revision - left.outcome.revision
      )
      .map(({ outcome, source, verification }) =>
        confirmedOutcomeHistoryRow(outcome, source, verification),
      );

    const evaluationResult = buildEvaluationResultView(
      evaluationSummary,
      config,
      activeModel,
      {
        currentOutcomes: outcomes,
        currentCoverageAssertions: latestAssertions,
      },
    );
    const evaluationEventViews = buildEvaluationEventViewsFromRecords({
      outcomes,
      observations,
      signals,
      config,
      evaluationResult,
    });
    const evidenceProjection = await buildRecentEvidenceProjection(store, config, {
      prediction,
      at: finishedAt,
      signals,
      observations,
      impactEpisodes,
    });

    const snapshotConfig = servingSnapshotConfig(config);
    const snapshot = {
      schema_version: SERVING_SNAPSHOT_SCHEMA_VERSION,
      config_hash: snapshotConfig.config_hash,
      serving_config_hash: snapshotConfig.serving_config_hash,
      config: snapshotConfig,
      materialized_at: finishedAt.toISOString(),
      active_model_artifact_hash:
        prediction?.data?.model?.artifact_hash ?? activeModel?.artifact_hash ?? null,
      runtime_watermark: runtimeWatermark(runtimeState),
      prediction_ref: predictionReference(prediction),
      prediction_hash: prediction ? hashLabel(prediction) : null,
      prediction,
      readiness,
      evaluation_result: evaluationResult,
      evaluation_event_views: evaluationEventViews,
      history_results: historyResults,
      evidence_projection: evidenceProjection,
      provider_states: providerStates,
      collector_runtime: completedRuntimeState(runtimeState),
    };

    await store.writePublishedJson("serving-snapshot", snapshot);
    await store.writeState("collector-runtime", runtimeState);

    let notificationResult = null;
    let forecastInputResult = null;
    if (projectNotifications) {
      const signalsByRef = new Map(
        signals.map((signal) => [exactRecordKey(signal), signal]),
      );
      const pubProjector = publicationProjector ?? createPublicationProjector({
        store,
        config,
        ledger: createPublicationLedger(store),
        loadOutcomes: async () => outcomeProjection,
        resolveSignal: (ref) => signalsByRef.get(exactRecordKey(ref)) ?? null,
      });
      const inputProjector = forecastInputProjector ?? createForecastInputProjector({
        store,
        config,
        stream: createForecastInputStream(store, {
          retainedInputs:
            config.runtime?.publication?.forecast_input_retention ?? 2016,
          clock: currentTime,
        }),
        loadOutcomes: async () => outcomeProjection,
      });
      notificationResult = await pubProjector.project({
        snapshot,
        emittedAt: finishedAt,
      });
      forecastInputResult = await inputProjector.project({
        snapshot,
        emittedAt: finishedAt,
      });
    }

    let finalResult = {
      status,
      collection,
      processing,
      forecast,
      promotion_guard: guardDecision,
      coverage_waiting: coverageWaiting,
      model_reloaded: modelReloaded,
      snapshot,
      notifications: notificationResult,
      forecast_input: forecastInputResult,
      runtime_state: runtimeState,
      timing,
      s3_sync: null,
    };

    // Run S3 sync strictly AFTER local inference, serving-snapshot write, and
    // notification projection so slow or failing S3 calls can never delay the
    // on-time forecast window or shift ceilHour across an hour boundary.
    // (The long-running daemon passes s3Sync: false and launches
    // runCollectorS3Sync as a single-flight background task.)
    if (s3SyncEnabled) {
      const s3Outcome = await runCollectorS3Sync(store, config, {
        ...(now !== null && now !== undefined ? { now } : {}),
        clock,
        outcomes,
        s3Client,
        assessPromotionGuard,
        logger,
        onModelActivated: async () =>
          collectAndProject(store, config, {
            ...(now !== null && now !== undefined ? { now } : {}),
            clock,
            collect: false,
            process: false,
            projectNotifications,
            modelLoader,
            publicationProjector,
            forecastInputProjector,
            assessPromotionGuard,
            s3Sync: false,
            logger,
          }),
      });
      if (s3Outcome?.reprojected) {
        finalResult = {
          ...s3Outcome.reprojected,
          collection,
          processing,
          model_reloaded: true,
        };
      }
      finalResult.s3_sync = s3Outcome
        ? {
            model_pull: s3Outcome.model_pull,
            dataset: s3Outcome.dataset,
            snapshot: s3Outcome.snapshot,
          }
        : null;
    }

    return finalResult;
  } catch (error) {
    runError = error;
    const failedAt = currentTime();
    timing.completed_at = failedAt.toISOString();
    const failedRuntime = {
      ...previousRuntime,
      pid: process.pid,
      heartbeat_at: failedAt.toISOString(),
      current_run_started_at: null,
      last_run_started_at: startedAt.toISOString(),
      last_failure_at: failedAt.toISOString(),
      last_run_duration_ms: Math.max(0, failedAt.getTime() - startedAt.getTime()),
      last_status: "error",
      last_error: error.message,
      last_timing: timing,
    };
    await store.writeState("collector-runtime", failedRuntime);
    // Preserve last-good serving snapshot prediction while surfacing live error state
    if (previousSnapshot) {
      const providerStates = await readProviderStateSnapshots(store, config).catch(
        () => previousSnapshot.provider_states ?? {},
      );
      await store.writePublishedJson("serving-snapshot", {
        ...previousSnapshot,
        provider_states: providerStates,
        collector_runtime: completedRuntimeState(failedRuntime),
        runtime_watermark: runtimeWatermark(failedRuntime),
      }).catch(() => {});
    }
    throw runError;
  }
}

/**
 * Runs one collector S3 sync pass:
 * 1. Check/pull <prefix>models/latest.tar.gz and invoke `onModelActivated` if a
 *    new bundle was promoted.
 * 2. Run interval/outcome-gated dataset export push and full snapshot backup.
 *
 * One-shot commands (`collector --once`, `cli.mjs collector-once`) await this
 * synchronously inside `collectAndProject`; the daemon scheduler launches it as
 * a single-flight background task so slow transfers never delay the 10-minute
 * local forecast cadence.
 */
export async function runCollectorS3Sync(store, config, {
  now = null,
  clock = () => new Date(),
  outcomes = null,
  s3Client = null,
  assessPromotionGuard = assessLiveForecastPromotionGuard,
  onModelActivated = null,
  logger = console,
} = {}) {
  if (config.runtime?.s3_sync?.enabled !== true) {
    return null;
  }
  const currentTime = pipelineClock(now, clock);

  let s3ModelPull = null;
  let reprojected = null;
  if (config.runtime?.s3_sync?.model_pull_enabled === true) {
    s3ModelPull = await syncS3ModelPull(store, config, {
      now: currentTime(),
      client: s3Client,
      logger,
      assessPromotionGuard,
    });
    if (
      s3ModelPull?.status === "published" &&
      typeof onModelActivated === "function"
    ) {
      try {
        reprojected = await onModelActivated(s3ModelPull);
      } catch (error) {
        logger?.warn?.(
          `[s3-sync] post-activation re-projection failed: ${error.message}`,
        );
      }
    }
  }

  const s3PostSync = await syncS3AfterCollectorRound(store, config, {
    now: currentTime(),
    outcomes,
    client: s3Client,
    logger,
  });

  return {
    model_pull: s3ModelPull,
    dataset: s3PostSync?.dataset ?? { status: "skipped" },
    snapshot: s3PostSync?.snapshot ?? { status: "skipped" },
    reprojected,
  };
}
