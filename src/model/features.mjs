import { hashLabel } from "../core/hash.mjs";
import { recordRef } from "../core/records.mjs";
import {
  extractorContract,
  matchesExtractorContract,
} from "../core/extractor-contract.mjs";
import { addHours, ceilHour, clamp, toUtcIso } from "../core/time.mjs";
import {
  normalizeCoverageIntervals,
} from "../pipeline/coverage.mjs";
import { confirmationIdentityIds } from "../core/sources.mjs";
import { selectCurrentSignals } from "../pipeline/signal-selection.mjs";
import {
  buildOutcomeEligibilityContext,
  isEligibleConfirmedOutcome,
} from "../pipeline/outcomes.mjs";
import {
  AS_OF_MODE,
  latestObservationsAsOf,
  latestOutcomesAsOf,
  latestSignalsAsOf,
  outcomeAvailableAt,
  signalAvailableAt,
} from "./as-of.mjs";
import {
  COVERAGE_AS_OF_MODE,
  adequateCoverageAssertionsAsOf,
  coverageAssertionRevisions,
} from "./coverage-as-of.mjs";
import {
  isResetTimingSignal,
  isResetTimingSignalActiveAt,
} from "./signal-lifecycle.mjs";
import {
  isAuthorityTimingSupportSignal,
  matchesAuthorityTimingTarget,
} from "./authority-timing-eligibility.mjs";
import {
  DEFAULT_POST_OUTCOME_EVIDENCE_POLICY,
  postOutcomeEvidenceWeight,
} from "./evidence-epoch.mjs";

export const FEATURE_SNAPSHOT_PRODUCER_VERSION = "0.3.3";

export const FEATURE_NAMES = [
  "daily_sin_1",
  "daily_cos_1",
  "daily_sin_2",
  "daily_cos_2",
  "renewal_periodic_kernel",
  "asserted_time_overlap",
  "official_incident_decay",
  "competitor_model_release_decay",
];

const AUTHORITY_RANK = new Map([
  ["official", 5],
  ["product_lead", 4],
  ["product_team_member", 3],
  ["employee", 2],
  ["community", 1],
  ["aggregator", 0],
  ["unknown", 0],
]);

const DERIVATION_RANK = new Map([
  ["primary_statement", 3],
  ["independent_observation", 3],
  ["quotes", 1],
  ["repost", 1],
  ["reply", 1],
  ["summarizes", 1],
  ["unknown", 0],
]);

function exponentialDecay(hours, halfLife) {
  return hours < 0 ? 0 : 2 ** (-hours / halfLife);
}

function rangeMidpointMs(range) {
  return (Date.parse(range.start) + Date.parse(range.end)) / 2;
}

function rangeMidpoint(range) {
  return new Date(rangeMidpointMs(range));
}

function nthSundayOfMonth(year, monthIndex, n) {
  const firstDay = new Date(Date.UTC(year, monthIndex, 1)).getUTCDay();
  return 1 + ((7 - firstDay) % 7) + (n - 1) * 7;
}

// Fast pure-arithmetic America/Los_Angeles local hours (US DST rules, 2007+):
// PDT (UTC-7) from 2nd Sunday in March 10:00 UTC to 1st Sunday in Nov 09:00 UTC.
function pacificLocalHours(utcMs) {
  const year = new Date(utcMs).getUTCFullYear();
  const dstStartMs = Date.UTC(year, 2, nthSundayOfMonth(year, 2, 2), 10, 0, 0);
  const dstEndMs = Date.UTC(year, 10, nthSundayOfMonth(year, 10, 1), 9, 0, 0);
  const offsetHours = utcMs >= dstStartMs && utcMs < dstEndMs ? -7 : -8;
  const local = new Date(utcMs + offsetHours * 3_600_000);
  return local.getUTCHours() + local.getUTCMinutes() / 60;
}

function renewalPressure(targetHours, outcomeMidHours) {
  let count = 0;
  let lastHour = -Infinity;
  const intervals = [];
  for (let i = 0; i < outcomeMidHours.length; i += 1) {
    const h = outcomeMidHours[i];
    if (h >= targetHours) break;
    if (count > 0 && h > lastHour) intervals.push(h - lastHour);
    lastHour = h;
    count += 1;
  }
  if (count === 0) return 0;
  const age = targetHours - lastHour;
  if (age <= 0) return 0;
  let characteristic = 168;
  if (intervals.length > 0) {
    intervals.sort((a, b) => a - b);
    const mid = intervals.length >> 1;
    characteristic = intervals.length % 2 === 1
      ? intervals[mid]
      : 0.5 * (intervals[mid - 1] + intervals[mid]);
  }
  const period = Math.max(1, characteristic);
  return Math.exp(2 * (Math.cos((2 * Math.PI * age) / period) - 1));
}

function independentLatest(signals) {
  const latest = new Map();
  for (const signal of signals) {
    const key = signal.data.provenance.independence_group_id;
    const previous = latest.get(key);
    const a = AUTHORITY_RANK.get(signal.data.provenance.source_role) ?? 0;
    const d = DERIVATION_RANK.get(signal.data.provenance.derivation) ?? 0;
    const t = signal.data.available_at;
    if (!previous) {
      latest.set(key, { signal, a, d, t });
      continue;
    }
    if (a > previous.a || (a === previous.a && (d > previous.d || (d === previous.d && t > previous.t)))) {
      latest.set(key, { signal, a, d, t });
    }
  }
  return [...latest.values()].map((entry) => entry.signal);
}

function providerHealth(record, fallback) {
  if (!record) return fallback;
  try {
    return JSON.parse(record.data.content.text).ok === true ? 1 : 0;
  } catch {
    return 0;
  }
}

function providerHealthFromStates(
  providerStates,
  config,
  outcomeCoverageProviders,
  cutoffMs,
  fallback,
) {
  if (!providerStates || typeof providerStates !== "object") return fallback;
  const matching = [];
  for (const [stateName, state] of Object.entries(providerStates)) {
    if (!state || typeof state !== "object" || !state.last_health) continue;
    const providerId =
      state.provider ??
      config?.providers?.[stateName]?.provider_name ??
      stateName;
    if (outcomeCoverageProviders && !outcomeCoverageProviders.has(providerId)) {
      continue;
    }
    const observedMs = Date.parse(state.last_health.observed_at);
    if (!Number.isFinite(observedMs) || observedMs > cutoffMs) {
      continue;
    }
    matching.push({ health: state.last_health, observedMs });
  }
  if (matching.length === 0) return fallback;
  const latest = matching
    .sort((left, right) => left.observedMs - right.observedMs)
    .at(-1);
  return latest?.health?.ok === true ? 1 : 0;
}

function exactRefKey(ref) {
  return `${ref.record_id}@${ref.revision}`;
}

function matchesTargetScope(signal, targetScope) {
  return matchesAuthorityTimingTarget(signal, targetScope);
}

function usesExactAuthorityTimingPath(
  signal,
  observationsByExactRef,
  confirmationIdentities,
  targetScope,
  authorityTimingPolicy,
) {
  const observation = observationsByExactRef.get(
    exactRefKey(signal?.data?.observation_refs?.[0] ?? {}),
  );
  return isAuthorityTimingSupportSignal({
    signal,
    observation,
    policy: authorityTimingPolicy,
    confirmationIdentityIds: confirmationIdentities,
    targetScope,
  });
}

function isPrimaryStatement(signal) {
  return signal.data.provenance?.derivation === "primary_statement";
}

export function matchesExpectedExtractor(signal, expectedExtractor) {
  return matchesExtractorContract(signal, expectedExtractor);
}

function signalEventTime(signal, observationsByExactRef, observationsById) {
  for (const ref of signal.data.observation_refs ?? []) {
    const observation = observationsByExactRef.get(exactRefKey(ref)) ??
      observationsById.get(ref.record_id);
    if (observation?.data?.published_at) return new Date(observation.data.published_at);
  }
  const asserted = signal.data.claim.asserted_time_range;
  return asserted ? rangeMidpoint(asserted) : null;
}

export function prepareAsOfFeatureContext({
  config = null,
  knowledgeCutoff,
  signals,
  outcomes,
  observations,
  coverageIntervals = [],
  coverageAssertionRecords = null,
  confirmationIdentityIds = new Set(),
  expectedExtractor = null,
  targetScope = null,
  authorityTimingPolicy = null,
  evidenceCarryoverPolicy = DEFAULT_POST_OUTCOME_EVIDENCE_POLICY,
  outcomeCoverageProviders = null,
  providerStates = null,
  excludedSourceRecordIds = new Set(),
  excludedIndependenceGroupIds = new Set(),
  asOfMode = AS_OF_MODE.LIVE,
  coverageAsOfMode = COVERAGE_AS_OF_MODE.LIVE,
}) {
  const cutoff = toUtcIso(knowledgeCutoff);
  const cutoffMs = Date.parse(cutoff);
  const visibleCoverageIntervals = coverageAssertionRecords === null
    ? coverageIntervals
    : normalizeCoverageIntervals(adequateCoverageAssertionsAsOf(
      coverageAssertionRecords,
      cutoff,
      null,
      coverageAsOfMode,
    ));
  const asOfSignals = latestSignalsAsOf(signals, cutoff, asOfMode);
  const signalRecords = selectCurrentSignals(
    asOfSignals
      .filter((signal) => matchesExpectedExtractor(signal, expectedExtractor)),
  );
  const outcomeRecords = latestOutcomesAsOf(outcomes, cutoff, asOfMode);
  const observationRecords = latestObservationsAsOf(observations, cutoff, asOfMode);
  const observationsByExactRef = new Map(
    observationRecords.map((observation) => [exactRefKey(observation), observation]),
  );
  const observationsById = new Map(
    observationRecords.map((observation) => [observation.record_id, observation]),
  );
  const knownSignals = independentLatest(
    signalRecords.filter((signal) =>
      Date.parse(signalAvailableAt(signal, asOfMode)) <= cutoffMs &&
      !excludedIndependenceGroupIds.has(signal.data.provenance.independence_group_id) &&
      !(signal.data.observation_refs ?? []).some((ref) =>
        excludedSourceRecordIds.has(ref.record_id),
      ),
    ),
  );
  const outcomeEligibility = buildOutcomeEligibilityContext({
    observations: observationRecords,
    signals: asOfSignals,
    config,
  });
  outcomeEligibility.expectedExtractor = expectedExtractor;
  outcomeEligibility.target = targetScope;
  const knownOutcomes = outcomeRecords
    .filter((outcome) =>
      Date.parse(outcomeAvailableAt(outcome, asOfMode)) <= cutoffMs &&
      outcome.data.occurred_time_range &&
      !excludedSourceRecordIds.has(outcome.record_id) &&
      isEligibleConfirmedOutcome(outcome, {
        ...outcomeEligibility,
        confirmationIdentityIds,
      }),
    )
    .sort((a, b) => a.data.occurred_time_range.start.localeCompare(b.data.occurred_time_range.start));
  const sourceRecords = observationRecords.filter((observation) =>
    !excludedSourceRecordIds.has(observation.record_id),
  );
  const latestHealthRecord = sourceRecords
    .filter((record) =>
      record.data.content.media_type === "application/vnd.reset-provider-health+json" &&
      (!outcomeCoverageProviders || outcomeCoverageProviders.has(record.data.ingest_provider)),
    )
    .sort((left, right) => left.data.fetched_at.localeCompare(right.data.fetched_at))
    .at(-1);
  const coveringInterval = visibleCoverageIntervals.find((interval) =>
    Date.parse(interval.start) <= cutoffMs && Date.parse(interval.end) >= cutoffMs,
  );
  const latestCoverageEnd = visibleCoverageIntervals
    .map((interval) => Date.parse(interval.end))
    .filter((end) => end <= cutoffMs)
    .sort((left, right) => left - right)
    .at(-1);
  const delayHours = coveringInterval
    ? 0
    : latestCoverageEnd === undefined
      ? 168
      : Math.max(0, (cutoffMs - latestCoverageEnd) / (60 * 60 * 1000));
  const coverage = delayHours <= 2 ? 1 : delayHours <= 6 ? 0.8 : delayHours <= 24 ? 0.4 : 0.1;
  const stateHealth = asOfMode === AS_OF_MODE.LIVE
    ? providerHealthFromStates(
        providerStates,
        config,
        outcomeCoverageProviders,
        cutoffMs,
        coverage,
      )
    : coverage;
  const health = latestHealthRecord
    ? providerHealth(latestHealthRecord, stateHealth)
    : stateHealth;
  const outcomeMidHours = knownOutcomes.map(
    (outcome) => rangeMidpointMs(outcome.data.occurred_time_range) / 3_600_000,
  );
  const signalMeta = knownSignals.map((signal) => {
    const eventTime = signalEventTime(signal, observationsByExactRef, observationsById);
    const asserted = signal.data.claim.asserted_time_range;
    return {
      signal,
      eventTime,
      eventTimeMs: eventTime ? eventTime.getTime() : NaN,
      assertedStartMs: asserted ? Date.parse(asserted.start) : NaN,
      assertedEndMs: asserted ? Date.parse(asserted.end) : NaN,
      usesAuthorityTiming: usesExactAuthorityTimingPath(
        signal,
        observationsByExactRef,
        confirmationIdentityIds,
        targetScope,
        authorityTimingPolicy,
      ),
      matchesTarget: matchesTargetScope(signal, targetScope),
      isTimingSignal: isResetTimingSignal(signal),
    };
  });
  const visibilityKey = hashLabel({
    signals: knownSignals.map(exactRefKey).sort(),
    outcomes: knownOutcomes.map(exactRefKey).sort(),
    observations: observationRecords.map(exactRefKey).sort(),
  });
  return {
    cutoff,
    cutoffMs,
    knownSignals,
    signalMeta,
    knownOutcomes,
    outcomeMidHours,
    observationsByExactRef,
    observationsById,
    confirmationIdentityIds,
    targetScope,
    authorityTimingPolicy,
    evidenceCarryoverPolicy,
    latestHealthRecord,
    visibilityKey,
    dataQuality: {
      provider_coverage: coverage,
      max_delay_seconds: Math.round(Math.min(delayHours, 168) * 3600),
      outcome_sample_count: knownOutcomes.length,
      sample_sufficiency: Math.min(1, knownOutcomes.length / 20),
      out_of_distribution:
        knownOutcomes.length < 20 || delayHours > 6 || health < 0.5,
    },
  };
}

export function featureVectorForPreparedTarget(context, targetTime) {
  const target = new Date(targetTime);
  const targetMs = target.getTime();
  const targetEndMs = targetMs + 3_600_000;
  const targetHours = targetMs / 3_600_000;
  const {
    signalMeta,
    knownOutcomes,
    outcomeMidHours,
    confirmationIdentityIds,
    evidenceCarryoverPolicy,
    latestHealthRecord,
    dataQuality,
  } = context;
  let latestOutcome;
  for (let i = outcomeMidHours.length - 1; i >= 0; i -= 1) {
    if (outcomeMidHours[i] < targetHours) {
      latestOutcome = knownOutcomes[i];
      break;
    }
  }
  const activeResetTimingSignals = new Set();
  for (const entry of signalMeta) {
    if (
      entry.matchesTarget &&
      isResetTimingSignalActiveAt(entry.signal, {
        outcomes: knownOutcomes,
        targetTime: target,
      })
    ) {
      activeResetTimingSignals.add(entry.signal);
    }
  }
  const dailyAngle = (2 * Math.PI * pacificLocalHours(targetMs)) / 24;
  const incidentByGroup = new Map();
  const recentSignals = [];
  let competitorReleaseDecay = 0;
  let assertedTimeOverlap = 0;
  for (const entry of signalMeta) {
    const {
      signal,
      eventTime,
      eventTimeMs,
      assertedStartMs,
      assertedEndMs,
      usesAuthorityTiming,
      matchesTarget,
      isTimingSignal,
    } = entry;
    const claim = signal.data.claim;
    const hasEventTime = Number.isFinite(eventTimeMs);
    const age = hasEventTime ? (targetMs - eventTimeMs) / 3_600_000 : -1;
    let weight = 1;
    const isRecent = hasEventTime && age >= 0 && age <= 336;
    if (isRecent) {
      weight = postOutcomeEvidenceWeight({
        signal,
        eventTime,
        latestOutcome,
        policy: evidenceCarryoverPolicy,
      });
      recentSignals.push(signal);
      if (
        claim.stance === "supports" &&
        signal.data.provenance.source_role !== "aggregator" &&
        isPrimaryStatement(signal) &&
        claim.scope?.vendor !== "other" &&
        ["incident", "experience_issue"].includes(claim.event_type) &&
        claim.impact?.kind !== "recovery"
      ) {
        const isOfficial =
          confirmationIdentityIds.has(signal.data.provenance.source_identity_id) ||
          ["official", "product_lead", "product_team_member"].includes(
            signal.data.provenance.source_role,
          );
        const contribution = (isOfficial ? 1.0 : 0.5) * weight * exponentialDecay(age, 24);
        const groupId = signal.data.provenance.independence_group_id;
        if (contribution > (incidentByGroup.get(groupId) ?? 0)) {
          incidentByGroup.set(groupId, contribution);
        }
      }
      if (
        ["competitor_model_release", "competitor_limit_change"].includes(claim.event_type) &&
        ["direct", "adjacent"].includes(claim.competitive_context?.relevance) &&
        claim.competitive_context?.stage !== "rumor" &&
        claim.scope.vendor === "other"
      ) {
        const c = weight * exponentialDecay(age, 36);
        if (c > competitorReleaseDecay) competitorReleaseDecay = c;
      }
    }
    if (
      claim.stance === "supports" &&
      !["experience_issue", "experience_recovery", "incident", "capacity_restore"].includes(claim.event_type) &&
      matchesTarget &&
      !usesAuthorityTiming &&
      (!isTimingSignal || activeResetTimingSignals.has(signal)) &&
      Number.isFinite(assertedStartMs) &&
      assertedStartMs < targetEndMs &&
      assertedEndMs > targetMs
    ) {
      const authority = ["official", "product_lead", "product_team_member"].includes(
        signal.data.provenance.source_role,
      ) && isPrimaryStatement(signal) ? 1 : 0.35;
      const overlapWeight = hasEventTime
        ? (isRecent
          ? weight
          : postOutcomeEvidenceWeight({
              signal,
              eventTime,
              latestOutcome,
              policy: evidenceCarryoverPolicy,
            }))
        : 1;
      assertedTimeOverlap += authority * overlapWeight;
    }
  }
  let officialIncidentDecay = 0;
  for (const value of incidentByGroup.values()) officialIncidentDecay += value;
  const features = {
    daily_sin_1: Math.sin(dailyAngle),
    daily_cos_1: Math.cos(dailyAngle),
    daily_sin_2: Math.sin(2 * dailyAngle),
    daily_cos_2: Math.cos(2 * dailyAngle),
    renewal_periodic_kernel: renewalPressure(targetHours, outcomeMidHours),
    asserted_time_overlap: assertedTimeOverlap,
    official_incident_decay: officialIncidentDecay,
    competitor_model_release_decay: competitorReleaseDecay,
  };

  return {
    features,
    dataQuality: { ...dataQuality },
    sourceRecords: [...new Map([
      ...recentSignals,
      ...knownOutcomes,
      ...(latestHealthRecord ? [latestHealthRecord] : []),
    ].map((record) => [exactRefKey(record), record])).values()],
  };
}

export function featureVectorAt(options) {
  const context = prepareAsOfFeatureContext(options);
  return featureVectorForPreparedTarget(context, options.targetTime);
}

export function featuresToArray(features) {
  return FEATURE_NAMES.map((name) => Number(features[name] ?? 0));
}

/**
 * Pure in-memory 168-slot feature computation for online inference.
 * Never persists feature_snapshot records to disk.
 */
export async function buildInMemoryForecastFeatures(store, config, {
  knowledgeCutoff = new Date(),
  horizonStart = null,
  horizonHours = 168,
  signals: preloadedSignals = null,
  outcomes: preloadedOutcomes = null,
  observations: preloadedObservations = null,
  coverageAssertionRecords: preloadedCoverage = null,
  providerStates = null,
} = {}) {
  const extractor = extractorContract(config);
  const [
    signals,
    outcomes,
    observations,
    coverageAssertionRecords,
  ] = await Promise.all([
    preloadedSignals ?? store.all("normalized_signal", { latestOnly: false }),
    preloadedOutcomes ?? store.all("reset_outcome", { latestOnly: false }),
    preloadedObservations ?? store.all("raw_observation", { latestOnly: false }),
    preloadedCoverage ?? coverageAssertionRevisions(
      store,
      config.model.outcome_coverage_providers,
      { config },
    ),
  ]);
  const confirmationIds = confirmationIdentityIds(config);
  const cutoff = new Date(knowledgeCutoff);
  if (Number.isNaN(cutoff.getTime())) throw new TypeError("Invalid forecast knowledge cutoff");
  const firstTarget = horizonStart === null ? ceilHour(cutoff) : new Date(horizonStart);
  if (Number.isNaN(firstTarget.getTime())) throw new TypeError("Invalid forecast horizon start");
  if (firstTarget.getTime() < cutoff.getTime() || ceilHour(firstTarget).getTime() !== firstTarget.getTime()) {
    throw new RangeError("Forecast horizon start must be an hourly boundary at or after knowledge cutoff");
  }
  const selectedCoverageAssertions = adequateCoverageAssertionsAsOf(
    coverageAssertionRecords,
    cutoff,
    config.model.outcome_coverage_providers,
  );
  const coverageIntervals = normalizeCoverageIntervals(selectedCoverageAssertions);
  const context = prepareAsOfFeatureContext({
    config,
    knowledgeCutoff: cutoff,
    signals,
    outcomes,
    observations,
    coverageIntervals,
    coverageAssertionRecords,
    confirmationIdentityIds: confirmationIds,
    expectedExtractor: extractor,
    targetScope: config.target,
    authorityTimingPolicy: config.model.authority_timing,
    evidenceCarryoverPolicy: config.model.evidence_carryover,
    outcomeCoverageProviders: new Set(config.model.outcome_coverage_providers),
    providerStates,
  });
  const coverageAssertionRefs = selectedCoverageAssertions.map((assertion) => ({
    assertion_id: assertion.assertion_id,
    revision: assertion.revision,
  }));
  const slots = [];
  const allSourceRecordRefs = new Map();
  for (let index = 0; index < horizonHours; index += 1) {
    const targetStart = addHours(firstTarget, index);
    const targetEnd = addHours(targetStart, 1);
    const vector = featureVectorForPreparedTarget(context, targetStart);
    const row = featuresToArray(vector.features);
    const sourceRefs = vector.sourceRecords.map(recordRef);
    for (const ref of sourceRefs) {
      allSourceRecordRefs.set(exactRefKey(ref), ref);
    }
    slots.push({
      slot_index: index,
      target: {
        start: toUtcIso(targetStart),
        end: toUtcIso(targetEnd),
        base_slot: "PT1H",
        display_horizon: "PT4H",
      },
      features: vector.features,
      row,
      data_quality: vector.dataQuality,
      source_record_refs: sourceRefs,
      // Compatibility shape for live-forecast-guard
      data: {
        knowledge_cutoff: toUtcIso(cutoff),
        target: {
          start: toUtcIso(targetStart),
          end: toUtcIso(targetEnd),
          base_slot: "PT1H",
          display_horizon: "PT4H",
        },
        features: vector.features,
        data_quality: vector.dataQuality,
      },
    });
  }
  const featureVectorDigest = hashLabel({
    knowledge_cutoff: toUtcIso(cutoff),
    feature_schema_version: config.feature_schema_version,
    config_hash: config.config_hash,
    extractor_semantic_policy_hash: extractor.semantic_policy_hash,
    slots: slots.map((slot) => ({
      start: slot.target.start,
      end: slot.target.end,
      row: slot.row,
    })),
  });
  const featureSummary = {
    feature_schema_version: config.feature_schema_version,
    feature_vector_digest: featureVectorDigest,
    slot_count: slots.length,
    feature_count: FEATURE_NAMES.length,
    config_hash: config.config_hash,
    extractor_semantic_policy_hash: extractor.semantic_policy_hash,
    source_record_count: allSourceRecordRefs.size,
    coverage_assertion_refs: coverageAssertionRefs,
  };
  return {
    slots,
    context,
    featureSummary,
    sourceRecordRefs: [...allSourceRecordRefs.values()],
    signals,
    outcomes,
    observations,
  };
}

export function dataQualityScore(snapshot) {
  const quality = snapshot?.data?.data_quality ?? snapshot?.data_quality;
  return clamp(
    quality.provider_coverage * quality.sample_sufficiency,
    0,
    1,
  );
}
