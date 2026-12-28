import { pendingResetReviewRanges } from "../semantic-assistance/reset-review.mjs";
import { addHours, floorHour, toUtcIso } from "../core/time.mjs";
import { normalizeCoverageIntervals } from "../pipeline/coverage.mjs";
import {
  featureVectorAt,
  featureVectorForPreparedTarget,
  featuresToArray,
  prepareAsOfFeatureContext,
} from "./features.mjs";
import { confirmationIdentityIds } from "../core/sources.mjs";
import { extractorContract } from "../core/extractor-contract.mjs";
import {
  buildOutcomeEligibilityContext,
  isEligibleConfirmedOutcome,
} from "../pipeline/outcomes.mjs";
import { hashLabel } from "../core/hash.mjs";
import {
  AS_OF_MODE,
  asOfModeForEvidence,
  assertAsOfMode,
  latestObservationsAsOf,
  latestOutcomesAsOf,
  latestSignalsAsOf,
  outcomeAvailableAt,
} from "./as-of.mjs";
import {
  COVERAGE_AS_OF_MODE,
  adequateCoverageAssertionsAsOf,
  coverageAssertionRevisions,
} from "./coverage-as-of.mjs";

function slotCovered(slotStart, slotEnd, intervals) {
  const start = Date.parse(slotStart);
  const end = Date.parse(slotEnd);
  return intervals.some((interval) => Date.parse(interval.start) <= start && Date.parse(interval.end) >= end);
}

function overlaps(slotStart, slotEnd, range) {
  return Date.parse(slotStart) < Date.parse(range.end) && Date.parse(slotEnd) > Date.parse(range.start);
}

function hourlySlotsOverlappingRange(range, minimumStart, maximumEnd) {
  const boundedStart = Math.max(Date.parse(range.start), minimumStart.getTime());
  const boundedEnd = Math.min(Date.parse(range.end), maximumEnd.getTime());
  if (!Number.isFinite(boundedStart) || !Number.isFinite(boundedEnd) || boundedStart >= boundedEnd) {
    return [];
  }
  const slots = [];
  let cursor = floorHour(new Date(boundedStart));
  while (cursor.getTime() < boundedEnd) {
    const end = addHours(cursor, 1);
    if (overlaps(cursor, end, range)) {
      slots.push({ start: toUtcIso(cursor), end: toUtcIso(end) });
    }
    cursor = end;
  }
  return slots;
}

export function intervalExposure(slotStart, slotEnd, range) {
  const start = Math.max(Date.parse(slotStart), Date.parse(range.start));
  const end = Math.min(Date.parse(slotEnd), Date.parse(range.end));
  const slotDuration = Date.parse(slotEnd) - Date.parse(slotStart);
  return slotDuration <= 0 ? 0 : Math.max(0, end - start) / slotDuration;
}

function confirmationSourceExclusions(outcome) {
  return {
    recordIds: new Set([
      outcome.record_id,
      ...(outcome.data.verification ?? []).map((entry) => entry.observation_ref.record_id),
    ]),
    independenceGroupIds: new Set(
      (outcome.data.verification ?? [])
        .map((entry) => entry.independence_group_id)
        .filter(Boolean),
    ),
  };
}

export async function buildTrainingExamples(store, config, {
  trainingCutoff = floorHour(new Date()),
  coverageIntervals = null,
  coverageAssertionRecords = null,
  asOfMode = null,
  coverageAsOfMode = null,
  minimumEventCount = 0,
  preloadedRecords = null,
  sharedRowCache = null,
} = {}) {
  const cutoff = new Date(trainingCutoff);
  if (Number.isNaN(cutoff.getTime())) {
    throw new TypeError("Invalid training cutoff");
  }
  const [signals, outcomes, observations] = preloadedRecords
    ? [
        preloadedRecords.signals,
        preloadedRecords.outcomes,
        preloadedRecords.observations,
      ]
    : await Promise.all([
        store.all("normalized_signal", { latestOnly: false }),
        store.all("reset_outcome", { latestOnly: false }),
        store.all("raw_observation", { latestOnly: false }),
      ]);
  if (!preloadedRecords) {
    Object.freeze(signals);
    Object.freeze(outcomes);
    Object.freeze(observations);
  }
  const evidenceAsOfMode = asOfModeForEvidence(
    observations,
    config.model.outcome_coverage_providers,
  );
  const resolvedAsOfMode = asOfMode ?? (
    evidenceAsOfMode === AS_OF_MODE.ARCHIVE_REPLAY
      ? evidenceAsOfMode
      : config.model.outcome_coverage_providers.length > 0 &&
          config.model.outcome_coverage_providers.every((provider) =>
            ["demo", "fixture"].includes(provider)
          )
        ? AS_OF_MODE.SYNTHETIC_REPLAY
        : AS_OF_MODE.LIVE
  );
  assertAsOfMode(resolvedAsOfMode);
  let featureCoverageAssertions = coverageAssertionRecords;
  if (featureCoverageAssertions === null && coverageIntervals === null) {
    featureCoverageAssertions = await coverageAssertionRevisions(
      store,
      config.model.outcome_coverage_providers,
      { config },
    );
  }
  const resolvedCoverageAsOfMode = coverageAsOfMode ?? (
    resolvedAsOfMode === AS_OF_MODE.ARCHIVE_REPLAY
      ? COVERAGE_AS_OF_MODE.ARCHIVE_REPLAY
      : config.model.outcome_coverage_providers.length > 0 &&
    config.model.outcome_coverage_providers.every((provider) =>
      ["demo", "fixture"].includes(provider)
    )
      ? COVERAGE_AS_OF_MODE.SYNTHETIC_REPLAY
      : COVERAGE_AS_OF_MODE.LIVE
  );
  const selectedCoverageAssertions = featureCoverageAssertions === null
    ? null
    : adequateCoverageAssertionsAsOf(
      featureCoverageAssertions,
      cutoff,
      config.model.outcome_coverage_providers,
      resolvedCoverageAsOfMode,
    );
  const coverage = selectedCoverageAssertions === null
    ? coverageIntervals
    : normalizeCoverageIntervals(selectedCoverageAssertions);
  if (coverage.length === 0) {
    throw new Error("No adequate outcome coverage intervals are recorded; refusing to invent negative labels");
  }
  const maximumStart = addHours(cutoff, -24 * config.model.maximum_training_days);
  const coveredSlots = [];
  for (const interval of coverage) {
    let cursor = floorHour(new Date(Math.max(Date.parse(interval.start), maximumStart.getTime())));
    const intervalEnd = new Date(Math.min(Date.parse(interval.end), cutoff.getTime()));
    while (addHours(cursor, 1) <= intervalEnd) {
      const end = addHours(cursor, 1);
      if (slotCovered(cursor, end, coverage)) {
        coveredSlots.push({ start: toUtcIso(cursor), end: toUtcIso(end) });
      }
      cursor = end;
    }
  }
  const uniqueSlots = [...new Map(coveredSlots.map((slot) => [slot.start, slot])).values()]
    .sort((left, right) => left.start.localeCompare(right.start));
  const extractor = extractorContract(config);
  const confirmationIds = confirmationIdentityIds(config);
  const asOfSignals = latestSignalsAsOf(signals, cutoff, resolvedAsOfMode);
  const pendingReviewRanges = pendingResetReviewRanges(asOfSignals, config);
  const currentObservations = latestObservationsAsOf(
    observations,
    cutoff,
    resolvedAsOfMode,
  );
  const outcomeEligibility = buildOutcomeEligibilityContext({
    observations: currentObservations,
    signals: asOfSignals,
    config,
  });
  const outcomeCandidates = latestOutcomesAsOf(
    outcomes,
    cutoff,
    resolvedAsOfMode,
  ).filter((outcome) =>
    outcome.data.status === "confirmed" &&
    outcome.data.occurred_time_range &&
    Date.parse(outcomeAvailableAt(outcome, resolvedAsOfMode)) <= cutoff.getTime() &&
    Date.parse(outcome.data.occurred_time_range.end) <= cutoff.getTime(),
  );
  const settledOutcomes = outcomeCandidates.filter((outcome) =>
    isEligibleConfirmedOutcome(outcome, {
      ...outcomeEligibility,
      confirmationIdentityIds: confirmationIds,
    }),
  );
  const ambiguousOutcomes = outcomeCandidates.filter((outcome) =>
    !settledOutcomes.includes(outcome),
  );
  const eventSlots = settledOutcomes.map((outcome) => ({
    outcome,
    matching: hourlySlotsOverlappingRange(
      outcome.data.occurred_time_range,
      maximumStart,
      cutoff,
    ),
  })).filter(({ matching }) => matching.length > 0);
  // Callers that gate on eventCount do not need hourly features for a rejected
  // dataset. Use the same causal outcomes and bounded slots as eventExamples.
  if (eventSlots.length < minimumEventCount) {
    return { eventCount: eventSlots.length };
  }
  const transitionSet = new Set();
  const addTs = (value) => {
    const ms = Date.parse(value);
    if (Number.isFinite(ms)) transitionSet.add(ms);
  };
  for (const r of signals) {
    addTs(r.created_at);
    addTs(r.data?.available_at);
    addTs(r.data?.claim?.asserted_time_range?.start);
    addTs(r.data?.claim?.asserted_time_range?.end);
    addTs(r.data?.provenance?.source_published_at);
    addTs(r.data?.provenance?.first_seen_at);
    addTs(r.data?.extraction?.reset_review?.completed_at);
    addTs(r.data?.extraction?.reset_review?.knowledge_cutoff);
  }
  for (const r of outcomes) {
    addTs(r.created_at);
    addTs(r.data?.available_at);
    addTs(r.data?.known_at);
    addTs(r.data?.replay_available_at);
    addTs(r.data?.occurred_time_range?.start);
    addTs(r.data?.occurred_time_range?.end);
  }
  for (const r of observations) {
    addTs(r.created_at);
    addTs(r.data?.fetched_at);
    addTs(r.data?.published_at);
    addTs(r.data?.first_seen_at);
    addTs(r.data?.availability_attestation?.available_at);
  }
  const transitions = [...transitionSet].sort((a, b) => a - b);
  let transitionIdx = 0;
  let cachedContext = null;
  const outcomeCoverageSet = new Set(config.model.outcome_coverage_providers);
  const useRowCache = Boolean(sharedRowCache && featureCoverageAssertions !== null);
  const baseRows = uniqueSlots.map((slot) => {
    if (useRowCache && sharedRowCache.baseRowsBySlot.has(slot.start)) {
      return { slot, row: sharedRowCache.baseRowsBySlot.get(slot.start) };
    }
    const slotMs = Date.parse(slot.start);
    let dirty = cachedContext === null;
    while (transitionIdx < transitions.length && transitions[transitionIdx] <= slotMs) {
      dirty = true;
      transitionIdx += 1;
    }
    if (dirty) {
      cachedContext = prepareAsOfFeatureContext({
        config,
        knowledgeCutoff: slot.start,
        signals,
        outcomes,
        observations,
        coverageIntervals: coverage,
        coverageAssertionRecords: featureCoverageAssertions,
        confirmationIdentityIds: confirmationIds,
        expectedExtractor: extractor,
        targetScope: config.target,
        authorityTimingPolicy: config.model.authority_timing,
        evidenceCarryoverPolicy: config.model.evidence_carryover,
        outcomeCoverageProviders: outcomeCoverageSet,
        asOfMode: resolvedAsOfMode,
        coverageAsOfMode: resolvedCoverageAsOfMode,
      });
    }
    const vector = featureVectorForPreparedTarget(cachedContext, slot.start);
    const row = featuresToArray(vector.features);
    if (useRowCache) {
      sharedRowCache.baseRowsBySlot.set(slot.start, row);
    }
    return { slot, row };
  });
  const coveredRowStarts = new Set(baseRows.map(({ slot }) => slot.start));
  const censoredRows = new Set();
  for (const outcome of ambiguousOutcomes) {
    for (const { slot } of baseRows) {
      if (overlaps(slot.start, slot.end, outcome.data.occurred_time_range)) {
        censoredRows.add(slot.start);
      }
    }
  }
  for (const range of pendingReviewRanges) {
    for (const { slot } of baseRows) {
      if (overlaps(slot.start, slot.end, range)) censoredRows.add(slot.start);
    }
  }
  const eventExamples = [];
  for (const { outcome, matching } of eventSlots) {
    matching.forEach((slot) => {
      if (coveredRowStarts.has(slot.start)) censoredRows.add(slot.start);
    });
    const exclusions = confirmationSourceExclusions(outcome);
    const eventKnowledgeCutoff = new Date(outcome.data.occurred_time_range.start);
    const eventRows = matching.map((slot) => {
      const eventCacheKey = `${outcome.record_id}@${outcome.revision}|${slot.start}`;
      let row;
      if (useRowCache && sharedRowCache.eventRowsByKey.has(eventCacheKey)) {
        row = sharedRowCache.eventRowsByKey.get(eventCacheKey);
      } else {
        const slotStart = new Date(slot.start);
        const vector = featureVectorAt({
          config,
          targetTime: slot.start,
          knowledgeCutoff: slotStart < eventKnowledgeCutoff ? slotStart : eventKnowledgeCutoff,
          signals,
          outcomes: outcomes.filter((candidate) => candidate.record_id !== outcome.record_id),
          observations,
          coverageIntervals: coverage,
          coverageAssertionRecords: featureCoverageAssertions,
          confirmationIdentityIds: confirmationIds,
          expectedExtractor: extractor,
          targetScope: config.target,
          authorityTimingPolicy: config.model.authority_timing,
          evidenceCarryoverPolicy: config.model.evidence_carryover,
          outcomeCoverageProviders: new Set(config.model.outcome_coverage_providers),
          excludedSourceRecordIds: exclusions.recordIds,
          excludedIndependenceGroupIds: exclusions.independenceGroupIds,
          asOfMode: resolvedAsOfMode,
          coverageAsOfMode: resolvedCoverageAsOfMode,
        });
        row = featuresToArray(vector.features);
        if (useRowCache) {
          sharedRowCache.eventRowsByKey.set(eventCacheKey, row);
        }
      }
      return {
        row,
        exposure: intervalExposure(slot.start, slot.end, outcome.data.occurred_time_range),
      };
    }).filter(({ exposure }) => exposure > 0);
    if (eventRows.length === 0) continue;
    eventExamples.push({
      type: "event_interval",
      rows: eventRows.map((entry) => entry.row),
      exposures: eventRows.map((entry) => entry.exposure),
      interval_assignment: "exposure_weighted_interval_censoring",
      outcome_ref: { record_id: outcome.record_id, revision: outcome.revision },
      interval: outcome.data.occurred_time_range,
    });
  }
  const negativeExamples = baseRows
    .filter(({ slot }) => !censoredRows.has(slot.start))
    .map(({ row, slot }) => ({ type: "negative", row, slot }));
  return {
    examples: [...negativeExamples, ...eventExamples],
    eventCount: eventExamples.length,
    eventExposureHours: eventExamples.reduce(
      (sum, example) => sum + example.exposures.reduce(
        (eventSum, exposure) => eventSum + exposure,
        0,
      ),
      0,
    ),
    negativeCount: negativeExamples.length,
    censoredSlotCount: censoredRows.size,
    ambiguousOutcomeCount: ambiguousOutcomes.length,
    outcomeSnapshot: outcomeCandidates
      .map((outcome) => ({
        record_id: outcome.record_id,
        revision: outcome.revision,
        data_hash: hashLabel(outcome.data),
      }))
      .sort((left, right) =>
        left.record_id.localeCompare(right.record_id) || left.revision - right.revision,
      ),
    coverage,
    coverageAssertionSnapshot: selectedCoverageAssertions ?? [],
    trainingCutoff: toUtcIso(cutoff),
    asOfMode: resolvedAsOfMode,
    coverageAsOfMode: resolvedCoverageAsOfMode,
  };
}
