import { randomUUID } from "node:crypto";
import fs from "node:fs/promises";
import path from "node:path";
import { pendingResetReviewRanges } from "../semantic-assistance/reset-review.mjs";
import { hashLabel } from "../core/hash.mjs";
import { recordRef } from "../core/records.mjs";
import { confirmationIdentityIds } from "../core/sources.mjs";
import { extractorContract } from "../core/extractor-contract.mjs";
import { addHours, clamp, floorHour, HOUR_MS, toUtcIso } from "../core/time.mjs";
import { UI_NOTIFICATION_HORIZON_HOURS } from "../core/calibration-contract.mjs";
import { normalizeCoverageIntervals } from "../pipeline/coverage.mjs";
import { selectCurrentSignals } from "../pipeline/signal-selection.mjs";
import {
  buildOutcomeEligibilityContext,
  isEligibleConfirmedOutcome,
} from "../pipeline/outcomes.mjs";
import {
  AS_OF_MODE,
  asOfModeForEvidence,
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
import {
  FEATURE_NAMES,
  featureVectorForPreparedTarget,
  featuresToArray,
  prepareAsOfFeatureContext,
} from "./features.mjs";
import {
  DEFAULT_AUTHORITY_TIMING_WITHIN_WINDOW_BASELINE_POWER,
  latestRecurrenceAnchorAsOf,
  prepareVisibleAuthorityEvidence,
  selectAuthorityTimingSignalAsOf,
} from "./authority-timing.mjs";
import {
  postOutcomeRefractoryMultiplier,
} from "./post-outcome-refractory.mjs";
import {
  COEFFICIENT_PRIOR_POLICY_VERSION,
} from "./logistic-hazard.mjs";
import {
  calibratorPolicy,
  evaluationContractHash,
  modelContractHash,
  trainingAlgorithmSignature,
} from "./contract.mjs";
import { buildTrainingExamples } from "./training.mjs";
import {
  assessFoldCoverage,
  causalWindowLabel,
  evaluationEvidenceMode,
  foldSourceExclusionsAtAnchor,
} from "./evaluation.mjs";

export const TRAINING_BUNDLE_SCHEMA_VERSION = "training-bundle/1";
export const TRAINING_DATASET_SCHEMA_VERSION = "training-dataset/1";
export const WALK_FORWARD_FOLDS_SCHEMA_VERSION = "walk-forward-folds/1";

function overlaps(start, end, range) {
  return Date.parse(start) < Date.parse(range.end) &&
    Date.parse(end) > Date.parse(range.start);
}

function coveredByNormalizedIntervals(start, end, intervals) {
  let cursor = Date.parse(start);
  const endMs = Date.parse(end);
  for (const interval of intervals) {
    const intervalStart = Date.parse(interval.start);
    const intervalEnd = Date.parse(interval.end);
    if (intervalEnd <= cursor) continue;
    if (intervalStart > cursor) return false;
    cursor = Math.max(cursor, intervalEnd);
    if (cursor >= endMs) return true;
  }
  return false;
}

function exactRef(record) {
  return { record_id: record.record_id, revision: record.revision };
}

function authorityAllocationOffsets(signal, anchor) {
  if (!signal?.data?.claim?.asserted_time_range) return null;
  const anchorMs = Date.parse(anchor);
  const rangeStart = Math.max(
    anchorMs,
    Date.parse(signal.data.claim.asserted_time_range.start),
  );
  const rangeEnd = Date.parse(signal.data.claim.asserted_time_range.end);
  if (!(rangeEnd > rangeStart)) return null;
  const startOffset = Math.max(
    0,
    Math.floor((rangeStart - anchorMs) / HOUR_MS),
  );
  const endOffset = Math.ceil((rangeEnd - anchorMs) / HOUR_MS);
  return endOffset > startOffset ? { startOffset, endOffset } : null;
}

function classifyCalibrationWindow({
  anchor,
  horizonHours,
  evaluationCutoff,
  outcomes,
  ambiguousOutcomes,
  pendingReviewRanges,
  coverageIntervals,
}) {
  const start = toUtcIso(anchor);
  const end = toUtcIso(addHours(anchor, horizonHours));
  if (Date.parse(end) > Date.parse(evaluationCutoff)) {
    return { status: "immature", start, end, outcomeRefs: [] };
  }
  if (pendingReviewRanges.some((range) => overlaps(start, end, range))) {
    return { status: "censored_pending_review", start, end, outcomeRefs: [] };
  }
  const allCandidates = [...outcomes, ...ambiguousOutcomes];
  if (allCandidates.some((outcome) => {
    const range = outcome.data.occurred_time_range;
    return Date.parse(range.start) <= Date.parse(start) &&
      Date.parse(start) < Date.parse(range.end);
  })) {
    return { status: "censored_anchor_inside_outcome", start, end, outcomeRefs: [] };
  }
  if (ambiguousOutcomes.some((outcome) =>
    overlaps(start, end, outcome.data.occurred_time_range)
  )) {
    return { status: "censored_ambiguous_outcome", start, end, outcomeRefs: [] };
  }
  const matching = outcomes.filter((outcome) => {
    const range = outcome.data.occurred_time_range;
    return Date.parse(start) < Date.parse(range.start) &&
      overlaps(start, end, range);
  });
  if (matching.length > 0) {
    return {
      status: "positive",
      start,
      end,
      outcomeRefs: matching.map(exactRef),
    };
  }
  if (!coveredByNormalizedIntervals(start, end, coverageIntervals)) {
    return { status: "censored_incomplete_coverage", start, end, outcomeRefs: [] };
  }
  return { status: "negative", start, end, outcomeRefs: [] };
}

function computeRefractoryMultipliersForSlots({
  anchor,
  startOffset,
  count,
  policy,
  recurrenceAnchorEndMs,
}) {
  if (!policy?.enabled || recurrenceAnchorEndMs === null) return null;
  const anchorMs = Date.parse(anchor);
  const multipliers = new Array(count);
  let anyActive = false;
  for (let i = 0; i < count; i += 1) {
    const slotStartMs = anchorMs + (startOffset + i) * HOUR_MS;
    const m = postOutcomeRefractoryMultiplier(
      policy,
      (slotStartMs - recurrenceAnchorEndMs) / HOUR_MS,
    );
    multipliers[i] = m;
    if (m < 1 - 1e-12) anyActive = true;
  }
  return anyActive ? multipliers : null;
}

function createRowPool() {
  const rows = [];
  const rowIndexByKey = new Map();
  const contextTargetCache = new Map();

  function internRow(row) {
    const key = row.map((v) => Object.is(v, -0) ? "0" : String(v)).join(",");
    const existing = rowIndexByKey.get(key);
    if (existing !== undefined) return existing;
    const idx = rows.length;
    rows.push(row);
    rowIndexByKey.set(key, idx);
    return idx;
  }

  function internForContextTarget(context, targetDate) {
    const targetIso = toUtcIso(targetDate);
    const cacheKey = `${context.visibilityKey}|${targetIso}`;
    const cached = contextTargetCache.get(cacheKey);
    if (cached !== undefined) return cached;
    const vector = featureVectorForPreparedTarget(context, targetDate);
    const idx = internRow(featuresToArray(vector.features));
    contextTargetCache.set(cacheKey, idx);
    return idx;
  }

  return {
    rows,
    internRow,
    internForContextTarget,
  };
}

async function writeJsonAtomic(filePath, value) {
  await fs.mkdir(path.dirname(filePath), { recursive: true });
  const tempPath = `${filePath}.tmp.${process.pid}.${randomUUID()}`;
  await fs.writeFile(tempPath, `${JSON.stringify(value, null, 2)}\n`, "utf8");
  await fs.rename(tempPath, filePath);
}

/**
 * Exports a completely self-contained, compute-agnostic training-bundle/1
 * directory from canonical records. Performs zero writes to `store`.
 */
export async function exportTrainingBundle(store, config, {
  outputDir,
  now = new Date(),
  minimumTrainingDays = 14,
  calibrationHorizons = UI_NOTIFICATION_HORIZON_HOURS,
} = {}) {
  if (!outputDir || typeof outputDir !== "string") {
    throw new TypeError("exportTrainingBundle requires outputDir");
  }
  const exportedAt = new Date(now);
  if (Number.isNaN(exportedAt.getTime())) {
    throw new TypeError("Invalid export timestamp");
  }
  const trainingCutoff = exportedAt;
  const cutoff = floorHour(exportedAt);
  const normalizedHorizons = [
    ...new Set(calibrationHorizons.map((h) => Number(h))),
  ].sort((left, right) => left - right);
  const maxCalibrationHorizon = Math.max(4, ...normalizedHorizons);

  const [signals, outcomes, observations, assertions] = await Promise.all([
    store.all("normalized_signal", { latestOnly: false }),
    store.all("reset_outcome", { latestOnly: false }),
    store.all("raw_observation", { latestOnly: false }),
    coverageAssertionRevisions(
      store,
      config.model.outcome_coverage_providers,
      { config },
    ),
  ]);
  Object.freeze(signals);
  Object.freeze(outcomes);
  Object.freeze(observations);

  const evidenceMode = evaluationEvidenceMode(
    observations,
    config.model.outcome_coverage_providers,
  );
  const asOfMode = evidenceMode === "synthetic_replay"
    ? AS_OF_MODE.SYNTHETIC_REPLAY
    : asOfModeForEvidence(observations, config.model.outcome_coverage_providers);
  const coverageAsOfMode = evidenceMode === "synthetic_replay"
    ? COVERAGE_AS_OF_MODE.SYNTHETIC_REPLAY
    : evidenceMode === "archive_replay"
      ? COVERAGE_AS_OF_MODE.ARCHIVE_REPLAY
      : COVERAGE_AS_OF_MODE.LIVE;

  const preloadedRecords = { signals, outcomes, observations };
  const sharedRowCache = {
    baseRowsBySlot: new Map(),
    eventRowsByKey: new Map(),
  };
  const fullTrain = await buildTrainingExamples(store, config, {
    trainingCutoff,
    coverageAssertionRecords: assertions,
    asOfMode,
    coverageAsOfMode,
    minimumEventCount: 0,
    preloadedRecords,
    sharedRowCache,
  });

  const negativeExamples = [];
  const eventIntervals = [];
  for (const example of fullTrain.examples ?? []) {
    if (example.type === "negative") {
      negativeExamples.push({
        slot: example.slot,
        row: example.row,
      });
    } else if (example.type === "event_interval") {
      eventIntervals.push({
        outcome_ref: example.outcome_ref,
        interval: example.interval,
        rows: example.rows,
        exposures: example.exposures,
      });
    }
  }

  const extractor = extractorContract(config);
  const confirmationIds = confirmationIdentityIds(config);
  const evaluationCoverageAssertions = adequateCoverageAssertionsAsOf(
    assertions,
    cutoff,
    config.model.outcome_coverage_providers,
    coverageAsOfMode,
  );
  const coverage = normalizeCoverageIntervals(evaluationCoverageAssertions);

  const asOfSignals = latestSignalsAsOf(signals, cutoff, asOfMode);
  const currentSignals = selectCurrentSignals(asOfSignals);
  const pendingReviewRanges = pendingResetReviewRanges(asOfSignals, config);
  const currentObservations = latestObservationsAsOf(
    observations,
    cutoff,
    asOfMode,
  );
  const outcomeEligibility = buildOutcomeEligibilityContext({
    observations: currentObservations,
    signals: asOfSignals,
    config,
  });
  const outcomeCandidates = latestOutcomesAsOf(
    outcomes,
    cutoff,
    asOfMode,
  ).filter((outcome) =>
    outcome.data.status === "confirmed" &&
    outcome.data.occurred_time_range &&
    Date.parse(outcomeAvailableAt(outcome, asOfMode)) <= cutoff.getTime(),
  );
  const evaluationOutcomes = outcomeCandidates.filter((outcome) =>
    isEligibleConfirmedOutcome(outcome, {
      ...outcomeEligibility,
      confirmationIdentityIds: confirmationIds,
    }),
  );
  const ambiguousOutcomes = outcomeCandidates.filter((outcome) =>
    !evaluationOutcomes.includes(outcome),
  );

  // Build walk-forward folds with deduplicated row pool and pre-extracted
  // refractory + authority timing conditioning metadata + 28-horizon labels.
  const rowPool = createRowPool();
  const folds = [];
  const rejectedFolds = [];
  const foldDispositions = [];
  const outcomeCoverageProvidersSet = new Set(config.model.outcome_coverage_providers);
  const baselinePower =
    config.model.authority_timing?.within_window_baseline_power ??
    DEFAULT_AUTHORITY_TIMING_WITHIN_WINDOW_BASELINE_POWER;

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
    addTs(outcomeAvailableAt(r, asOfMode));
  }
  for (const r of observations) {
    addTs(r.created_at);
    addTs(r.data?.fetched_at);
    addTs(r.data?.published_at);
    addTs(r.data?.first_seen_at);
    addTs(r.data?.availability_attestation?.available_at);
  }
  for (const a of assertions) {
    addTs(a.asserted_at);
    addTs(a.created_at);
    addTs(a.start);
    addTs(a.end);
    addTs(a.data?.asserted_at);
    addTs(a.data?.available_at);
  }
  const transitions = [...transitionSet].sort((left, right) => left - right);
  const needRefractoryAnchor = Boolean(config.model.post_outcome_refractory?.enabled);
  const needAuthoritySignal = config.model.authority_timing?.enabled === true;

  if (coverage.length > 0) {
    const coverageStart = new Date(
      Math.min(...coverage.map((interval) => Date.parse(interval.start))),
    );
    const coverageEnd = new Date(Math.min(
      cutoff.getTime(),
      Math.max(...coverage.map((interval) => Date.parse(interval.end))),
    ));
    let origin = addHours(floorHour(coverageStart), minimumTrainingDays * 24);
    let burnInReached = false;

    const rejectFold = (foldOrigin, testEnd, reason, details = {}) => {
      const diagnosticHash = hashLabel({ reason, ...details });
      const rejection = {
        origin: toUtcIso(foldOrigin),
        end: toUtcIso(testEnd),
        reason,
        diagnostic_hash: diagnosticHash,
        ...details,
      };
      rejectedFolds.push(rejection);
      foldDispositions.push({
        origin: rejection.origin,
        end: rejection.end,
        status: "rejected",
        reason,
        diagnostic_hash: diagnosticHash,
      });
    };

    while (addHours(origin, 168) <= coverageEnd) {
      const testEnd = addHours(origin, 168);
      const foldCoverage = assessFoldCoverage(origin, testEnd, coverage);
      const causalTrainingCoverage = adequateCoverageAssertionsAsOf(
        assertions,
        origin,
        config.model.outcome_coverage_providers,
        coverageAsOfMode,
      );
      if (causalTrainingCoverage.length === 0) {
        origin = addHours(origin, 168);
        continue;
      }
      let training;
      try {
        training = await buildTrainingExamples(store, config, {
          trainingCutoff: origin,
          coverageIntervals: coverage,
          coverageAssertionRecords: assertions,
          asOfMode,
          coverageAsOfMode,
          minimumEventCount: config.model.minimum_outcomes,
          preloadedRecords,
          sharedRowCache,
        });
      } catch (error) {
        if (burnInReached) {
          rejectFold(origin, testEnd, "training_example_build_failed", {
            error_name: error?.name ?? "Error",
            error_message_hash: hashLabel(String(error?.message ?? error)),
          });
        }
        origin = addHours(origin, 168);
        continue;
      }
      if (training.eventCount < config.model.minimum_outcomes) {
        if (burnInReached) {
          rejectFold(origin, testEnd, "post_burn_in_insufficient_outcomes", {
            training_event_count: training.eventCount,
            minimum_outcomes: config.model.minimum_outcomes,
          });
        }
        origin = addHours(origin, 168);
        continue;
      }
      burnInReached = true;
      if (!foldCoverage.eligible) {
        rejectFold(origin, testEnd, "incomplete_fold_coverage", {
          required_anchor_count: foldCoverage.requiredAnchorCount,
          covered_anchor_count: foldCoverage.coveredAnchorCount,
          coverage_fraction: foldCoverage.coverageFraction,
        });
        origin = addHours(origin, 168);
        continue;
      }

      const foldEvents = evaluationOutcomes.filter((outcome) => {
        const eventStart = Date.parse(outcome.data.occurred_time_range.start);
        return origin.getTime() <= eventStart && eventStart < testEnd.getTime();
      });
      const foldAmbiguousOutcomes = ambiguousOutcomes.filter((outcome) =>
        overlaps(origin, testEnd, outcome.data.occurred_time_range),
      );

      const anchors = [];
      let scorable4hCount = 0;
      let transitionIdx = 0;
      let cachedAnchorState = null;
      let prevExclusionKey = null;
      for (const anchor of foldCoverage.coveredAnchors) {
        const windowEnd4h = addHours(anchor, 4);
        const label4h = causalWindowLabel(
          anchor,
          windowEnd4h,
          evaluationOutcomes,
          ambiguousOutcomes,
          pendingReviewRanges,
        );
        const calibrationLabels = {};
        let hasAnyCalibrationLabel = false;
        for (const h of normalizedHorizons) {
          const classified = classifyCalibrationWindow({
            anchor,
            horizonHours: h,
            evaluationCutoff: cutoff,
            outcomes: evaluationOutcomes,
            ambiguousOutcomes,
            pendingReviewRanges,
            coverageIntervals: coverage,
          });
          if (classified.status === "positive" || classified.status === "negative") {
            hasAnyCalibrationLabel = true;
            calibrationLabels[String(h)] = {
              label: classified.status === "positive" ? 1 : 0,
              outcome_refs: classified.outcomeRefs,
            };
          }
        }
        if (label4h === null && !hasAnyCalibrationLabel) continue;
        if (label4h !== null) scorable4hCount += 1;

        const exclusions = foldSourceExclusionsAtAnchor(
          foldEvents,
          anchor,
          asOfMode,
        );
        const anchorMs = anchor.getTime();
        const exclusionKey = `${[...exclusions.recordIds].sort().join(",")}|${[...exclusions.independenceGroupIds].sort().join(",")}`;
        let dirty = cachedAnchorState === null || exclusionKey !== prevExclusionKey;
        while (transitionIdx < transitions.length && transitions[transitionIdx] <= anchorMs) {
          dirty = true;
          transitionIdx += 1;
        }
        if (dirty) {
          const context = prepareAsOfFeatureContext({
            config,
            knowledgeCutoff: anchor,
            signals,
            outcomes,
            observations,
            coverageIntervals: coverage,
            coverageAssertionRecords: assertions,
            confirmationIdentityIds: confirmationIds,
            expectedExtractor: extractor,
            targetScope: config.target,
            authorityTimingPolicy: config.model.authority_timing,
            evidenceCarryoverPolicy: config.model.evidence_carryover,
            outcomeCoverageProviders: outcomeCoverageProvidersSet,
            excludedSourceRecordIds: exclusions.recordIds,
            excludedIndependenceGroupIds: exclusions.independenceGroupIds,
            asOfMode,
            coverageAsOfMode,
          });
          const visible = (needRefractoryAnchor || needAuthoritySignal)
            ? prepareVisibleAuthorityEvidence({
                signals,
                observations,
                outcomes,
                config,
                knowledgeCutoff: anchor,
                asOfMode,
              })
            : null;
          cachedAnchorState = { context, visible };
          prevExclusionKey = exclusionKey;
        }
        const { context, visible } = cachedAnchorState;

        // Build slot feature row indices for up to maxCalibrationHorizon (168h)
        // when any horizon > 4 is labeled, or 4 slots otherwise.
        const maxNeededHorizon = Object.keys(calibrationLabels).length > 0
          ? Math.max(4, ...Object.keys(calibrationLabels).map(Number))
          : 4;
        const slotCount = Math.min(maxCalibrationHorizon, maxNeededHorizon);
        const slotRowIndices = new Array(slotCount);
        for (let offset = 0; offset < slotCount; offset += 1) {
          slotRowIndices[offset] = rowPool.internForContextTarget(
            context,
            addHours(anchor, offset),
          );
        }

        const recurrenceAnchor = needRefractoryAnchor
          ? latestRecurrenceAnchorAsOf({
              signals,
              observations,
              outcomes,
              config,
              knowledgeCutoff: anchor,
              asOfMode,
              excludedSourceRecordIds: exclusions.recordIds,
              excludedIndependenceGroupIds: exclusions.independenceGroupIds,
              visible,
            })
          : null;
        const recurrenceAnchorEndMs = recurrenceAnchor
          ? Date.parse(recurrenceAnchor.occurred_time_range.end)
          : null;
        const refractoryMultipliers = computeRefractoryMultipliersForSlots({
          anchor,
          startOffset: 0,
          count: slotCount,
          policy: config.model.post_outcome_refractory,
          recurrenceAnchorEndMs,
        });

        const authoritySignal = needAuthoritySignal
          ? selectAuthorityTimingSignalAsOf({
              signals,
              observations,
              outcomes,
              config,
              knowledgeCutoff: anchor,
              horizonStart: anchor,
              asOfMode,
              excludedSourceRecordIds: exclusions.recordIds,
              excludedIndependenceGroupIds: exclusions.independenceGroupIds,
              visible,
            })
          : null;
        let authorityTiming = null;
        if (authoritySignal) {
          const offsets = authorityAllocationOffsets(authoritySignal, anchor);
          let allocationRowIndices = null;
          let allocationRefractoryMultipliers = null;
          if (offsets) {
            const allocCount = offsets.endOffset - offsets.startOffset;
            allocationRowIndices = new Array(allocCount);
            for (let i = 0; i < allocCount; i += 1) {
              allocationRowIndices[i] = rowPool.internForContextTarget(
                context,
                addHours(anchor, offsets.startOffset + i),
              );
            }
            allocationRefractoryMultipliers = computeRefractoryMultipliersForSlots({
              anchor,
              startOffset: offsets.startOffset,
              count: allocCount,
              policy: config.model.post_outcome_refractory,
              recurrenceAnchorEndMs,
            });
          }
          const phase = authoritySignal.data.claim.phase;
          authorityTiming = {
            phase,
            prior_reliability: config.model.authority_timing.phase_reliability[phase],
            baseline_power: baselinePower,
            signal_ref: recordRef(authoritySignal),
            asserted_time_range: authoritySignal.data.claim.asserted_time_range,
            allocation_start_offset: offsets?.startOffset ?? null,
            allocation_row_indices: allocationRowIndices,
            allocation_refractory_multipliers: allocationRefractoryMultipliers,
          };
        }

        anchors.push({
          anchor: toUtcIso(anchor),
          window_end_4h: toUtcIso(windowEnd4h),
          label_4h: label4h,
          slot_row_indices: slotRowIndices,
          refractory_multipliers: refractoryMultipliers,
          authority_timing: authorityTiming,
          calibration_labels: calibrationLabels,
        });
      }

      const topCount = config.model.promotion.top_window_hours_per_week;
      if (scorable4hCount === 0) {
        rejectFold(origin, testEnd, "no_scorable_anchors", {
          required_anchor_count: foldCoverage.requiredAnchorCount,
          covered_anchor_count: foldCoverage.coveredAnchorCount,
        });
        origin = addHours(origin, 168);
        continue;
      }
      if (scorable4hCount < topCount) {
        rejectFold(origin, testEnd, "insufficient_scorable_anchors_for_fixed_alert_budget", {
          required_anchor_count: foldCoverage.requiredAnchorCount,
          covered_anchor_count: foldCoverage.coveredAnchorCount,
          scorable_anchor_count: scorable4hCount,
          coverage_fraction: foldCoverage.coverageFraction,
        });
        origin = addHours(origin, 168);
        continue;
      }

      const foldNegativeRowIndices = [];
      const foldEventIntervals = [];
      for (const example of training.examples) {
        if (example.type === "negative") {
          foldNegativeRowIndices.push(rowPool.internRow(example.row));
        } else if (example.type === "event_interval") {
          foldEventIntervals.push({
            outcome_ref: example.outcome_ref,
            interval: example.interval,
            row_indices: example.rows.map((r) => rowPool.internRow(r)),
            exposures: example.exposures,
          });
        }
      }

      const trainingExposureHours =
        training.negativeCount + training.eventExposureHours;
      const baselineHourly = clamp(
        training.eventCount / Math.max(1, trainingExposureHours),
        1e-6,
        0.25,
      );
      const baseline4h = 1 - (1 - baselineHourly) ** 4;
      const scorableAnchors4h = anchors.filter((a) => a.label_4h !== null);
      const scorableFoldEvents = foldEvents.filter((outcome) => {
        const eventStart = Date.parse(outcome.data.occurred_time_range.start);
        return scorableAnchors4h.some((a) =>
          Date.parse(a.anchor) < eventStart &&
          overlaps(a.anchor, a.window_end_4h, outcome.data.occurred_time_range),
        );
      });

      const foldLabelFingerprint = hashLabel(
        [...scorableAnchors4h]
          .sort((left, right) => left.anchor.localeCompare(right.anchor))
          .map((a) => ({
            anchor: a.anchor,
            window_end: a.window_end_4h,
            label: a.label_4h,
          })),
      );

      const foldRecord = {
        origin: toUtcIso(origin),
        end: toUtcIso(testEnd),
        label_fingerprint: foldLabelFingerprint,
        training_event_count: training.eventCount,
        training_exposure_hours: trainingExposureHours,
        baseline_hourly: baselineHourly,
        baseline_4h: baseline4h,
        required_anchor_count: foldCoverage.requiredAnchorCount,
        covered_anchor_count: foldCoverage.coveredAnchorCount,
        coverage_fraction: foldCoverage.coverageFraction,
        unscorable_event_count: foldEvents.length - scorableFoldEvents.length,
        censored_ambiguous_outcome_count: foldAmbiguousOutcomes.length,
        train: {
          negative_row_indices: foldNegativeRowIndices,
          event_intervals: foldEventIntervals,
        },
        events: scorableFoldEvents.map((outcome) => ({
          outcome_ref: exactRef(outcome),
          occurred_time_range: outcome.data.occurred_time_range,
        })),
        anchors,
      };
      folds.push(foldRecord);
      foldDispositions.push({
        origin: foldRecord.origin,
        end: foldRecord.end,
        status: "accepted",
      });
      await new Promise((resolve) => setImmediate(resolve));
      origin = addHours(origin, 168);
    }
  }

  const trainingOutcomeSnapshotRefs = (fullTrain.outcomeSnapshot ?? [])
    .map((entry) => ({ ...entry }))
    .sort((left, right) =>
      left.record_id.localeCompare(right.record_id) ||
      left.revision - right.revision,
    );
  const trainingCoverageAssertionRefs = (fullTrain.coverageAssertionSnapshot ?? [])
    .map((assertion) => ({
      assertion_id: assertion.assertion_id,
      revision: assertion.revision,
      data_hash: hashLabel(assertion),
    }))
    .sort((left, right) =>
      left.assertion_id.localeCompare(right.assertion_id) ||
      left.revision - right.revision,
    );

  const evaluationOutcomeRefMap = new Map(
    trainingOutcomeSnapshotRefs.map((entry) => [
      `${entry.record_id}@${entry.revision}`,
      { ...entry },
    ]),
  );
  for (const outcome of outcomeCandidates) {
    const key = `${outcome.record_id}@${outcome.revision}`;
    if (!evaluationOutcomeRefMap.has(key)) {
      evaluationOutcomeRefMap.set(key, {
        record_id: outcome.record_id,
        revision: outcome.revision,
        data_hash: hashLabel(outcome.data),
      });
    }
  }
  const evaluationOutcomeRefs = [...evaluationOutcomeRefMap.values()].sort(
    (left, right) =>
      left.record_id.localeCompare(right.record_id) ||
      left.revision - right.revision,
  );

  const evaluationCoverageRefMap = new Map(
    trainingCoverageAssertionRefs.map((entry) => [
      `${entry.assertion_id}@${entry.revision}`,
      { ...entry },
    ]),
  );
  for (const assertion of evaluationCoverageAssertions) {
    const key = `${assertion.assertion_id}@${assertion.revision}`;
    if (!evaluationCoverageRefMap.has(key)) {
      evaluationCoverageRefMap.set(key, {
        assertion_id: assertion.assertion_id,
        revision: assertion.revision,
        data_hash: hashLabel(assertion),
      });
    }
  }
  const evaluationCoverageAssertionRefs = [...evaluationCoverageRefMap.values()].sort(
    (left, right) =>
      left.assertion_id.localeCompare(right.assertion_id) ||
      left.revision - right.revision,
  );

  const trainDatasetDoc = {
    schema_version: TRAINING_DATASET_SCHEMA_VERSION,
    training_cutoff: toUtcIso(trainingCutoff),
    feature_names: [...FEATURE_NAMES],
    negative_examples: negativeExamples,
    event_intervals: eventIntervals,
    stats: {
      event_count: fullTrain.eventCount,
      event_exposure_hours: fullTrain.eventExposureHours,
      negative_count: fullTrain.negativeCount,
      censored_slot_count: fullTrain.censoredSlotCount,
      ambiguous_outcome_count: fullTrain.ambiguousOutcomeCount,
    },
  };

  const walkForwardFoldsDoc = {
    schema_version: WALK_FORWARD_FOLDS_SCHEMA_VERSION,
    evaluation_cutoff: toUtcIso(cutoff),
    fold_length_hours: 168,
    display_window_hours: 4,
    calibration_horizons: normalizedHorizons,
    row_pool: rowPool.rows,
    folds,
    rejected_folds: rejectedFolds,
    fold_dispositions: foldDispositions,
  };

  const canonicalExcerptOutcomes = evaluationOutcomes.map((outcome) => ({
    record_id: outcome.record_id,
    revision: outcome.revision,
    status: outcome.data.status,
    occurred_time_range: outcome.data.occurred_time_range,
    known_at: outcome.data.known_at,
    confidence: outcome.data.confidence ?? null,
  }));
  const canonicalExcerptSignals = {
    cutoff: toUtcIso(cutoff),
    total_signals: currentSignals.length,
    by_event_type: currentSignals.reduce((acc, signal) => {
      const eventType = signal.data?.claim?.event_type ?? "unknown";
      acc[eventType] = (acc[eventType] ?? 0) + 1;
      return acc;
    }, {}),
  };

  const manifest = {
    schema_version: TRAINING_BUNDLE_SCHEMA_VERSION,
    exported_at: exportedAt.toISOString(),
    knowledge_cutoff: toUtcIso(trainingCutoff),
    evaluation_cutoff: toUtcIso(cutoff),
    config_hash: config.config_hash,
    feature_schema_version: config.feature_schema_version,
    taxonomy_version: config.taxonomy_version,
    deduplication_version: config.deduplication_version,
    extractor,
    feature_names: [...FEATURE_NAMES],
    model_contract_hash: modelContractHash(config),
    evaluation_contract_hash: evaluationContractHash(config),
    training_algorithm_signature: trainingAlgorithmSignature(config),
    evidence_mode: evidenceMode,
    as_of_mode: asOfMode,
    coverage_as_of_mode: coverageAsOfMode,
    outcome_coverage_providers: [...config.model.outcome_coverage_providers],
    model_hyperparameters: {
      lambda: config.model.lambda,
      learning_rate: config.model.learning_rate,
      gradient_tolerance: config.model.gradient_tolerance,
      objective_tolerance: config.model.objective_tolerance,
      hessian_step: config.model.hessian_step,
      standardized_feature_clip: config.model.standardized_feature_clip,
      max_iterations: config.model.max_iterations,
      minimum_outcomes: config.model.minimum_outcomes,
      minimum_live_evaluation_windows: config.model.minimum_live_evaluation_windows,
      minimum_live_evaluation_events: config.model.minimum_live_evaluation_events,
      calibrator: calibratorPolicy(config),
    },
    priors: {
      policy_version: COEFFICIENT_PRIOR_POLICY_VERSION,
      coefficient_priors: structuredClone(config.model.coefficient_priors),
    },
    feature_support_policy: structuredClone(config.model.feature_support),
    authority_timing_policy: structuredClone(config.model.authority_timing),
    post_outcome_refractory_policy: structuredClone(config.model.post_outcome_refractory),
    walk_forward_policy: {
      fold_length_hours: 168,
      display_window_hours: 4,
      top_window_hours_per_week: config.model.promotion.top_window_hours_per_week,
      minimum_event_window_recall: config.model.promotion.minimum_event_window_recall,
      require_brier_skill_above: config.model.promotion.require_brier_skill_above,
      maximum_expected_calibration_error:
        config.model.promotion.maximum_expected_calibration_error,
      minimum_live_evaluation_windows: config.model.minimum_live_evaluation_windows,
      minimum_live_evaluation_events: config.model.minimum_live_evaluation_events,
    },
    calibration_horizons: normalizedHorizons,
    lineage: {
      training_outcome_snapshot_refs: trainingOutcomeSnapshotRefs,
      training_outcome_snapshot_hash: hashLabel(trainingOutcomeSnapshotRefs),
      training_coverage_assertion_refs: trainingCoverageAssertionRefs,
      training_coverage_assertion_snapshot_hash:
        hashLabel(trainingCoverageAssertionRefs),
      evaluation_outcome_refs: evaluationOutcomeRefs,
      evaluation_outcome_refs_hash: hashLabel(evaluationOutcomeRefs),
      evaluation_coverage_assertion_refs: evaluationCoverageAssertionRefs,
      evaluation_coverage_assertion_refs_hash:
        hashLabel(evaluationCoverageAssertionRefs),
    },
    counts: {
      negative_examples: negativeExamples.length,
      event_intervals: eventIntervals.length,
      walk_forward_folds: folds.length,
      rejected_folds: rejectedFolds.length,
    },
    files: {
      train_dataset: "train_dataset.json",
      walk_forward_folds: "walk_forward_folds.json",
      canonical_excerpt_outcomes: "canonical_excerpt/outcomes.json",
      canonical_excerpt_signals: "canonical_excerpt/signals_summary.json",
    },
  };

  await fs.mkdir(path.join(outputDir, "canonical_excerpt"), { recursive: true });
  await Promise.all([
    writeJsonAtomic(path.join(outputDir, "manifest.json"), manifest),
    writeJsonAtomic(path.join(outputDir, "train_dataset.json"), trainDatasetDoc),
    writeJsonAtomic(path.join(outputDir, "walk_forward_folds.json"), walkForwardFoldsDoc),
    writeJsonAtomic(
      path.join(outputDir, "canonical_excerpt/outcomes.json"),
      canonicalExcerptOutcomes,
    ),
    writeJsonAtomic(
      path.join(outputDir, "canonical_excerpt/signals_summary.json"),
      canonicalExcerptSignals,
    ),
  ]);

  return {
    output_dir: path.resolve(outputDir),
    manifest,
    row_pool_size: rowPool.rows.length,
  };
}
