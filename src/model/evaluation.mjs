import { addHours } from "../core/time.mjs";
import { hashLabel } from "../core/hash.mjs";
import { AS_OF_MODE, outcomeAvailableAt } from "./as-of.mjs";

function overlaps(start, end, range) {
  return Date.parse(start) < Date.parse(range.end) &&
    Date.parse(end) > Date.parse(range.start);
}

function covered(start, end, intervals) {
  return intervals.some((interval) =>
    Date.parse(interval.start) <= Date.parse(start) &&
    Date.parse(interval.end) >= Date.parse(end),
  );
}

function sortByProbability(rows) {
  return [...rows].sort((left, right) =>
    right.probability - left.probability ||
    left.anchor.localeCompare(right.anchor),
  );
}

export function selectFixedBudgetAlerts(rows, budget) {
  return sortByProbability(rows).slice(0, Math.min(budget, rows.length));
}

export function causalWindowLabel(
  anchor,
  windowEnd,
  outcomes,
  censoredOutcomes = [],
  pendingReviewRanges = [],
) {
  if (pendingReviewRanges.some((range) => overlaps(anchor, windowEnd, range))) {
    return null;
  }
  if (
    censoredOutcomes.some((outcome) =>
      overlaps(anchor, windowEnd, outcome.data.occurred_time_range),
    )
  ) {
    return null;
  }
  const anchorMs = Date.parse(anchor);
  if (
    outcomes.some((outcome) => {
      const range = outcome.data.occurred_time_range;
      return Date.parse(range.start) <= anchorMs && anchorMs < Date.parse(range.end);
    })
  ) {
    return null;
  }
  return outcomes.some((outcome) => {
    const range = outcome.data.occurred_time_range;
    return anchorMs < Date.parse(range.start) && overlaps(anchor, windowEnd, range);
  })
    ? 1
    : 0;
}

export function fourHourAnchorsWithinFold(origin, testEnd) {
  const anchors = [];
  for (
    let anchor = new Date(origin);
    addHours(anchor, 4) <= new Date(testEnd);
    anchor = addHours(anchor, 1)
  ) {
    anchors.push(anchor);
  }
  return anchors;
}

export function assessFoldCoverage(origin, testEnd, coverageIntervals) {
  const anchors = fourHourAnchorsWithinFold(origin, testEnd);
  const coveredAnchors = anchors.filter((anchor) =>
    covered(anchor, addHours(anchor, 4), coverageIntervals),
  );
  return {
    anchors,
    coveredAnchors,
    requiredAnchorCount: anchors.length,
    coveredAnchorCount: coveredAnchors.length,
    coverageFraction: anchors.length === 0 ? 0 : coveredAnchors.length / anchors.length,
    eligible: anchors.length > 0 && coveredAnchors.length === anchors.length,
  };
}

export function summarizeFoldDispositions(dispositions) {
  const normalized = dispositions.map((entry) => ({ ...entry }));
  const rejected = normalized.filter((entry) => entry.status === "rejected");
  return {
    count: normalized.length,
    rejected_count: rejected.length,
    disposition_hash: hashLabel(normalized),
    passed: rejected.length === 0,
  };
}

function sourceExclusions(outcomes) {
  return {
    recordIds: new Set(outcomes.flatMap((outcome) => [
      outcome.record_id,
      ...(outcome.data.verification ?? []).map((entry) => entry.observation_ref.record_id),
    ])),
    independenceGroupIds: new Set(
      outcomes.flatMap((outcome) =>
        (outcome.data.verification ?? [])
          .map((entry) => entry.independence_group_id)
          .filter(Boolean),
      ),
    ),
  };
}

export function foldSourceExclusionsAtAnchor(
  foldOutcomes,
  anchor,
  asOfMode = AS_OF_MODE.LIVE,
) {
  const anchorMs = Date.parse(anchor);
  if (!Number.isFinite(anchorMs)) {
    throw new TypeError("Fold exclusion anchor must be a valid timestamp");
  }
  return sourceExclusions(
    foldOutcomes.filter(
      (outcome) => Date.parse(outcomeAvailableAt(outcome, asOfMode)) > anchorMs,
    ),
  );
}

export function assessEvaluationSampleGate(metrics, thresholds) {
  const minimumWindows = thresholds?.minimum_live_evaluation_windows;
  const minimumEvents = thresholds?.minimum_live_evaluation_events;
  if (
    !Number.isInteger(minimumWindows) ||
    minimumWindows < 1 ||
    !Number.isInteger(minimumEvents) ||
    minimumEvents < 1
  ) {
    throw new TypeError("Evaluation sample thresholds must be positive integers");
  }
  const evaluatedWindows = metrics?.evaluated_windows;
  const evaluatedEvents = metrics?.evaluated_events;
  const windowsPassed = Number.isInteger(evaluatedWindows) &&
    evaluatedWindows >= minimumWindows;
  const eventsPassed = Number.isInteger(evaluatedEvents) &&
    evaluatedEvents >= minimumEvents;
  return {
    minimum_live_evaluation_windows: minimumWindows,
    minimum_live_evaluation_events: minimumEvents,
    evaluated_windows_passed: windowsPassed,
    evaluated_events_passed: eventsPassed,
    sample_threshold_passed: windowsPassed && eventsPassed,
  };
}

export function evaluationEvidenceMode(observations, outcomeCoverageProviders) {
  const providers = new Set(outcomeCoverageProviders);
  if (
    providers.size > 0 &&
    [...providers].every((provider) => ["demo", "fixture"].includes(provider))
  ) {
    return "synthetic_replay";
  }
  const retrospectiveEvidence = observations.some((observation) => {
    if (!providers.has(observation.data.ingest_provider)) return false;
    if (observation.data.content.media_type !== "text/plain") return false;
    const attestation = observation.data.availability_attestation;
    return (
      attestation &&
      Date.parse(attestation.available_at) <
        Date.parse(observation.data.first_seen_at)
    );
  });
  return retrospectiveEvidence ? "archive_replay" : "historical_walk_forward";
}
