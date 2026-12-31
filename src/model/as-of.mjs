import { timestampMillis } from "../core/time.mjs";

export const AS_OF_MODE = Object.freeze({
  LIVE: "live",
  ARCHIVE_REPLAY: "archive_replay",
  SYNTHETIC_REPLAY: "synthetic_replay",
});

export function assertAsOfMode(mode) {
  if (!Object.values(AS_OF_MODE).includes(mode)) {
    throw new TypeError(`Unsupported model as-of mode: ${mode}`);
  }
}

const recordsByIdCache = new WeakMap();

function groupRecordsById(records) {
  const cached = recordsByIdCache.get(records);
  if (cached) return cached;
  const buckets = new Map();
  for (let index = 0; index < records.length; index += 1) {
    const record = records[index];
    let bucket = buckets.get(record.record_id);
    if (!bucket) {
      bucket = [];
      buckets.set(record.record_id, bucket);
    }
    bucket.push({ record, index });
  }
  recordsByIdCache.set(records, buckets);
  return buckets;
}

function latestByAvailability(records, cutoff, availableAt, { requireCreatedAt = false } = {}) {
  const cutoffMs = timestampMillis(cutoff);
  if (!Object.isFrozen(records)) {
    const selected = new Map();
    for (const record of records) {
      const available = availableAt(record);
      if (
        !available ||
        timestampMillis(available) > cutoffMs ||
        (requireCreatedAt && timestampMillis(record.created_at) > cutoffMs)
      ) {
        continue;
      }
      const existing = selected.get(record.record_id);
      if (!existing || record.revision > existing.revision) {
        selected.set(record.record_id, record);
      }
    }
    return [...selected.values()];
  }
  const buckets = groupRecordsById(records);
  const selected = [];
  for (const bucket of buckets.values()) {
    let best = null;
    let firstVisibleIndex = Infinity;
    for (const { record, index } of bucket) {
      const available = availableAt(record);
      if (
        !available ||
        timestampMillis(available) > cutoffMs ||
        (requireCreatedAt && timestampMillis(record.created_at) > cutoffMs)
      ) {
        continue;
      }
      if (index < firstVisibleIndex) firstVisibleIndex = index;
      if (!best || record.revision > best.revision) {
        best = record;
      }
    }
    if (best) selected.push({ record: best, firstVisibleIndex });
  }
  selected.sort((a, b) => a.firstVisibleIndex - b.firstVisibleIndex);
  return selected.map((entry) => entry.record);
}

export function outcomeAvailableAt(outcome, mode = AS_OF_MODE.LIVE) {
  assertAsOfMode(mode);
  if (mode === AS_OF_MODE.SYNTHETIC_REPLAY) {
    if (
      outcome.data?.status === "confirmed" &&
      Boolean(outcome.data?.occurred_time_range?.end)
    ) {
      return outcome.data.replay_available_at ??
        outcome.data.occurred_time_range.end ??
        outcome.data.known_at;
    }
    return outcome.data.known_at;
  }
  // Only an initial adjudication may use an attested historical replay clock.
  // Corrections and policy/config/extractor-driven revisions become available
  // when that revision was actually adjudicated, even if they retain a stale
  // replay_available_at from an older record or import.
  if (outcome.revision !== 1 || outcome.supersedes !== null) {
    return outcome.data.known_at;
  }
  if (mode === AS_OF_MODE.ARCHIVE_REPLAY) {
    return outcome.data.replay_available_at ?? outcome.data.known_at;
  }
  return outcome.data.known_at;
}

export function signalAvailableAt(signal, mode = AS_OF_MODE.LIVE) {
  assertAsOfMode(mode);
  if (mode === AS_OF_MODE.SYNTHETIC_REPLAY) {
    const canBackdate =
      signal.revision === 1 &&
      signal.supersedes === null &&
      Array.isArray(signal.data?.observation_refs) &&
      signal.data.observation_refs.length === 1 &&
      signal.data.observation_refs[0]?.revision === 1 &&
      (
        !signal.data?.extraction?.reset_review ||
        signal.data.extraction.reset_review.decision === "confirmed"
      );
    if (canBackdate) {
      return signal.data?.provenance?.first_seen_at ?? signal.data.available_at;
    }
    return signal.data.available_at;
  }
  return signal.data.available_at;
}

export function latestOutcomesAsOf(records, cutoff, mode = AS_OF_MODE.LIVE) {
  assertAsOfMode(mode);
  if (mode === AS_OF_MODE.LIVE) {
    return latestByAvailability(
      records,
      cutoff,
      (outcome) => outcome.data.known_at,
      { requireCreatedAt: true },
    );
  }
  return latestByAvailability(
    records,
    cutoff,
    (outcome) => outcomeAvailableAt(outcome, mode),
  );
}

export function latestSignalsAsOf(records, cutoff, mode = AS_OF_MODE.LIVE) {
  assertAsOfMode(mode);
  if (mode === AS_OF_MODE.LIVE) {
    return latestByAvailability(
      records,
      cutoff,
      (signal) => signal.data.available_at,
      { requireCreatedAt: true },
    );
  }
  // The archive importer may attest the first normalized revision to an earlier
  // model-usable time while retaining the real canonical created_at. Later
  // corrections carry their real correction time in available_at.
  const selected = latestByAvailability(
    records,
    cutoff,
    (signal) => signalAvailableAt(signal, mode),
  );
  if (mode === AS_OF_MODE.SYNTHETIC_REPLAY) {
    return selected.map((signal) => {
      const effectiveAt = signalAvailableAt(signal, mode);
      return effectiveAt === signal.data.available_at
        ? signal
        : { ...signal, data: { ...signal.data, available_at: effectiveAt } };
    });
  }
  return selected;
}

export function latestObservationsAsOf(records, cutoff, mode = AS_OF_MODE.LIVE) {
  assertAsOfMode(mode);
  if (mode === AS_OF_MODE.LIVE) {
    return latestByAvailability(
      records,
      cutoff,
      (observation) => observation.data.first_seen_at,
      { requireCreatedAt: true },
    );
  }
  return latestByAvailability(records, cutoff, (observation) => {
    if (mode === AS_OF_MODE.SYNTHETIC_REPLAY) {
      return observation.revision === 1
        ? observation.data.first_seen_at
        : (observation.data.fetched_at ?? observation.created_at);
    }
    if (observation.revision === 1) {
      return observation.data.availability_attestation?.available_at ??
        observation.data.first_seen_at;
    }
    return observation.data.fetched_at ?? observation.created_at;
  });
}

export function asOfModeForEvidence(observations, outcomeCoverageProviders) {
  const providers = new Set(outcomeCoverageProviders);
  const hasVerifiedArchiveEvidence = observations.some((observation) => {
    if (providers.size > 0 && !providers.has(observation.data.ingest_provider)) return false;
    const attestation = observation.data.availability_attestation;
    return attestation &&
      Date.parse(attestation.available_at) < Date.parse(observation.data.first_seen_at);
  });
  return hasVerifiedArchiveEvidence ? AS_OF_MODE.ARCHIVE_REPLAY : AS_OF_MODE.LIVE;
}
