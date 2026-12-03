import fs from "node:fs/promises";
import path from "node:path";
import {
  CALIBRATION_PROFILES_SCHEMA_VERSION,
  parseProbabilityProfileHorizon,
} from "../core/calibration-contract.mjs";
import { normalizeNotificationOutcomeRevisionGate } from "../notifications/subscription-policy.mjs";

const PUBLICATION_TOPICS = new Set([
  "authority",
  "outcome",
  "experimental_probability",
]);

function fileStamp(stats) {
  return `${stats.ino}:${stats.size}:${stats.mtimeMs}`;
}

async function statOrNull(filePath) {
  try {
    return await fs.stat(filePath);
  } catch (error) {
    if (error.code === "ENOENT") return null;
    throw error;
  }
}

function createStatCachedFile(filePath, parser, { keepLastGood = true } = {}) {
  let lastStamp = null;
  let cached = null;
  let hasCached = false;

  async function read() {
    const stats = await statOrNull(filePath);
    if (!stats) {
      if (!keepLastGood || !hasCached) {
        lastStamp = null;
        cached = null;
        hasCached = false;
      }
      return cached;
    }
    const stamp = fileStamp(stats);
    if (hasCached && stamp === lastStamp) {
      return cached;
    }
    try {
      const raw = await fs.readFile(filePath, "utf8");
      const parsed = parser(raw);
      lastStamp = stamp;
      cached = parsed;
      hasCached = true;
      return cached;
    } catch (error) {
      if (keepLastGood && hasCached) return cached;
      if (error.code === "ENOENT") return null;
      throw error;
    }
  }

  return { read, filePath };
}

function parseJsonlSafe(raw) {
  const hasTrailingNewline = raw.endsWith("\n");
  const lines = raw.split("\n");
  if (!hasTrailingNewline && lines.length > 0) {
    // Treat '\n' as the atomic JSONL line commit boundary (matches repairJsonlTail).
    lines.pop();
  }
  const records = [];
  for (const line of lines) {
    const trimmed = line.trim();
    if (!trimmed) continue;
    records.push(JSON.parse(trimmed));
  }
  return records;
}

function contiguousSuffixStart(inputs, tail) {
  if (inputs.length === 0) return tail + 1;
  if (inputs.at(-1).sequence !== tail) return tail + 1;
  let index = inputs.length - 1;
  while (index > 0 && inputs[index - 1].sequence === inputs[index].sequence - 1) {
    index -= 1;
  }
  return inputs[index].sequence;
}

function calibrationMatchesSnapshot(raw, snapshot) {
  if (!raw || typeof raw !== "object") return false;
  if (!snapshot) return true;
  const expectedHash = snapshot.active_model_artifact_hash ??
    snapshot.prediction?.data?.model?.artifact_hash ??
    null;
  const expectedVersion = snapshot.prediction?.data?.model?.version ??
    snapshot.evaluation_result?.evaluation?.model?.model_version ??
    null;
  if (!expectedHash && !expectedVersion) return false;
  if (expectedHash && raw.artifact_hash !== expectedHash) return false;
  if (expectedVersion && raw.model_version !== expectedVersion) return false;
  return true;
}

function emptyOutcomeGate() {
  return {
    revision_token: null,
    latest_known_at: null,
    closes_episode: false,
    current_outcomes: [],
  };
}

function forecastInputResetError(reason, cursor) {
  const error = new RangeError("Notification forecast input cursor reset required");
  error.code = "forecast_input_cursor_reset_required";
  error.reason = reason;
  error.cursor = cursor;
  return error;
}

function parseCalibrationProfilesJson(raw) {
  const parsed = JSON.parse(raw);
  if (parsed?.schema_version !== CALIBRATION_PROFILES_SCHEMA_VERSION) {
    throw new TypeError("Unsupported calibration-profiles schema version");
  }
  const byHorizon = new Map();
  if (Array.isArray(parsed.profiles)) {
    for (const entry of parsed.profiles) {
      const horizon = Number(entry?.horizon_hours ?? entry?.profile?.horizon_hours);
      if (Number.isInteger(horizon) && entry?.profile) {
        byHorizon.set(horizon, entry.profile);
      }
    }
  } else if (parsed.horizons && typeof parsed.horizons === "object") {
    for (const [key, profile] of Object.entries(parsed.horizons)) {
      const horizon = Number(key);
      if (Number.isInteger(horizon) && profile && typeof profile === "object") {
        byHorizon.set(horizon, profile);
      }
    }
  }
  return { raw: parsed, byHorizon };
}

/**
 * Strictly read-only, fs.stat-cached reader over <data_dir>/published/
 * (and versioned read-only model bundles under <data_dir>/models/bundles/<hash>/)
 * for forecaster-web. Zero SqliteStore, zero node:sqlite, zero writes, zero canonical scans.
 */
export function createPublishedReader(dataDir) {
  const resolvedDataDir = path.resolve(dataDir);
  const publishedDir = path.join(resolvedDataDir, "published");
  const modelBundlesDir = path.join(resolvedDataDir, "models", "bundles");

  const servingSnapshotCache = createStatCachedFile(
    path.join(publishedDir, "serving-snapshot.json"),
    (raw) => JSON.parse(raw),
    { keepLastGood: true },
  );

  const calibrationProfilesCache = createStatCachedFile(
    path.join(publishedDir, "calibration-profiles.json"),
    parseCalibrationProfilesJson,
    { keepLastGood: true },
  );

  const bundleCalibrationCaches = new Map();
  function getBundleCalibrationCache(artifactHash) {
    let cache = bundleCalibrationCaches.get(artifactHash);
    if (!cache) {
      cache = createStatCachedFile(
        path.join(modelBundlesDir, artifactHash, "calibration-profiles.json"),
        parseCalibrationProfilesJson,
        { keepLastGood: true },
      );
      bundleCalibrationCaches.set(artifactHash, cache);
      while (bundleCalibrationCaches.size > 4) {
        bundleCalibrationCaches.delete(bundleCalibrationCaches.keys().next().value);
      }
    }
    return cache;
  }

  async function readMatchedCalibrationProfiles() {
    const snapshot = await servingSnapshotCache.read();
    const expectedHash = snapshot?.active_model_artifact_hash ??
      snapshot?.prediction?.data?.model?.artifact_hash ??
      null;
    if (expectedHash && /^[a-f0-9]{64}$/.test(expectedHash)) {
      const bundled = await getBundleCalibrationCache(expectedHash).read().catch(() => null);
      if (bundled && calibrationMatchesSnapshot(bundled.raw, snapshot)) {
        return bundled;
      }
    }
    const fallback = await calibrationProfilesCache.read();
    if (!fallback || !calibrationMatchesSnapshot(fallback.raw, snapshot)) {
      return null;
    }
    return fallback;
  }

  const evaluationSummaryCache = createStatCachedFile(
    path.join(publishedDir, "evaluation-summary.json"),
    (raw) => JSON.parse(raw),
    { keepLastGood: true },
  );

  const publicationEventsCache = createStatCachedFile(
    path.join(publishedDir, "publication-events.jsonl"),
    (raw) => parseJsonlSafe(raw).sort((left, right) =>
      left.sequence - right.sequence ||
      String(left.event_id).localeCompare(String(right.event_id))
    ),
    { keepLastGood: true },
  );

  const publicationMetaCache = createStatCachedFile(
    path.join(publishedDir, "publication-events-meta.json"),
    (raw) => JSON.parse(raw),
    { keepLastGood: true },
  );

  const forecastInputsJsonlCache = createStatCachedFile(
    path.join(publishedDir, "forecast-inputs.jsonl"),
    (raw) => parseJsonlSafe(raw).sort((left, right) => left.sequence - right.sequence),
    { keepLastGood: true },
  );

  const forecastInputsMetaCache = createStatCachedFile(
    path.join(publishedDir, "forecast-inputs-meta.json"),
    (raw) => JSON.parse(raw),
    { keepLastGood: true },
  );

  async function readServingSnapshot() {
    return servingSnapshotCache.read();
  }

  async function readEvaluationSummary() {
    return evaluationSummaryCache.read();
  }

  const calibrationProvider = {
    async get(horizonValue) {
      const horizonHours = parseProbabilityProfileHorizon(horizonValue);
      const data = await readMatchedCalibrationProfiles();
      const profile = data?.byHorizon?.get(horizonHours) ?? null;
      if (!profile) {
        const error = new Error(
          `Calibration profile for horizon ${horizonHours}h is not published yet`,
        );
        error.code = "probability_profile_unavailable";
        throw error;
      }
      return profile;
    },
    async readAll() {
      return readMatchedCalibrationProfiles();
    },
  };

  const publicationLedger = {
    async all() {
      const events = (await publicationEventsCache.read()) ?? [];
      return structuredClone(events);
    },
    async getCursor() {
      const meta = await publicationMetaCache.read();
      if (Number.isSafeInteger(meta?.cursor) && meta.cursor >= 0) {
        const events = await publicationEventsCache.read();
        const eventCursor = events?.at(-1)?.sequence ?? 0;
        return Math.max(meta.cursor, eventCursor);
      }
      const events = (await publicationEventsCache.read()) ?? [];
      return events.at(-1)?.sequence ?? 0;
    },
    async listAfter(cursor = 0, { limit = 100, topics = null } = {}) {
      const numericCursor = Number(cursor);
      if (!Number.isSafeInteger(numericCursor) || numericCursor < 0) {
        throw new TypeError("Publication cursor must be a non-negative integer");
      }
      if (!Number.isSafeInteger(limit) || limit < 1 || limit > 500) {
        throw new TypeError("Publication page limit must be from 1 through 500");
      }
      const selectedTopics = topics === null ? null : new Set(topics);
      if (selectedTopics && [...selectedTopics].some((topic) => !PUBLICATION_TOPICS.has(topic))) {
        throw new TypeError("Publication page requested an unsupported topic");
      }
      const events = (await publicationEventsCache.read()) ?? [];
      const meta = await publicationMetaCache.read();
      const latestCursor = Math.max(
        events.at(-1)?.sequence ?? 0,
        Number.isSafeInteger(meta?.cursor) ? meta.cursor : 0,
      );
      if (numericCursor > latestCursor) {
        const error = new RangeError("Publication cursor is ahead of the ledger");
        error.code = "publication_cursor_reset_required";
        error.reason = "ahead_of_tail";
        error.cursor = latestCursor;
        throw error;
      }
      const remaining = events.filter((event) => event.sequence > numericCursor);
      const scanned = remaining.slice(0, limit);
      const nextCursor = scanned.at(-1)?.sequence ?? numericCursor;
      return {
        events: structuredClone(
          selectedTopics
            ? scanned.filter((event) => selectedTopics.has(event.topic))
            : scanned,
        ),
        cursor: nextCursor,
        next_cursor: String(nextCursor),
        has_more: remaining.length > scanned.length,
      };
    },
  };

  async function readForecastInputState() {
    const [inputsRaw, meta] = await Promise.all([
      forecastInputsJsonlCache.read(),
      forecastInputsMetaCache.read(),
    ]);
    const inputs = inputsRaw ?? [];
    const lastSequence = inputs.at(-1)?.sequence ?? 0;
    const nextSequence = Number.isSafeInteger(meta?.next_sequence) && meta.next_sequence >= 1
      ? Math.max(meta.next_sequence, lastSequence + 1)
      : lastSequence + 1;
    const tail = nextSequence - 1;
    const floor = inputs[0]?.sequence ?? nextSequence;
    const outcomeRevisionGate = meta?.outcome_revision_gate
      ? normalizeNotificationOutcomeRevisionGate(meta.outcome_revision_gate)
      : inputs.at(-1)?.outcome_revision_gate
        ? normalizeNotificationOutcomeRevisionGate(inputs.at(-1).outcome_revision_gate)
        : emptyOutcomeGate();
    return {
      inputs,
      nextSequence,
      tail,
      floor,
      outcomeRevisionGate,
    };
  }

  const forecastInputStream = {
    async all() {
      const { inputs } = await readForecastInputState();
      return structuredClone(inputs);
    },
    async getCursor() {
      const { tail } = await readForecastInputState();
      return tail;
    },
    async latest() {
      const { inputs } = await readForecastInputState();
      return structuredClone(inputs.at(-1) ?? null);
    },
    async currentOutcomeRevisionGate() {
      const { outcomeRevisionGate } = await readForecastInputState();
      return structuredClone(outcomeRevisionGate);
    },
    async tail() {
      const { inputs, tail, outcomeRevisionGate } = await readForecastInputState();
      return {
        cursor: tail,
        input: structuredClone(inputs.at(-1) ?? null),
        outcome_revision_gate: structuredClone(outcomeRevisionGate),
      };
    },
    async listAfter(cursor = 0, { limit = 100 } = {}) {
      const numericCursor = Number(cursor);
      if (!Number.isSafeInteger(numericCursor) || numericCursor < 0) {
        throw new TypeError("Forecast input cursor must be a non-negative integer");
      }
      if (!Number.isSafeInteger(limit) || limit < 1 || limit > 500) {
        throw new TypeError("Forecast input page limit must be from 1 through 500");
      }
      const { inputs, tail, floor, outcomeRevisionGate } = await readForecastInputState();
      const suffixStart = contiguousSuffixStart(inputs, tail);
      if (numericCursor > tail) {
        throw forecastInputResetError("ahead_of_tail", tail);
      }
      if (suffixStart > floor) {
        if (numericCursor < suffixStart - 1) {
          throw forecastInputResetError("retention_gap", tail);
        }
      } else if (numericCursor < floor - 1) {
        throw forecastInputResetError("retention_gap", floor - 1);
      }
      const remaining = inputs.filter((input) => input.sequence > numericCursor);
      const pageInputs = remaining.slice(0, limit);
      let expectedSeq = numericCursor + 1;
      for (const input of pageInputs) {
        if (input.sequence !== expectedSeq) {
          throw forecastInputResetError("retention_gap", tail);
        }
        expectedSeq += 1;
      }
      const nextCursor = pageInputs.at(-1)?.sequence ?? numericCursor;
      return {
        inputs: structuredClone(pageInputs),
        cursor: nextCursor,
        next_cursor: String(nextCursor),
        has_more: remaining.length > pageInputs.length,
        outcome_revision_gate: structuredClone(outcomeRevisionGate),
      };
    },
  };

  return {
    publishedDir,
    readServingSnapshot,
    readEvaluationSummary,
    calibrationProvider,
    publicationLedger,
    forecastInputStream,
  };
}
