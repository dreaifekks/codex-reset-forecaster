import { randomUUID } from "node:crypto";
import fs from "node:fs/promises";
import path from "node:path";
import { normalizeNotificationOutcomeRevisionGate as normalizeOutcomeRevisionGate } from "./subscription-policy.mjs";
import { hashLabel } from "../core/hash.mjs";
import { loadOutcomePublicationProjection } from "../query/history-results.mjs";
import { usableForecastSnapshot } from "./projector.mjs";
import { repairJsonlTail } from "../store/jsonl-repair.mjs";

const STATE_KEY = "notification-forecast-inputs";
const STATE_SCHEMA_VERSION = "notification-forecast-input-stream/2";
const META_SCHEMA_VERSION = "forecast-inputs-meta/1";
const LEGACY_STATE_SCHEMA_VERSION = "notification-forecast-input-stream/1";
const INPUT_SCHEMA_VERSION = "notification-forecast-input/2";
const DEFAULT_RETAINED_INPUTS = 2016;
const STREAMS_BY_STORE = new WeakMap();

function iso(value, label) {
  const date = value instanceof Date ? new Date(value) : new Date(value);
  if (!Number.isFinite(date.getTime())) {
    throw new TypeError(`${label} must be an RFC 3339 timestamp`);
  }
  return date.toISOString();
}

function referenceKey(reference) {
  if (
    !reference ||
    typeof reference.record_id !== "string" ||
    reference.record_id.length === 0 ||
    !Number.isInteger(reference.revision) ||
    reference.revision < 1
  ) return null;
  return `${reference.record_id}@${reference.revision}`;
}

function boundedProbability(value) {
  return Number.isFinite(value) && value >= 0 && value <= 1 ? value : null;
}

function outcomeGateStatus(item) {
  if (item?.verification) return "eligible_confirmed";
  const status = item?.outcome?.data?.status;
  if (["rejected", "cancelled"].includes(status)) return status;
  if (status === "confirmed") return "verification_withdrawn";
  return String(status ?? "unknown");
}

export function notificationOutcomeRevisionGate(items = []) {
  if (!Array.isArray(items)) {
    throw new TypeError("Outcome revision gate requires an outcome projection array");
  }
  const revisions = items.map((item) => {
    const outcome = item?.outcome;
    const key = referenceKey(outcome);
    const knownAt = outcome?.data?.known_at;
    if (!key || iso(knownAt, "outcome known_at") !== knownAt) {
      throw new TypeError("Outcome revision gate received an invalid outcome");
    }
    const range = outcome.data.occurred_time_range ?? null;
    const status = outcomeGateStatus(item);
    const verificationRef = item?.verification?.observation_ref ?? null;
    const outcomeToken = hashLabel({
      outcome_ref: { record_id: outcome.record_id, revision: outcome.revision },
      outcome_hash: hashLabel(outcome),
      status,
      verification_ref: verificationRef,
    });
    return {
      outcome_ref: {
        record_id: outcome.record_id,
        revision: outcome.revision,
      },
      outcome_token: outcomeToken,
      status,
      known_at: knownAt,
      occurred_time_range: range === null ? null : {
        start: iso(range.start, "outcome occurred range start"),
        end: iso(range.end, "outcome occurred range end"),
      },
    };
  }).sort((left, right) =>
    left.outcome_ref.record_id.localeCompare(right.outcome_ref.record_id) ||
    left.outcome_ref.revision - right.outcome_ref.revision
  );
  if (revisions.length === 0) {
    return {
      revision_token: null,
      latest_known_at: null,
      closes_episode: false,
      current_outcomes: [],
    };
  }
  const latestKnownAt = revisions.reduce((latest, item) =>
    Date.parse(item.known_at) > Date.parse(latest) ? item.known_at : latest,
  revisions[0].known_at);
  return {
    revision_token: `outcome_gate_${hashLabel(revisions).slice("sha256:".length)}`,
    latest_known_at: latestKnownAt,
    closes_episode: revisions.some((item) => item.status === "eligible_confirmed"),
    current_outcomes: revisions,
  };
}

export function forecastHorizonProbabilities(prediction) {
  const slots = prediction?.data?.slots;
  if (!Array.isArray(slots) || slots.length !== 168) {
    throw new TypeError("Forecast input requires exactly 168 hourly slots");
  }
  let survival = 1;
  return slots.map((slot, index) => {
    const hazard = boundedProbability(slot?.hazard);
    if (hazard === null) {
      throw new TypeError(`Forecast slot ${index + 1} has an invalid hazard`);
    }
    survival *= 1 - hazard;
    const derived = 1 - survival;
    const recorded = boundedProbability(slot?.reset_by_end_probability);
    if (recorded !== null && Math.abs(recorded - derived) > 1e-9) {
      throw new TypeError(
        `Forecast slot ${index + 1} cumulative probability is inconsistent`,
      );
    }
    return recorded ?? derived;
  });
}

function assertInput(value, { allowMissingSequence = false } = {}) {
  const ref = referenceKey(value?.prediction_ref);
  const probabilities = value?.probabilities;
  normalizeOutcomeRevisionGate(value?.outcome_revision_gate);
  if (
    !value ||
    typeof value !== "object" ||
    Array.isArray(value) ||
    value.schema_version !== INPUT_SCHEMA_VERSION ||
    !/^forecast_input_[a-f0-9]{64}$/.test(value.input_id ?? "") ||
    !ref ||
    typeof value.prediction_hash !== "string" ||
    !/^sha256:[a-f0-9]{64}$/.test(value.prediction_hash) ||
    iso(value.issued_at, "forecast input issued_at") !== value.issued_at ||
    iso(value.emitted_at, "forecast input emitted_at") !== value.emitted_at ||
    iso(value.knowledge_cutoff, "forecast input knowledge_cutoff") !==
      value.knowledge_cutoff ||
    iso(value.expires_at, "forecast input expires_at") !== value.expires_at ||
    Date.parse(value.knowledge_cutoff) > Date.parse(value.issued_at) ||
    Date.parse(value.issued_at) > Date.parse(value.emitted_at) ||
    Date.parse(value.expires_at) <= Date.parse(value.emitted_at) ||
    !["provisional", "ready", "validated"].includes(value.serving_stage) ||
    !Array.isArray(probabilities) ||
    probabilities.length !== 168 ||
    probabilities.some((probability, index) =>
      boundedProbability(probability) === null ||
      (index > 0 && probability + 1e-12 < probabilities[index - 1])
    ) ||
    (
      !allowMissingSequence &&
      (!Number.isSafeInteger(value.sequence) || value.sequence < 1)
    )
  ) {
    throw new TypeError("Invalid notification forecast input");
  }
  return value;
}

function emptyState() {
  return {
    schema_version: STATE_SCHEMA_VERSION,
    next_sequence: 1,
    last_input_id: null,
    inputs: [],
    outcome_revision_gate: {
      revision_token: null,
      latest_known_at: null,
      closes_episode: false,
      current_outcomes: [],
    },
  };
}

function normalizedState(value) {
  if (value === null || value === undefined) return emptyState();
  if (value?.schema_version === LEGACY_STATE_SCHEMA_VERSION) {
    return emptyState();
  }
  if (
    typeof value !== "object" ||
    Array.isArray(value) ||
    value.schema_version !== STATE_SCHEMA_VERSION ||
    !Number.isSafeInteger(value.next_sequence) ||
    value.next_sequence < 1 ||
    !Array.isArray(value.inputs) ||
    ![null, "string"].includes(
      value.last_input_id === null ? null : typeof value.last_input_id,
    )
  ) {
    throw new TypeError("Stored notification forecast input stream is invalid");
  }
  value.outcome_revision_gate = normalizeOutcomeRevisionGate(
    value.outcome_revision_gate ?? emptyState().outcome_revision_gate,
  );
  let previous = null;
  for (const input of value.inputs) {
    assertInput(input);
    if (previous !== null && input.sequence <= previous) {
      throw new TypeError("Stored notification forecast inputs are not strictly ordered");
    }
    previous = input.sequence;
  }
  const tail = value.inputs.at(-1)?.sequence ?? 0;
  if (value.inputs.length > 0 && tail > value.next_sequence - 1) {
    throw new TypeError("Stored notification forecast input tail exceeds next_sequence");
  }
  const aligned = structuredClone(value);
  if (aligned.inputs.length > 0) {
    const lastInput = aligned.inputs.at(-1);
    if (tail === aligned.next_sequence - 1) {
      if (aligned.last_input_id !== null && lastInput.input_id !== aligned.last_input_id) {
        throw new TypeError("Stored notification forecast input identity is inconsistent");
      }
    } else {
      // Tail line was truncated by crash repair; keep monotonic next_sequence
      // and align last_input_id to the last complete persisted record.
      aligned.last_input_id = lastInput.input_id;
    }
  }
  return aligned;
}

function resetError(reason, cursor) {
  const error = new RangeError("Notification forecast input cursor reset required");
  error.code = "forecast_input_cursor_reset_required";
  error.reason = reason;
  error.cursor = cursor;
  return error;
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

async function writeTextAtomic(filePath, content) {
  await fs.mkdir(path.dirname(filePath), { recursive: true });
  const tempPath = `${filePath}.tmp.${process.pid}.${randomUUID()}`;
  await fs.writeFile(tempPath, content, "utf8");
  await fs.rename(tempPath, filePath);
}

/**
 * Bounded rolling forecast input stream.
 * - v2 layout: stores rolling JSONL entries in <data_dir>/published/forecast-inputs.jsonl
 *   and metadata in <data_dir>/published/forecast-inputs-meta.json (with JSONL tail repair).
 *   Appends in O(1) while count < retainedInputs; trims atomically via temp+rename when full.
 * - Fallback: works against state-only mock stores in unit tests.
 */
export function createForecastInputStream(store, {
  retainedInputs = DEFAULT_RETAINED_INPUTS,
  clock = () => new Date(),
} = {}) {
  const usesPublishedFiles = typeof store?.publishedDir === "string";
  if (
    !usesPublishedFiles &&
    (
      typeof store?.readState !== "function" ||
      typeof store?.writeState !== "function"
    )
  ) {
    throw new TypeError("Forecast input stream requires a v2 store or readState/writeState");
  }
  if (!Number.isSafeInteger(retainedInputs) || retainedInputs < 32) {
    throw new TypeError("retainedInputs must be an integer of at least 32");
  }
  const existing = STREAMS_BY_STORE.get(store);
  if (existing && existing.retainedInputs === retainedInputs) return existing;

  const jsonlPath = usesPublishedFiles
    ? path.join(store.publishedDir, "forecast-inputs.jsonl")
    : null;
  const metaPath = usesPublishedFiles
    ? path.join(store.publishedDir, "forecast-inputs-meta.json")
    : null;
  const backupDir = usesPublishedFiles && store.corruptTailsDir
    ? store.corruptTailsDir
    : null;

  let operationTail = Promise.resolve();
  let repairedOnce = false;
  let outcomeRevisionGateLoader = async () => ({
    revision_token: null,
    latest_known_at: null,
    closes_episode: false,
    current_outcomes: [],
  });

  function enqueue(operation) {
    const result = operationTail.then(operation);
    operationTail = result.catch(() => {});
    return result;
  }

  async function readPublishedFiles() {
    if (!repairedOnce && backupDir && !store?.readOnly) {
      await repairJsonlTail(jsonlPath, { backupDir });
      repairedOnce = true;
    }
    let inputs = [];
    try {
      const raw = await fs.readFile(jsonlPath, "utf8");
      const hasTrailingNewline = raw.endsWith("\n");
      const lines = raw.split("\n");
      if (!hasTrailingNewline && lines.length > 0) {
        // Treat '\n' as the atomic JSONL line commit boundary (matches repairJsonlTail).
        lines.pop();
      }
      inputs = lines
        .filter((line) => line.trim().length > 0)
        .map((line) => JSON.parse(line));
    } catch (error) {
      if (error.code !== "ENOENT") throw error;
    }
    let meta = null;
    try {
      meta = JSON.parse(await fs.readFile(metaPath, "utf8"));
    } catch (error) {
      if (error.code !== "ENOENT") throw error;
    }
    if (!meta && inputs.length === 0) {
      return emptyState();
    }
    const lastInput = inputs.at(-1) ?? null;
    const nextSequence = Number.isSafeInteger(meta?.next_sequence) && meta.next_sequence >= 1
      ? Math.max(meta.next_sequence, (lastInput?.sequence ?? 0) + 1)
      : (lastInput?.sequence ?? 0) + 1;
    const lastInputId = lastInput?.input_id ?? meta?.last_input_id ?? null;
    const outcomeRevisionGate = meta?.outcome_revision_gate ??
      lastInput?.outcome_revision_gate ??
      emptyState().outcome_revision_gate;
    return normalizedState({
      schema_version: STATE_SCHEMA_VERSION,
      next_sequence: nextSequence,
      last_input_id: lastInputId,
      inputs,
      outcome_revision_gate: outcomeRevisionGate,
    });
  }

  async function writePublishedMeta(state) {
    await writeTextAtomic(
      metaPath,
      `${JSON.stringify({
        schema_version: META_SCHEMA_VERSION,
        next_sequence: state.next_sequence,
        tail_sequence: state.next_sequence - 1,
        floor_sequence: state.inputs[0]?.sequence ?? state.next_sequence,
        retained_count: state.inputs.length,
        retained_limit: retainedInputs,
        last_input_id: state.last_input_id,
        outcome_revision_gate: state.outcome_revision_gate,
        updated_at: iso(clock(), "forecast inputs meta updated_at"),
      }, null, 2)}\n`,
    );
  }

  async function persistState(state, { appendedInput = null, trimmed = false } = {}) {
    const validated = normalizedState(state);
    if (!usesPublishedFiles) {
      await store.writeState(STATE_KEY, validated);
      return;
    }
    await fs.mkdir(path.dirname(jsonlPath), { recursive: true });
    if (appendedInput && !trimmed) {
      await fs.appendFile(jsonlPath, `${JSON.stringify(appendedInput)}\n`, "utf8");
    } else if (trimmed || appendedInput) {
      const content = validated.inputs.map((entry) => JSON.stringify(entry)).join("\n") +
        (validated.inputs.length > 0 ? "\n" : "");
      await writeTextAtomic(jsonlPath, content);
    }
    await writePublishedMeta(validated);
  }

  async function read() {
    if (usesPublishedFiles) {
      return readPublishedFiles();
    }
    return normalizedState(await store.readState(STATE_KEY, null));
  }

  function getCursor() {
    return enqueue(async () => (await read()).next_sequence - 1);
  }

  function bindOutcomeRevisionGateLoader(loader) {
    if (typeof loader !== "function") {
      throw new TypeError("Outcome revision gate loader must be a function");
    }
    outcomeRevisionGateLoader = loader;
  }

  async function resolveCurrentOutcomeRevisionGate(state) {
    const loaded = normalizeOutcomeRevisionGate(await outcomeRevisionGateLoader());
    const previous = normalizeOutcomeRevisionGate(state.outcome_revision_gate);
    if (loaded.revision_token === previous.revision_token) return previous;
    const observedAt = iso(clock(), "outcome gate observation time");
    const effective = loaded.revision_token === null ? loaded : {
      ...loaded,
      latest_known_at:
        Date.parse(loaded.latest_known_at) > Date.parse(observedAt)
          ? loaded.latest_known_at
          : observedAt,
    };
    state.outcome_revision_gate = effective;
    await persistState(state);
    return effective;
  }

  function currentOutcomeRevisionGate() {
    return enqueue(async () => {
      const state = await read();
      return structuredClone(await resolveCurrentOutcomeRevisionGate(state));
    });
  }

  function latest() {
    return enqueue(async () => structuredClone((await read()).inputs.at(-1) ?? null));
  }

  function tail() {
    return enqueue(async () => {
      const state = await read();
      const outcomeRevisionGate = await resolveCurrentOutcomeRevisionGate(state);
      return {
        cursor: state.next_sequence - 1,
        input: structuredClone(state.inputs.at(-1) ?? null),
        outcome_revision_gate: outcomeRevisionGate,
      };
    });
  }

  function all() {
    return enqueue(async () => structuredClone((await read()).inputs));
  }

  function listAfter(cursor = 0, { limit = 100 } = {}) {
    const numericCursor = Number(cursor);
    if (!Number.isSafeInteger(numericCursor) || numericCursor < 0) {
      throw new TypeError("Forecast input cursor must be a non-negative integer");
    }
    if (!Number.isSafeInteger(limit) || limit < 1 || limit > 500) {
      throw new TypeError("Forecast input page limit must be from 1 through 500");
    }
    return enqueue(async () => {
      const state = await read();
      const outcomeRevisionGate = await resolveCurrentOutcomeRevisionGate(state);
      const tailSeq = state.next_sequence - 1;
      const floor = state.inputs[0]?.sequence ?? state.next_sequence;
      const suffixStart = contiguousSuffixStart(state.inputs, tailSeq);
      if (numericCursor > tailSeq) throw resetError("ahead_of_tail", tailSeq);
      if (suffixStart > floor) {
        if (numericCursor < suffixStart - 1) {
          throw resetError("retention_gap", tailSeq);
        }
      } else if (numericCursor < floor - 1) {
        throw resetError("retention_gap", floor - 1);
      }
      const remaining = state.inputs.filter((input) => input.sequence > numericCursor);
      const inputs = remaining.slice(0, limit);
      let expectedSeq = numericCursor + 1;
      for (const input of inputs) {
        if (input.sequence !== expectedSeq) {
          throw resetError("retention_gap", tailSeq);
        }
        expectedSeq += 1;
      }
      const nextCursor = inputs.at(-1)?.sequence ?? numericCursor;
      return {
        inputs: structuredClone(inputs),
        cursor: nextCursor,
        next_cursor: String(nextCursor),
        has_more: remaining.length > inputs.length,
        outcome_revision_gate: outcomeRevisionGate,
      };
    });
  }

  function append(candidate) {
    assertInput(candidate, { allowMissingSequence: true });
    return enqueue(async () => {
      const state = await read();
      if (state.last_input_id === candidate.input_id) {
        return {
          inserted: false,
          input: structuredClone(state.inputs.at(-1)),
        };
      }
      const input = assertInput({
        ...structuredClone(candidate),
        sequence: state.next_sequence,
      });
      state.next_sequence += 1;
      state.last_input_id = input.input_id;
      state.inputs.push(input);
      let trimmed = false;
      if (state.inputs.length > retainedInputs) {
        state.inputs.splice(0, state.inputs.length - retainedInputs);
        trimmed = true;
      }
      await persistState(state, { appendedInput: input, trimmed });
      return { inserted: true, input: structuredClone(input) };
    });
  }

  const stream = {
    retainedInputs,
    all,
    getCursor,
    latest,
    tail,
    listAfter,
    append,
    bindOutcomeRevisionGateLoader,
    currentOutcomeRevisionGate,
  };
  STREAMS_BY_STORE.set(store, stream);
  return stream;
}

export function createForecastInputProjector({
  store,
  config,
  stream = createForecastInputStream(store, {
    retainedInputs:
      config?.runtime?.publication?.forecast_input_retention ??
      DEFAULT_RETAINED_INPUTS,
  }),
  loadOutcomes = () => loadOutcomePublicationProjection(store, config),
} = {}) {
  let projectionTail = Promise.resolve();
  stream.bindOutcomeRevisionGateLoader(async () =>
    notificationOutcomeRevisionGate(await loadOutcomes())
  );

  async function runProject({ snapshot = null, emittedAt = new Date() } = {}) {
    const emitted = iso(emittedAt, "forecast input projection time");
    const outcomeRevisionGate = await stream.currentOutcomeRevisionGate();
    const usable = usableForecastSnapshot(snapshot, emitted);
    if (!usable) {
      return { inserted: false, reason: "forecast_not_eligible" };
    }
    const latestKnownAt = outcomeRevisionGate.latest_known_at;
    if (
      latestKnownAt !== null &&
      Date.parse(usable.prediction.data.knowledge_cutoff) < Date.parse(latestKnownAt)
    ) {
      return { inserted: false, reason: "forecast_precedes_latest_outcome" };
    }
    const prediction = usable.prediction;
    const predictionRef = {
      record_id: prediction.record_id,
      revision: prediction.revision,
    };
    const inputId = `forecast_input_${hashLabel({
      prediction_ref: predictionRef,
      prediction_hash: snapshot.prediction_hash,
    }).slice("sha256:".length)}`;
    const issuedAt = iso(prediction.data.issued_at, "forecast issued_at");
    const maximumDelay =
      config.runtime.publication.probability_alert.max_delivery_delay_minutes *
      60_000;
    const horizonEnd = Date.parse(prediction.data.horizon?.end);
    const expiresAt = new Date(Math.min(
      Date.parse(issuedAt) + maximumDelay,
      horizonEnd,
    )).toISOString();
    return stream.append({
      schema_version: INPUT_SCHEMA_VERSION,
      input_id: inputId,
      prediction_ref: predictionRef,
      prediction_hash: snapshot.prediction_hash,
      issued_at: issuedAt,
      emitted_at: emitted,
      knowledge_cutoff: iso(
        prediction.data.knowledge_cutoff,
        "forecast knowledge_cutoff",
      ),
      expires_at: expiresAt,
      serving_stage: usable.readiness.serving_stage,
      probabilities: forecastHorizonProbabilities(prediction),
      outcome_revision_gate: outcomeRevisionGate,
    });
  }

  function project(options) {
    const operation = projectionTail.then(() => runProject(options));
    projectionTail = operation.catch(() => {});
    return operation;
  }

  return { project, stream };
}

export {
  assertInput as assertForecastInput,
  DEFAULT_RETAINED_INPUTS as DEFAULT_FORECAST_INPUT_RETENTION,
  INPUT_SCHEMA_VERSION as FORECAST_INPUT_SCHEMA_VERSION,
  META_SCHEMA_VERSION as FORECAST_INPUT_META_SCHEMA_VERSION,
  STATE_KEY as FORECAST_INPUT_STATE_KEY,
  STATE_SCHEMA_VERSION as FORECAST_INPUT_STATE_SCHEMA_VERSION,
};
