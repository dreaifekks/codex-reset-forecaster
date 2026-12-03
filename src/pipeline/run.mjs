import { XProvider } from "../providers/x-provider.mjs";
import { XSearchGatewayProvider } from "../providers/x-search-gateway-provider.mjs";
import { HistoricalMonitorProvider } from "../providers/historical-monitor-provider.mjs";
import { RsshubXProvider } from "../providers/rsshub-x-provider.mjs";
import {
  isTransientResetReviewFailure,
  resetReviewPolicy,
  reviewResetClaims,
} from "../semantic-assistance/reset-review.mjs";
import { normalizeNewObservations } from "./extract.mjs";
import { linkEventCandidates } from "./link.mjs";
import {
  adjudicateOutcomes,
  outcomeAdjudicationContract,
} from "./outcomes.mjs";
import { extractorContract } from "../core/extractor-contract.mjs";
import { hashLabel } from "../core/hash.mjs";
import { requiredSourceProviderIds } from "../core/sources.mjs";
import {
  aggregateCoverageWaiting,
  normalizeProviderCoverageWaiting,
} from "../core/coverage-waiting.mjs";

const HOUR_MS = 3_600_000;
const MINUTE_MS = 60_000;
const PROCESS_WATERMARK_META_KEY = "process_watermark";

function providerStateKey(name) {
  return `${name.replaceAll("_", "-")}-provider`;
}

export async function configuredCoverageWaiting(store, config, collection, now) {
  const requiredProviders = new Set(
    config.model.outcome_coverage_providers ?? [],
  );
  const collectionWaiting = Object.values(collection ?? {})
    .filter((entry) =>
      entry?.required === true ||
      (entry?.provider && requiredProviders.has(entry.provider))
    )
    .map((entry) => entry.coverage_waiting);
  const providerWaiting = await Promise.all(
    Object.entries(config.providers ?? {})
      .filter(([, provider]) =>
        provider &&
        typeof provider === "object" &&
        !Array.isArray(provider) &&
        provider.enabled
      )
      .map(async ([name]) => {
        const state = await store.readState(providerStateKey(name), {});
        const waiting = normalizeProviderCoverageWaiting(state.coverage_waiting);
        return waiting && requiredProviders.has(waiting.provider_id)
          ? waiting
          : null;
      }),
  );
  return aggregateCoverageWaiting(
    [...collectionWaiting, ...providerWaiting],
    { now },
  );
}

export function processContractSignature(config, now) {
  const nowMs = new Date(now).getTime();
  const semantic = config.extractor?.semantic_assistance ?? {};
  const resetReviewEnabled =
    config.extractor?.reset_review?.enabled === true &&
    semantic.enabled === true;
  return hashLabel({
    taxonomy_version: config.taxonomy_version ?? null,
    deduplication_version: config.deduplication_version ?? null,
    extractor: extractorContract(config),
    semantic_assistance: {
      enabled: semantic.enabled === true,
      policy_version: semantic.policy_version ?? null,
      model: semantic.model ?? null,
      thinking: semantic.thinking ?? null,
    },
    reset_review: resetReviewEnabled ? resetReviewPolicy(config) : null,
    outcome_adjudication: outcomeAdjudicationContract(config),
    sources: config.sources ?? null,
    live_evidence_policy: config.live_evidence_policy ?? null,
    live_evidence_policy_active: Boolean(
      config.live_evidence_policy?.effective_at &&
      Number.isFinite(nowMs) &&
      nowMs >= Date.parse(config.live_evidence_policy.effective_at),
    ),
  });
}

export function earliestPendingResetReviewRecheckMs(resetReviewState, config) {
  const policy = config.extractor?.reset_review;
  if (!policy?.enabled || !config.extractor?.semantic_assistance?.enabled) {
    return null;
  }
  const reviews = resetReviewState?.reviews ?? {};
  const expectedPolicyHash = hashLabel(resetReviewPolicy(config));
  const refreshMs = Number(policy.refresh_interval_hours ?? 6) * HOUR_MS;
  const transientRetryMs = Number(policy.transient_retry_minutes ?? 10) * MINUTE_MS;
  let earliest = null;
  const consider = (ms) => {
    if (earliest === null || ms < earliest) earliest = ms;
  };
  for (const entry of Object.values(reviews)) {
    if (!entry || entry.disqualified_at) continue;
    if (entry.pending_recheck_after) {
      const recheckMs = Date.parse(entry.pending_recheck_after);
      consider(Number.isFinite(recheckMs) ? recheckMs : 0);
    }
    if (entry.decision === "confirmed") continue;
    if (entry.policy_hash !== expectedPolicyHash) {
      consider(0);
      continue;
    }
    if (entry.response_hash) continue;
    if (entry.attempted_at === null) {
      consider(0);
      continue;
    }
    const previousAttempt =
      entry.attempted_at === undefined ? entry.completed_at : entry.attempted_at;
    const previousMs = Date.parse(previousAttempt);
    if (!Number.isFinite(previousMs)) {
      consider(0);
      continue;
    }
    const cooldownMs = isTransientResetReviewFailure(entry)
      ? transientRetryMs
      : refreshMs;
    consider(previousMs + cooldownMs);
  }
  return earliest;
}

function hasDueResetReviewRetries(resetReviewState, config, nowMs) {
  const earliest = earliestPendingResetReviewRecheckMs(resetReviewState, config);
  return earliest !== null && nowMs >= earliest;
}

async function readCanonicalWatermarks(store) {
  const [raw, signals, candidates, outcomes, audit, cursorGen] = await Promise.all([
    store.recordWatermark("raw_observation"),
    store.recordWatermark("normalized_signal"),
    store.recordWatermark("event_candidate"),
    store.recordWatermark("reset_outcome"),
    typeof store.auditWatermark === "function"
      ? store.auditWatermark()
      : Promise.resolve({ count: 0, max_seq: 0 }),
    store.getMeta("cursor_generation", 0),
  ]);
  return {
    raw_observation: raw,
    normalized_signal: signals,
    event_candidate: candidates,
    reset_outcome: outcomes,
    audit_events: audit,
    cursor_generation: Number(cursorGen ?? 0),
  };
}

function watermarksEqual(left, right) {
  if (!left || !right) return false;
  if (left.cursor_generation !== right.cursor_generation) return false;
  for (const type of [
    "raw_observation",
    "normalized_signal",
    "event_candidate",
    "reset_outcome",
    "audit_events",
  ]) {
    if (
      left[type]?.count !== right[type]?.count ||
      left[type]?.max_seq !== right[type]?.max_seq
    ) {
      return false;
    }
  }
  return true;
}

export async function processRecords(
  store,
  config,
  {
    now = new Date(),
    resetReviewAssessor = null,
    resetReviewClock = undefined,
    fullHistory = false,
  } = {},
) {
  const nowDate = new Date(now);
  const nowMs = nowDate.getTime();
  const supportsWatermark =
    typeof store.recordWatermark === "function" &&
    typeof store.getMeta === "function" &&
    typeof store.setMeta === "function";

  const contractSignature = supportsWatermark
    ? processContractSignature(config, nowDate)
    : null;

  let preWatermarks = null;
  if (supportsWatermark) {
    const [previousWatermark, currentWatermarks, resetReviewState] =
      await Promise.all([
        store.getMeta(PROCESS_WATERMARK_META_KEY, null),
        readCanonicalWatermarks(store),
        config.extractor?.reset_review?.enabled &&
        config.extractor?.semantic_assistance?.enabled
          ? store.readState("reset-review", { reviews: {} })
          : Promise.resolve(null),
      ]);
    preWatermarks = currentWatermarks;
    const resetReviewStateHash = resetReviewState
      ? hashLabel(resetReviewState)
      : null;
    const previousProcessedMs = Date.parse(previousWatermark?.processed_at);
    const hasDueRetries = hasDueResetReviewRetries(
      resetReviewState,
      config,
      nowMs,
    );
    const hasFutureObservations =
      previousWatermark?.processed_at &&
      typeof store.hasRawObservationAfter === "function"
        ? await store.hasRawObservationAfter(previousWatermark.processed_at)
        : false;
    if (
      !fullHistory &&
      previousWatermark &&
      !hasDueRetries &&
      !hasFutureObservations &&
      Number.isFinite(previousProcessedMs) &&
      nowMs >= previousProcessedMs &&
      previousWatermark.contract_signature === contractSignature &&
      previousWatermark.reset_review_state_hash === resetReviewStateHash &&
      watermarksEqual(previousWatermark.watermarks, currentWatermarks)
    ) {
      return {
        short_circuited: true,
        normalized: {
          normalized: 0,
          records: [],
          semantic_assistance: {
            enabled: config.extractor?.semantic_assistance?.enabled === true,
            attempted: 0,
            applied: 0,
            rejected: 0,
            failed: 0,
          },
        },
        resetReview: { reviewed: 0, confirmed: 0, pending: 0 },
        linked: { linked: 0, records: [] },
        outcomes: { adjudicated: 0, records: [] },
      };
    }
  }

  const normalized = await normalizeNewObservations(store, config, { now: nowDate });
  const resetReview = await reviewResetClaims(store, config, {
    now: nowDate,
    fullHistory,
    ...(resetReviewAssessor ? { assessor: resetReviewAssessor } : {}),
    ...(resetReviewClock ? { clock: resetReviewClock } : {}),
  });
  const processedAt = resetReview.completed_at
    ? new Date(Math.max(nowMs, Date.parse(resetReview.completed_at)))
    : nowDate;
  const linked = await linkEventCandidates(store, config, {
    asOf: processedAt,
    evidenceCutoff: nowDate,
  });
  const outcomes = await adjudicateOutcomes(store, config, {
    now: processedAt,
    evidenceCutoff: nowDate,
  });

  if (supportsWatermark) {
    const [postWatermarks, postResetReviewState] = await Promise.all([
      readCanonicalWatermarks(store),
      config.extractor?.reset_review?.enabled &&
      config.extractor?.semantic_assistance?.enabled
        ? store.readState("reset-review", { reviews: {} })
        : Promise.resolve(null),
    ]);
    // processRecords never inserts raw_observation or audit_events and never
    // bumps cursor_generation. If any of those advanced concurrently while
    // this run was executing, do not record postWatermarks as processed so the
    // next round immediately catches up instead of short-circuiting.
    const concurrentExternalAdvance =
      preWatermarks !== null &&
      (
        preWatermarks.raw_observation.count !== postWatermarks.raw_observation.count ||
        preWatermarks.raw_observation.max_seq !== postWatermarks.raw_observation.max_seq ||
        preWatermarks.audit_events.count !== postWatermarks.audit_events.count ||
        preWatermarks.audit_events.max_seq !== postWatermarks.audit_events.max_seq ||
        preWatermarks.cursor_generation !== postWatermarks.cursor_generation
      );
    if (concurrentExternalAdvance) {
      if (typeof store.deleteMeta === "function") {
        await store.deleteMeta(PROCESS_WATERMARK_META_KEY);
      }
    } else {
      await store.setMeta(PROCESS_WATERMARK_META_KEY, {
        contract_signature: processContractSignature(config, processedAt),
        reset_review_state_hash: postResetReviewState
          ? hashLabel(postResetReviewState)
          : null,
        watermarks: postWatermarks,
        processed_at: processedAt.toISOString(),
      });
    }
  }

  return {
    short_circuited: false,
    normalized,
    resetReview,
    linked,
    outcomes,
  };
}

export async function collectConfiguredProviders(store, config, {
  instances = {},
  requiredOnly = false,
} = {}) {
  const collections = {};
  const requiredProviders = new Set(
    requiredSourceProviderIds(config) ?? config.model.outcome_coverage_providers ?? [],
  );
  const descriptors = [];
  const addProvider = (name, providerName, provider, { mutatesCoverage = false } = {}) => {
    descriptors.push({
      name,
      providerName,
      provider,
      required: requiredProviders.has(providerName),
      mutatesCoverage,
    });
  };
  const collectProvider = async ({ name, providerName, provider, required }) => {
    try {
      const providerResult = await provider.collect(store);
      collections[name] = {
        ok: true,
        fetched: true,
        required,
        provider: providerName,
        ...providerResult,
      };
    } catch (error) {
      collections[name] = {
        ok: false,
        fetched: false,
        required,
        provider: providerName,
        error: error.message,
      };
    }
  };
  if (config.providers.x.enabled) {
    addProvider(
      "x",
      "x",
      instances.x ?? new XProvider({ config: config.providers.x, target: config.target }),
      { mutatesCoverage: true },
    );
  }
  if (config.providers.x_search_gateway.enabled) {
    const provider = instances.x_search_gateway ?? new XSearchGatewayProvider({
      config: config.providers.x_search_gateway,
    });
    addProvider(
      "x_search_gateway",
      provider.providerName,
      provider,
    );
  }
  if (config.providers.rsshub_x_timeline.enabled) {
    const provider = instances.rsshub_x_timeline ?? new RsshubXProvider({
      config: config.providers.rsshub_x_timeline,
    });
    addProvider(
      "rsshub_x_timeline",
      provider.providerName,
      provider,
    );
  }
  if (config.providers.historical_monitor.enabled) {
    const provider = instances.historical_monitor ?? new HistoricalMonitorProvider({
      config: config.providers.historical_monitor,
      target: config.target,
      outcomeDefinition: config.outcome_definition,
      evidencePolicy: config.live_evidence_policy,
    });
    addProvider(
      "historical_monitor",
      provider.providerName,
      provider,
      { mutatesCoverage: true },
    );
  }
  const required = descriptors.filter((descriptor) => descriptor.required);
  const optionalCoverage = descriptors.filter((descriptor) =>
    !descriptor.required && descriptor.mutatesCoverage
  );
  const optionalContext = descriptors.filter((descriptor) =>
    !descriptor.required && !descriptor.mutatesCoverage
  );
  for (const descriptor of required) await collectProvider(descriptor);
  if (!requiredOnly) {
    for (const descriptor of optionalCoverage) await collectProvider(descriptor);
    await Promise.all(optionalContext.map(collectProvider));
  }
  return Object.keys(collections).length > 0 ? collections : null;
}
