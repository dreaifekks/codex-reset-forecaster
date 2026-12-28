import assert from "node:assert/strict";
import fs from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import test from "node:test";
import { loadConfig } from "../src/core/config.mjs";
import { extractorContract } from "../src/core/extractor-contract.mjs";
import { hashLabel, makeRecordId } from "../src/core/hash.mjs";
import { createRecord, producer, recordRef } from "../src/core/records.mjs";
import { confirmationIdentityIds, primaryEvidenceAllowed } from "../src/core/sources.mjs";
import { addHours, floorHour, halfOpenRange } from "../src/core/time.mjs";
import { latestSignalsAsOf } from "../src/model/as-of.mjs";
import { latestRecurrenceAnchorAsOf } from "../src/model/authority-timing.mjs";
import { exportTrainingBundle } from "../src/model/dataset-export.mjs";
import { causalWindowLabel } from "../src/model/evaluation.mjs";
import { prepareAsOfFeatureContext } from "../src/model/features.mjs";
import { buildTrainingExamples } from "../src/model/training.mjs";
import { addCoverageAssertion, COVERAGE_ADEQUACY } from "../src/pipeline/coverage.mjs";
import { extractSignal, normalizeNewObservations } from "../src/pipeline/extract.mjs";
import { linkEventCandidates } from "../src/pipeline/link.mjs";
import {
  adjudicateOutcomes,
  buildOutcomeEligibilityContext,
  isEligibleConfirmedOutcome,
} from "../src/pipeline/outcomes.mjs";
import {
  earliestPendingResetReviewRecheckMs,
  processRecords,
} from "../src/pipeline/run.mjs";
import { rawObservationFromItem } from "../src/providers/raw.mjs";
import { loadConfirmedHistoryResults } from "../src/query/history-results.mjs";
import {
  buildResetReviewBundle,
  LEGACY_RESET_REVIEW_POLICY_V2,
  ownResetCompletion,
  pendingResetReviewRanges,
  RESET_REVIEW_POLICY,
  resetReviewEvidenceValid,
  reviewResetClaims,
} from "../src/semantic-assistance/reset-review.mjs";
import { SqliteStore } from "../src/store/sqlite-store.mjs";

const NOW = "2026-09-14T14:00:00.000Z";

async function setup(t, extraOverrides = {}) {
  const directory = await fs.mkdtemp(path.join(os.tmpdir(), "reset-semantic-review-test-"));
  t.after(() => fs.rm(directory, { recursive: true, force: true }));
  const config = await loadConfig({
    configPath: "config/tibo-authority-live.json",
    overrides: {
      runtime: { data_dir: directory, ...(extraOverrides.runtime ?? {}) },
      extractor: {
        semantic_assistance: {
          enabled: true,
          token_file: "/unused-test-token",
          ...(extraOverrides.extractor?.semantic_assistance ?? {}),
        },
        ...(extraOverrides.extractor?.reset_review
          ? { reset_review: extraOverrides.extractor.reset_review }
          : {}),
      },
    },
  });
  const store = await new SqliteStore(directory).init();
  t.after(() => store.close());
  const obs = (id, content, at, relations = [], overrides = {}) =>
    rawObservationFromItem(
      {
        provider_item_id: id,
        canonical_url: `https://x.com/thsottiaux/status/${id}`,
        published_at: at,
        author: {
          identity_id: "person_tibo_sottiaux",
          provider_author_id: "thsottiaux",
          display_handle: "@thsottiaux",
        },
        content: { text: content, media_type: "text/plain", language: "en" },
        native_relations: relations,
        ...overrides,
      },
      {
        providerName: "rsshub_x_timeline",
        providerVersion: "test",
        config: config.providers.rsshub_x_timeline,
        firstSeenAt: at,
        fetchedAt: at,
      },
    );
  const product = obs(
    "2095961185262997556",
    "We are progressing through the rollout of Astra across ChatGPT Work and Codex.",
    "2026-09-04T19:44:22.299Z",
  );
  const parent = obs(
    "2098612714704891959",
    "Hi Astra users. A reset is landing by midnight today.",
    "2026-09-12T03:20:36.181Z",
  );
  const anchor = obs(
    "2098685367058612394",
    "Reset all propagated. Sweet dreams.",
    "2026-09-12T08:09:17.852Z",
    [
      {
        type: "quotes",
        provider_item_id: parent.data.provider_item_id,
        url: parent.data.canonical_url,
      },
    ],
  );
  await store.appendMany([product, parent, anchor]);

  const assessmentV3 = (overrides = {}) => ({
    decision: "confirmed",
    is_platform_codex_scope: true,
    is_banked_or_narrow: false,
    confidence: 0.95,
    reason: "主贴确认全局 Codex 用量重置已生效，上下文指向平台级重置。",
    completion_quote: "Reset all propagated.",
    subject: "Codex",
    ...overrides,
  });

  return { config, store, anchor, parent, product, assessmentV3, obs };
}

test("primary-source cutover preserves old evidence but refuses new reference judgments", async () => {
  const config = await loadConfig({ configPath: "config/tibo-authority-live.json" });
  const policy = config.live_evidence_policy;
  const observation = rawObservationFromItem(
    {
      provider_item_id: "2098685367058612394",
      canonical_url: "https://x.com/thsottiaux/status/2098685367058612394",
      published_at: "2026-09-12T08:09:17.852Z",
      author: { identity_id: "person_tibo_sottiaux" },
      content: {
        media_type: "text/plain",
        text: "We have reset Codex usage limits for all users.",
      },
    },
    {
      providerName: "historical_monitor",
      providerVersion: "test",
      config: {},
      firstSeenAt: "2026-09-12T09:00:00.000Z",
    },
  );
  assert.equal(primaryEvidenceAllowed(observation, config), true);
  assert.ok(extractSignal(observation, config));

  const corrected = structuredClone(observation);
  corrected.created_at = corrected.data.fetched_at = policy.effective_at;
  assert.equal(primaryEvidenceAllowed(corrected, config), false);
  assert.equal(extractSignal(corrected, config), null);

  corrected.data.ingest_provider = "rsshub_x_timeline";
  corrected.record_id = "obs_rss_primary";
  assert.ok(extractSignal(corrected, config));

  const referenceParent = structuredClone(observation);
  referenceParent.record_id = "obs_reference_parent";
  referenceParent.data.canonical_url = "https://x.com/thsottiaux/status/2098612714704891959";
  corrected.data.native_relations = [
    { type: "quotes", provider_item_id: "2098612714704891959" },
  ];
  const bundle = buildResetReviewBundle(
    corrected,
    [observation, corrected, referenceParent],
    config,
    policy.effective_at,
  );
  assert.ok(
    bundle.evidence.every((item) => item.observation_ref.record_id === corrected.record_id),
  );
  assert.equal(primaryEvidenceAllowed(observation, config, policy.effective_at), false);
});

test("authority-reset-review/3 confirms a source-backed completion, preserves live knowledge time, and caches unchanged bundles", async (t) => {
  const { config, store, anchor, assessmentV3 } = await setup(t);
  let calls = 0;
  const assessor = {
    requestContent: async () => {
      calls += 1;
      return JSON.stringify(assessmentV3());
    },
  };

  const result = await reviewResetClaims(store, config, {
    now: NOW,
    clock: () => NOW,
    assessor,
  });
  assert.equal(result.confirmed, 1);
  assert.equal(calls, 1);

  const [signal] = await store.all("normalized_signal");
  assert.equal(signal.data.available_at, NOW);
  assert.equal(signal.data.extraction.reset_review.policy_version, RESET_REVIEW_POLICY);
  assert.equal(signal.data.extraction.reset_review.is_platform_codex_scope, true);
  assert.equal(signal.data.extraction.reset_review.is_banked_or_narrow, false);
  assert.equal(signal.data.extraction.reset_review.completion_quote, "Reset all propagated.");
  assert.equal(signal.data.extraction.reset_review.citations.length, 1);
  assert.deepEqual(latestSignalsAsOf([signal], "2026-09-13T00:00:00Z"), []);

  await linkEventCandidates(store, config, { asOf: new Date(NOW) });
  await adjudicateOutcomes(store, config, { now: new Date(NOW) });
  const [outcome] = await store.all("reset_outcome");
  assert.equal(outcome.data.status, "confirmed");
  assert.equal(outcome.data.occurred_time_range.start, "2026-09-12T08:00:00.000Z");
  assert.equal(outcome.data.known_at, NOW);
  assert.equal(outcome.data.replay_available_at, null);

  const observations = await store.all("raw_observation");
  const context = buildOutcomeEligibilityContext({
    observations,
    signals: [signal],
    config,
  });
  assert.equal(isEligibleConfirmedOutcome(outcome, context), true);

  const history = await loadConfirmedHistoryResults(store, config);
  assert.equal(history.length, 1);
  assert.equal(history[0].source.canonical_url, anchor.data.canonical_url);

  // Forged completion quote fails verification
  const forged = structuredClone(signal.data.extraction.reset_review);
  forged.completion_quote = "Invented completion statement";
  assert.equal(resetReviewEvidenceValid(forged, anchor, observations, config), false);

  // Unchanged evidence does not re-call LLM
  await reviewResetClaims(store, config, {
    now: "2026-09-14T21:00:00Z",
    clock: () => NOW,
    assessor,
  });
  assert.equal(calls, 1, "unchanged evidence must not repeatedly call AI");
});

test("bundle deduplicates cross-provider copies, excludes future observations, and flags missing native parent", async (t) => {
  const { config, store, anchor, parent, product, obs } = await setup(t);
  const records = await store.all("raw_observation");
  const mirror = structuredClone(anchor);
  mirror.record_id = "obs_mirror";
  mirror.data.ingest_provider = "historical_monitor";
  mirror.data.native_relations = [];
  const future = structuredClone(product);
  future.record_id = "obs_future";
  future.revision = 2;
  future.data.fetched_at = "2026-09-15T00:00:00Z";

  const bundle = buildResetReviewBundle(anchor, [...records, mirror, future], config, NOW);
  assert.deepEqual(bundle.anchor_ref, recordRef(anchor));
  assert.equal(bundle.incomplete, false);
  assert.equal(
    bundle.evidence.filter((e) => e.status_id === anchor.data.provider_item_id).length,
    1,
  );
  assert.ok(bundle.evidence.some((e) => e.observation_ref.record_id === parent.record_id));
  assert.ok(!bundle.evidence.some((e) => e.observation_ref.record_id === future.record_id));

  // Missing immediate native parent on short context-dependent anchor marks incomplete=true
  const replyWithoutParent = obs(
    "2098699999999999999",
    "All done.",
    "2026-09-12T08:15:00.000Z",
    [{ type: "in_reply_to", provider_item_id: "2098699999999999000" }],
  );
  const incompleteBundle = buildResetReviewBundle(
    replyWithoutParent,
    [replyWithoutParent],
    config,
    NOW,
  );
  assert.equal(incompleteBundle.incomplete, true);
});

test("pending or narrow/non-Codex LLM verdict stays pending and censors negative training labels", async (t) => {
  const { config, store, assessmentV3 } = await setup(t);
  const assessor = {
    requestContent: async () =>
      JSON.stringify(
        assessmentV3({
          decision: "confirmed",
          is_platform_codex_scope: false,
          reason: "无法确认是否覆盖 Codex 平台全体用户。",
        }),
      ),
  };
  const result = await reviewResetClaims(store, config, {
    now: NOW,
    clock: () => NOW,
    assessor,
  });
  assert.equal(result.pending, 1);
  assert.equal(result.confirmed, 0);

  const signals = await store.all("normalized_signal");
  const ranges = pendingResetReviewRanges(signals);
  assert.equal(ranges.length, 1);
  assert.equal(
    causalWindowLabel("2026-09-12T05:00:00Z", "2026-09-12T09:00:00Z", [], [], ranges),
    null,
  );
  assert.equal(
    pendingResetReviewRanges(latestSignalsAsOf(signals, "2026-09-13T00:00:00Z")).length,
    0,
  );

  await linkEventCandidates(store, config, { asOf: new Date(NOW) });
  await adjudicateOutcomes(store, config, { now: new Date(NOW) });
  assert.deepEqual(await store.all("reset_outcome"), []);

  const training = await buildTrainingExamples(store, config, {
    trainingCutoff: new Date(NOW),
    coverageIntervals: [{ start: "2026-09-12T05:00:00Z", end: "2026-09-12T10:00:00Z" }],
    coverageAssertionRecords: null,
  });
  assert.equal(training.negativeCount, 1);
  assert.equal(training.censoredSlotCount, 4);
});

test("ownResetCompletion and resetReviewEvidenceValid enforce hard-fact guards (scope, banked, negation, non-exact, contradiction)", async (t) => {
  // Clause-level pre-filter checks
  assert.equal(
    ownResetCompletion("We have reset Codex usage limits for all users. Tomorrow we reset again."),
    true,
  );
  assert.equal(ownResetCompletion("Here is a gift and reset. Enjoy!"), true);
  assert.equal(ownResetCompletion("Reset all propagated.", true), true);
  assert.equal(ownResetCompletion("All done.", true), true);

  for (const rejectedText of [
    "If all reset for everyone, enjoy Codex.",
    "We will have reset Codex tomorrow.",
    "We have not reset Codex usage limits.",
    "Your banked reset has been processed.",
    "All reset for Pro users.",
    "All reset for users in the EU.",
    "ChatGPT Plus usage limits have been reset.",
    "Well done team on shipping the release!",
  ]) {
    assert.equal(ownResetCompletion(rejectedText, true), false, `should reject: ${rejectedText}`);
  }

  // Hard-fact evidence verification checks
  const { config, store, anchor, assessmentV3, obs } = await setup(t);
  await reviewResetClaims(store, config, {
    now: NOW,
    clock: () => NOW,
    assessor: { requestContent: async () => JSON.stringify(assessmentV3()) },
  });
  const [signal] = await store.all("normalized_signal");
  const review = signal.data.extraction.reset_review;
  const records = await store.all("raw_observation");

  // Non-exact media_type rejected
  const summaryAnchor = structuredClone(anchor);
  summaryAnchor.data.content.media_type = "application/vnd.x-search-summary+text";
  assert.equal(resetReviewEvidenceValid(review, summaryAnchor, records, config), false);

  // Narrow / banked / negated / non-Codex anchor text rejected even if quote matches
  for (const badBody of [
    "My usage has reset after using a banked reset. Reset all propagated.",
    "All reset for Pro users. Reset all propagated.",
    "We have not reset usage. Reset all propagated.",
    "ChatGPT Plus usage reset. Reset all propagated.",
  ]) {
    const edited = structuredClone(anchor);
    edited.data.content.text = badBody;
    assert.equal(resetReviewEvidenceValid(review, edited, records, config), false, badBody);
  }

  // Low confidence or false boolean flags rejected
  assert.equal(
    resetReviewEvidenceValid({ ...review, confidence: 0.4 }, anchor, records, config),
    false,
  );
  assert.equal(
    resetReviewEvidenceValid({ ...review, is_banked_or_narrow: true }, anchor, records, config),
    false,
  );

  // Later authority cancellation invalidates confirmation
  const cancellation = obs(
    "2098690000000000001",
    "Actually the reset was cancelled and not completed.",
    "2026-09-12T08:30:00.000Z",
  );
  assert.equal(
    resetReviewEvidenceValid(review, anchor, [...records, cancellation], config),
    false,
  );

  // Pre-anchor rhetorical "won't reset" does NOT invalidate a later completion
  const preRhetorical = obs(
    "2098600000000000001",
    "No global reset earlier this week, hold tight.",
    "2026-09-12T01:00:00.000Z",
  );
  assert.equal(
    resetReviewEvidenceValid(review, anchor, [...records, preRhetorical], config),
    true,
  );
});

test("cooldowns, transient retry, budget limit, malformed JSON, and pending_recheck_after behave cleanly", async (t) => {
  const { config, store, anchor, parent, assessmentV3, obs } = await setup(t, {
    extractor: {
      reset_review: {
        maximum_reviews_per_run: 1,
        transient_retry_minutes: 10,
        refresh_interval_hours: 6,
      },
    },
  });

  // 1. Malformed JSON fails closed without crashing
  const malformed = await reviewResetClaims(store, config, {
    now: NOW,
    clock: () => NOW,
    assessor: { requestContent: async () => "not-json{{" },
  });
  assert.equal(malformed.reviewed, 1);
  assert.equal(malformed.pending, 1);

  // 2. Transient failure retries after 10 minutes
  const tPlus5m = new Date(Date.parse(NOW) + 5 * 60_000).toISOString();
  let calls = 0;
  const okAssessor = {
    requestContent: async () => {
      calls += 1;
      return JSON.stringify(assessmentV3());
    },
  };
  await reviewResetClaims(store, config, { now: tPlus5m, clock: () => tPlus5m, assessor: okAssessor });
  assert.equal(calls, 0, "must respect transient_retry_minutes cooldown");

  const tPlus11m = new Date(Date.parse(NOW) + 11 * 60_000).toISOString();
  const retried = await reviewResetClaims(store, config, {
    now: tPlus11m,
    clock: () => tPlus11m,
    assessor: okAssessor,
  });
  assert.equal(calls, 1);
  assert.equal(retried.confirmed, 1);

  // 3. Budget overflow: add two new candidate anchors, only 1 is reviewed per run
  const a1 = obs(
    "2098700000000000001",
    "All reset propagated now.",
    "2026-09-13T10:00:00.000Z",
    [{ type: "quotes", provider_item_id: parent.data.provider_item_id }],
  );
  const a2 = obs(
    "2098700000000000002",
    "All reset propagated again.",
    "2026-09-13T12:00:00.000Z",
    [{ type: "quotes", provider_item_id: parent.data.provider_item_id }],
  );
  await store.appendMany([a1, a2]);
  const tBudget = "2026-09-14T15:00:00.000Z";
  let budgetCalls = 0;
  const budgetRes = await reviewResetClaims(store, config, {
    now: tBudget,
    clock: () => tBudget,
    assessor: {
      requestContent: async () => {
        budgetCalls += 1;
        return JSON.stringify(
          assessmentV3({
            decision: "pending",
            confidence: 0.4,
            completion_quote: "",
            reason: "待补充上下文。",
          }),
        );
      },
    },
  });
  assert.equal(budgetCalls, 1);
  assert.equal(budgetRes.reviewed, 1);
  assert.equal(budgetRes.pending, 2);

  // 4. New evidence arriving during refresh cooldown records pending_recheck_after
  const followUp = obs(
    "2098700000000000003",
    "Codex reset update for everyone.",
    "2026-09-13T12:15:00.000Z",
  );
  await store.append(followUp);
  const tDuringCooldown = "2026-09-14T16:00:00.000Z";
  await reviewResetClaims(store, config, {
    now: tDuringCooldown,
    clock: () => tDuringCooldown,
    assessor: {
      requestContent: async () =>
        JSON.stringify(
          assessmentV3({
            decision: "pending",
            confidence: 0.4,
            completion_quote: "",
            reason: "待补充。",
          }),
        ),
    },
  });
  const cache = await store.readState("reset-review", { reviews: {} });
  const pendingRecheckMs = earliestPendingResetReviewRecheckMs(cache, config);
  assert.ok(Number.isFinite(pendingRecheckMs));
  assert.ok(cache.reviews[a2.data.provider_item_id]?.pending_recheck_after);
  assert.ok(anchor.data.provider_item_id in cache.reviews);
});

test("late-arriving clarifying future self-reply withdraws prior confirmation while >14d eligible confirmation stays intact", async (t) => {
  const { config, store, anchor, assessmentV3, obs } = await setup(t);
  await reviewResetClaims(store, config, {
    now: NOW,
    clock: () => NOW,
    assessor: { requestContent: async () => JSON.stringify(assessmentV3()) },
  });

  // Clearing cache after >14 days must NOT withdraw an eligible confirmed signal
  await store.writeState("reset-review", { reviews: {} });
  const laterNow = "2026-10-10T14:00:00.000Z";
  const noopRes = await reviewResetClaims(store, config, {
    now: laterNow,
    clock: () => laterNow,
    assessor: {
      requestContent: async () => {
        throw new Error("should_not_call_llm");
      },
    },
  });
  assert.equal(noopRes.pending, 0);
  const latestBeforeReply = (await store.all("normalized_signal"))[0];
  assert.equal(latestBeforeReply.data.claim.phase, "completed");

  // Late-arriving clarifying self-reply ("landing by midnight") disqualifies and withdraws confirmation
  const clarifyingReply = obs(
    "2098685367058612999",
    "Clarifying: the reset is rolling out within the next 3 hours.",
    "2026-09-12T08:25:00.000Z",
    [
      {
        type: "in_reply_to",
        provider_item_id: anchor.data.provider_item_id,
        url: anchor.data.canonical_url,
      },
    ],
  );
  await store.append(clarifyingReply);
  const withdrawNow = "2026-10-10T15:00:00.000Z";
  const withdrawRes = await reviewResetClaims(store, config, {
    now: withdrawNow,
    clock: () => withdrawNow,
    assessor: {
      requestContent: async () => {
        throw new Error("should_not_call_llm");
      },
    },
  });
  assert.equal(withdrawRes.pending, 1);
  const afterSignals = await store.all("normalized_signal");
  assert.ok(afterSignals.some((s) => s.data.extraction.reset_review?.decision === "pending"));
});

test("deterministic rule-extractor confirmation skips LLM call and handles multi-product scope", async (t) => {
  const { config, store, obs } = await setup(t);
  const directAnchor = obs(
    "2098800000000000001",
    "We have reset Codex and ChatGPT usage limits across all paid plans.",
    "2026-09-13T18:00:00.000Z",
  );
  await store.append(directAnchor);
  let llmCalls = 0;
  await processRecords(store, config, {
    now: new Date(NOW),
    resetReviewAssessor: {
      requestContent: async () => {
        llmCalls += 1;
        return JSON.stringify({
          decision: "confirmed",
          is_platform_codex_scope: true,
          is_banked_or_narrow: false,
          confidence: 0.95,
          reason: "确认。",
          completion_quote: "Reset all propagated.",
        });
      },
    },
  });
  // Only the setup's ambiguous anchor calls LLM; directAnchor is confirmed deterministically.
  assert.equal(llmCalls, 1);
  const outcomes = await store.all("reset_outcome");
  assert.equal(outcomes.filter((o) => o.data.status === "confirmed").length, 2);
});

test("authority-reset-review/2 confirmed records stay read-only valid before reprocess and carry forward to v3 with zero LLM calls", async (t) => {
  const { config, store, anchor, parent, product } = await setup(t);
  const anchorPublished = anchor.data.published_at;
  const legacyCompletedAt = "2026-09-12T08:15:00.000Z";
  const legacyPolicyHash = hashLabel({ legacy: "authority-reset-review/2-prod-policy" });
  const legacyExtractorHash = hashLabel({ legacy: "0.3.7-extractor-contract" });
  const occurred = halfOpenRange(
    floorHour(anchorPublished),
    addHours(floorHour(anchorPublished), 1),
    "interval_observed",
    "authority completion notification hour",
  );

  // Seed an authentic pre-refactor authority-reset-review/2 confirmed signal + candidate + outcome
  const legacyReviewV2 = {
    policy_version: LEGACY_RESET_REVIEW_POLICY_V2,
    policy_hash: legacyPolicyHash,
    model: "deepseek-flash",
    decision: "confirmed",
    subject: "Astra",
    confidence: 0.95,
    reason: "历史 v2 已确认：完成声明引用同次预告并确认 Codex 范围。",
    knowledge_cutoff: legacyCompletedAt,
    completed_at: legacyCompletedAt,
    input_hash: hashLabel({ legacy_input: anchor.record_id }),
    response_hash: hashLabel({ legacy_response: "confirmed-v2" }),
    citations: [
      {
        observation_ref: recordRef(anchor),
        quote: "Reset all propagated.",
        purpose: "completion",
      },
      {
        observation_ref: recordRef(parent),
        quote: parent.data.content.text,
        purpose: "scope",
      },
      {
        observation_ref: recordRef(product),
        quote: product.data.content.text,
        purpose: "product",
      },
    ],
    window: halfOpenRange(
      addHours(floorHour(anchorPublished), -12),
      addHours(floorHour(anchorPublished), 1),
      "unknown",
      "unresolved authority reset window",
    ),
  };

  const legacySignalV2 = createRecord({
    recordType: "normalized_signal",
    naturalKey: `authority-reset-review:${anchor.data.provider_item_id}:${legacyPolicyHash}`,
    createdAt: legacyCompletedAt,
    producer: producer("rule-claim-extractor", "0.3.7", {
      semantic_policy_hash: legacyExtractorHash,
    }),
    data: {
      observation_refs: [recordRef(anchor), recordRef(parent), recordRef(product)],
      available_at: legacyCompletedAt,
      taxonomy_version: config.taxonomy_version,
      claim: {
        event_type: "quota_reset",
        phase: "completed",
        stance: "supports",
        scope: config.target,
        asserted_time_range: occurred,
        author_certainty: "explicit",
      },
      provenance: {
        source_identity_id: "person_tibo_sottiaux",
        source_role: "product_lead",
        root_evidence_id: `x_post:${anchor.data.provider_item_id}`,
        derivation: "primary_statement",
        independence_group_id: makeRecordId("ind", `x_post:${anchor.data.provider_item_id}`),
        feature_eligible: true,
        selection_bias: null,
        source_published_at: anchorPublished,
        first_seen_at: anchor.data.first_seen_at,
        recency_basis: "source_publication",
        canonical_source_url: anchor.data.canonical_url,
      },
      extraction: {
        model: config.extractor.model,
        model_version: "0.3.7",
        prompt_version: config.extractor.prompt_version,
        semantic_policy_hash: legacyExtractorHash,
        confidence: 0.95,
        reset_review: legacyReviewV2,
      },
    },
  });

  await store.append(legacySignalV2);
  await linkEventCandidates(store, config, { asOf: new Date(legacyCompletedAt) });
  await adjudicateOutcomes(store, config, { now: new Date(legacyCompletedAt) });
  const [legacyOutcome] = await store.all("reset_outcome");
  assert.ok(legacyOutcome, "v2 signal must link and adjudicate to a confirmed reset_outcome");
  assert.equal(legacyOutcome.data.status, "confirmed");

  // 1. Read-only compatibility BEFORE any reprocess: v2 review & outcome stay valid and visible
  const observations = await store.all("raw_observation");
  assert.equal(resetReviewEvidenceValid(legacyReviewV2, anchor, observations, config), true);
  const eligibilityCtx = buildOutcomeEligibilityContext({
    observations,
    signals: [legacySignalV2],
    config,
  });
  assert.equal(isEligibleConfirmedOutcome(legacyOutcome, eligibilityCtx), true);

  const historyBefore = await loadConfirmedHistoryResults(store, config);
  assert.equal(historyBefore.length, 1);
  assert.equal(historyBefore[0].source.canonical_url, anchor.data.canonical_url);

  // 2. Carry-forward under v3 reviewResetClaims requires ZERO LLM calls (even when API returns 503!)
  let llmCalls = 0;
  const failingAssessor = {
    requestContent: async () => {
      llmCalls += 1;
      throw new Error("HTTP 503 upstream unavailable");
    },
  };
  const carryRes = await reviewResetClaims(store, config, {
    now: NOW,
    clock: () => NOW,
    assessor: failingAssessor,
  });
  assert.equal(llmCalls, 0, "v2 confirmed review must carry forward with ZERO LLM calls");
  assert.equal(carryRes.confirmed, 1);
  assert.equal(carryRes.reviewed, 0);

  const allSignals = await store.all("normalized_signal");
  const carriedV3 = allSignals.find(
    (s) => s.data.extraction?.reset_review?.policy_version === RESET_REVIEW_POLICY,
  );
  assert.ok(carriedV3, "must append carried-forward authority-reset-review/3 signal");
  assert.equal(carriedV3.data.claim.phase, "completed");
  assert.equal(carriedV3.data.extraction.reset_review.completion_quote, "Reset all propagated.");
  assert.equal(carriedV3.data.extraction.reset_review.is_platform_codex_scope, true);
  assert.equal(carriedV3.data.extraction.reset_review.is_banked_or_narrow, false);

  await linkEventCandidates(store, config, { asOf: new Date(NOW) });
  await adjudicateOutcomes(store, config, { now: new Date(NOW) });
  const historyAfter = await loadConfirmedHistoryResults(store, config);
  assert.equal(historyAfter.length, 1);
  assert.equal(historyAfter[0].source.canonical_url, anchor.data.canonical_url);
});

test("legacy extractor + authority-reset-review/2 outcome (>30d old) stays valid across extractor upgrade with LLM disabled in features, training, and processRecords", async (t) => {
  const directory = await fs.mkdtemp(path.join(os.tmpdir(), "reset-v2-upgrade-compat-"));
  t.after(() => fs.rm(directory, { recursive: true, force: true }));
  const store = await new SqliteStore(directory).init();
  t.after(() => store.close());

  const oldConfig = await loadConfig({
    configPath: "config/tibo-authority-live.json",
    overrides: {
      runtime: { data_dir: directory },
      extractor: {
        model_version: "0.3.7",
        prompt_version: "reset-extract/rules-0.3.7",
        semantic_assistance: { enabled: false },
      },
      model: { outcome_coverage_providers: ["demo"] },
    },
  });
  const upgradedConfig = await loadConfig({
    configPath: "config/tibo-authority-live.json",
    overrides: {
      runtime: { data_dir: directory },
      extractor: {
        model_version: "0.3.8",
        prompt_version: "reset-extract/rules-0.3.8",
        semantic_assistance: { enabled: false },
      },
      model: { outcome_coverage_providers: ["demo"] },
    },
  });

  const makeObs = (id, content, at, relations = []) =>
    rawObservationFromItem(
      {
        provider_item_id: id,
        canonical_url: `https://x.com/thsottiaux/status/${id}`,
        published_at: at,
        author: {
          identity_id: "person_tibo_sottiaux",
          provider_author_id: "thsottiaux",
          display_handle: "@thsottiaux",
        },
        content: { text: content, media_type: "text/plain", language: "en" },
        native_relations: relations,
      },
      {
        providerName: "rsshub_x_timeline",
        providerVersion: "test",
        config: oldConfig.providers.rsshub_x_timeline,
        firstSeenAt: at,
        fetchedAt: at,
      },
    );

  // Anchor is 40 days before UPGRADE_NOW (> 30 days, well beyond 14-day lookback_days).
  const upgradeNow = "2026-09-14T14:00:00.000Z";
  const midHistoryCutoff = "2026-08-25T12:00:00.000Z";
  const anchorPublished = "2026-08-05T08:09:17.852Z";
  const legacyCompletedAt = "2026-08-05T08:15:00.000Z";

  const product = makeObs(
    "2095001185262997556",
    "We are progressing through the rollout of Astra across ChatGPT Work and Codex.",
    "2026-08-01T19:44:22.299Z",
  );
  const parent = makeObs(
    "2095612714704891959",
    "Hi Astra users. A reset is landing by midnight today.",
    "2026-08-05T03:20:36.181Z",
  );
  const anchor = makeObs(
    "2095685367058612394",
    "Reset all propagated. Sweet dreams.",
    anchorPublished,
    [
      {
        type: "quotes",
        provider_item_id: parent.data.provider_item_id,
        url: parent.data.canonical_url,
      },
    ],
  );
  await store.appendMany([product, parent, anchor]);

  for (const [start, end] of [
    ["2026-07-15T00:00:00.000Z", midHistoryCutoff],
    [midHistoryCutoff, upgradeNow],
  ]) {
    const manifest = {
      method: "verified_source_exhaustion",
      exhausted_at: end,
      start,
      end,
    };
    const manifestHash = hashLabel(manifest);
    const manifestRef = await store.writeBlob("coverage-test", manifestHash, manifest);
    await addCoverageAssertion(store, {
      provider: "demo",
      start,
      end,
      mode: "verified_complete",
      adequacy: COVERAGE_ADEQUACY.NEGATIVE_LABEL_ELIGIBLE,
      evidenceRefs: [{
        kind: "complete_poll",
        ref: manifestRef,
        sha256: manifestHash,
        method: manifest.method,
        exhausted_at: manifest.exhausted_at,
      }],
      assertedAt: end,
    });
  }

  // Seed legacy 0.3.7 + authority-reset-review/2 confirmed signal and adjudicate under oldConfig.
  const legacyPolicyHash = hashLabel({ legacy: "authority-reset-review/2-prod-policy" });
  const oldExtractor = extractorContract(oldConfig);
  const occurred = halfOpenRange(
    floorHour(anchorPublished),
    addHours(floorHour(anchorPublished), 1),
    "interval_observed",
    "authority completion notification hour",
  );
  const legacyReviewV2 = {
    policy_version: LEGACY_RESET_REVIEW_POLICY_V2,
    policy_hash: legacyPolicyHash,
    model: "deepseek-flash",
    decision: "confirmed",
    subject: "Astra",
    confidence: 0.95,
    reason: "历史 v2 已确认：完成声明引用同次预告并确认 Codex 范围。",
    knowledge_cutoff: legacyCompletedAt,
    completed_at: legacyCompletedAt,
    input_hash: hashLabel({ legacy_input: anchor.record_id }),
    response_hash: hashLabel({ legacy_response: "confirmed-v2-old" }),
    citations: [
      {
        observation_ref: recordRef(anchor),
        quote: "Reset all propagated.",
        purpose: "completion",
      },
    ],
    window: halfOpenRange(
      addHours(floorHour(anchorPublished), -12),
      addHours(floorHour(anchorPublished), 1),
      "unknown",
      "unresolved authority reset window",
    ),
  };
  const legacySignalV2 = createRecord({
    recordType: "normalized_signal",
    naturalKey: `authority-reset-review:${anchor.data.provider_item_id}:${legacyPolicyHash}`,
    createdAt: legacyCompletedAt,
    producer: producer("rule-claim-extractor", oldExtractor.model_version, {
      semantic_policy_hash: oldExtractor.semantic_policy_hash,
    }),
    data: {
      observation_refs: [recordRef(anchor), recordRef(parent), recordRef(product)],
      available_at: legacyCompletedAt,
      taxonomy_version: oldConfig.taxonomy_version,
      claim: {
        event_type: "quota_reset",
        phase: "completed",
        stance: "supports",
        scope: oldConfig.target,
        asserted_time_range: occurred,
        author_certainty: "explicit",
      },
      provenance: {
        source_identity_id: "person_tibo_sottiaux",
        source_role: "product_lead",
        root_evidence_id: `x_post:${anchor.data.provider_item_id}`,
        derivation: "primary_statement",
        independence_group_id: makeRecordId("ind", `x_post:${anchor.data.provider_item_id}`),
        feature_eligible: true,
        selection_bias: null,
        source_published_at: anchorPublished,
        first_seen_at: anchor.data.first_seen_at,
        recency_basis: "source_publication",
        canonical_source_url: anchor.data.canonical_url,
      },
      extraction: {
        model: oldExtractor.model,
        model_version: oldExtractor.model_version,
        prompt_version: oldExtractor.prompt_version,
        semantic_policy_hash: oldExtractor.semantic_policy_hash,
        confidence: 0.95,
        reset_review: legacyReviewV2,
      },
    },
  });
  await store.append(legacySignalV2);
  await linkEventCandidates(store, oldConfig, { asOf: new Date(legacyCompletedAt) });
  await adjudicateOutcomes(store, oldConfig, { now: new Date(legacyCompletedAt) });

  const assertFeatureAndBundleValid = async (cutoffIso, label) => {
    const [signals, outcomes, observations] = await Promise.all([
      store.all("normalized_signal", { latestOnly: false }),
      store.all("reset_outcome", { latestOnly: false }),
      store.all("raw_observation", { latestOnly: false }),
    ]);
    const featureCtx = prepareAsOfFeatureContext({
      config: upgradedConfig,
      knowledgeCutoff: cutoffIso,
      signals,
      outcomes,
      observations,
      confirmationIdentityIds: confirmationIdentityIds(upgradedConfig),
      expectedExtractor: extractorContract(upgradedConfig),
      targetScope: upgradedConfig.target,
    });
    assert.equal(featureCtx.knownOutcomes.length, 1, `${label}: knownOutcomes.length`);

    const recurrence = latestRecurrenceAnchorAsOf({
      signals,
      observations,
      outcomes,
      config: upgradedConfig,
      knowledgeCutoff: cutoffIso,
    });
    assert.ok(recurrence, `${label}: latestRecurrenceAnchorAsOf must find outcome`);

    const bundleDir = await fs.mkdtemp(path.join(os.tmpdir(), "reset-v2-bundle-"));
    try {
      await exportTrainingBundle(store, upgradedConfig, {
        outputDir: bundleDir,
        now: new Date(cutoffIso),
      });
      const dataset = JSON.parse(
        await fs.readFile(path.join(bundleDir, "train_dataset.json"), "utf8"),
      );
      assert.equal(dataset.event_intervals.length, 1, `${label}: event_intervals.length`);
      const excerptOutcomes = JSON.parse(
        await fs.readFile(path.join(bundleDir, "canonical_excerpt/outcomes.json"), "utf8"),
      );
      assert.equal(excerptOutcomes.length, 1, `${label}: canonical_excerpt outcomes`);
    } finally {
      await fs.rm(bundleDir, { recursive: true, force: true });
    }
  };

  // 1. Read-only BEFORE any re-extraction under upgraded 0.3.8 config
  await assertFeatureAndBundleValid(upgradeNow, "read-only before re-extraction");

  // 2. After deterministic re-extraction alone (creates newer 0.3.8 signal that would shadow v2)
  await normalizeNewObservations(store, upgradedConfig, { now: new Date(upgradeNow) });
  await assertFeatureAndBundleValid(upgradeNow, "after deterministic re-extraction shadowing v2");

  // 3. Full processRecords with LLM disabled and >30d anchor carries forward v2 -> v3 with zero LLM calls
  let llmCalls = 0;
  const processed = await processRecords(store, upgradedConfig, {
    now: new Date(upgradeNow),
    fullHistory: false,
    resetReviewAssessor: {
      requestContent: async () => {
        llmCalls += 1;
        throw new Error("must_not_call_llm_when_disabled");
      },
    },
  });
  assert.equal(llmCalls, 0, "external LLM must never be invoked");
  assert.equal(processed.resetReview.confirmed, 1);
  assert.equal(processed.resetReview.reviewed, 0);

  const carriedV3 = (await store.all("normalized_signal")).find(
    (s) =>
      s.data.extraction?.reset_review?.policy_version === RESET_REVIEW_POLICY &&
      s.data.extraction?.model_version === "0.3.8",
  );
  assert.ok(carriedV3, "must carry forward >30d v2 confirmed review to v3 under 0.3.8");
  assert.equal(carriedV3.data.claim.phase, "completed");

  // Both post-reprocess live cutoff AND pre-reprocess mid-history cutoff preserve the outcome
  await assertFeatureAndBundleValid(upgradeNow, "after processRecords at upgradeNow");
  await assertFeatureAndBundleValid(midHistoryCutoff, "after processRecords at historical cutoff");
});

test("ownResetCompletion recognizes colloquial post-Dec-3 authority completions and rejects false candidates", () => {
  const cases = [
    {
      text: "Happy GPT-6.3 Astra day. Reset landed.",
      withoutContext: true,
      withContext: true,
    },
    {
      text: "Back to 100%. What will you do this weekend?",
      withoutContext: false,
      withContext: true,
    },
    {
      text: "Mostly propagated. Second reset landing tomorrow by 4pm PST. Enjoy the holidays.",
      withoutContext: false,
      withContext: true,
    },
    {
      text: "@YvonneL_YL Was stuck, got through",
      withoutContext: false,
      withContext: true,
    },
    {
      text: "At 4pm PST today, something was pressed. It takes 10-15 minutes for the world to notice.",
      withoutContext: false,
      withContext: true,
    },
    {
      text: "Back to 100% by 4pm PST.",
      withoutContext: false,
      withContext: false,
    },
    {
      text: "My phone battery is back to 100%.",
      withoutContext: false,
      withContext: false,
    },
    {
      text: "Reset landed for Pro only.",
      withoutContext: false,
      withContext: false,
    },
    {
      text: "Should be all set in 2 hours.",
      withoutContext: false,
      withContext: false,
    },
    {
      text: "Give it 15 mins, should be all set.",
      withoutContext: false,
      withContext: false,
    },
    {
      text: "Back to 100% in the next 2 hours.",
      withoutContext: false,
      withContext: false,
    },
    {
      text: "Back to 100% in 10-15 minutes.",
      withoutContext: false,
      withContext: false,
    },
    {
      text: "Back to 100% in an hour.",
      withoutContext: false,
      withContext: false,
    },
    {
      text: "Pro-only reset landed.",
      withoutContext: false,
      withContext: false,
    },
  ];
  for (const entry of cases) {
    assert.equal(ownResetCompletion(entry.text, false), entry.withoutContext, `${entry.text} (no context)`);
    assert.equal(ownResetCompletion(entry.text, true), entry.withContext, `${entry.text} (with context)`);
  }
});
