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
import { addCoverageAssertion, COVERAGE_ADEQUACY, coverageAssertionRevisions } from "../src/pipeline/coverage.mjs";
import { extractSignal, normalizeNewObservations } from "../src/pipeline/extract.mjs";
import { linkEventCandidates } from "../src/pipeline/link.mjs";
import {
  adjudicateOutcomes,
  buildOutcomeEligibilityContext,
  isEligibleConfirmedOutcome,
} from "../src/pipeline/outcomes.mjs";
import {
  processRecords,
} from "../src/pipeline/run.mjs";
import { rawObservationFromItem } from "../src/providers/raw.mjs";
import { loadConfirmedHistoryResults } from "../src/query/history-results.mjs";
import {
  buildResetReviewBundle,
  DETERMINISTIC_POST_TAGGER_MODEL,
  findResetCompletionQuote,
  LEGACY_RESET_REVIEW_POLICY_V2,
  LEGACY_RESET_REVIEW_POLICY_V3,
  ownResetCompletion,
  pendingResetReviewRanges,
  RESET_REVIEW_POLICY,
  resetReviewEvidenceValid,
  reviewResetClaims,
  tagAuthorityResetPost,
} from "../src/semantic-assistance/reset-review.mjs";
import { SqliteStore } from "../src/store/sqlite-store.mjs";

const NOW = "2026-09-14T14:00:00.000Z";

async function setup(t, extraOverrides = {}) {
  const directory = await fs.mkdtemp(path.join(os.tmpdir(), "reset-tagger-test-"));
  t.after(() => fs.rm(directory, { recursive: true, force: true }));
  const config = await loadConfig({
    configPath: "config/tibo-authority-live.json",
    overrides: {
      runtime: { data_dir: directory, ...(extraOverrides.runtime ?? {}) },
      extractor: {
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

  return { config, store, anchor, parent, product, obs };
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

test("authority-reset-review/4 deterministically confirms a source-backed completion, preserves live knowledge time, and avoids duplicate appends", async (t) => {
  const { config, store, anchor } = await setup(t);

  const result = await reviewResetClaims(store, config, {
    now: NOW,
    clock: () => NOW,
  });
  assert.equal(result.confirmed, 1);
  assert.equal(result.reviewed, 1);

  const [signal] = await store.all("normalized_signal");
  assert.equal(signal.data.available_at, NOW);
  assert.equal(signal.data.extraction.reset_review.policy_version, RESET_REVIEW_POLICY);
  assert.equal(signal.data.extraction.reset_review.model, DETERMINISTIC_POST_TAGGER_MODEL);
  assert.equal(signal.data.extraction.reset_review.tag, "completed_explicit");
  assert.equal(signal.data.extraction.reset_review.is_platform_codex_scope, true);
  assert.equal(signal.data.extraction.reset_review.is_banked_or_narrow, false);
  assert.equal(signal.data.extraction.reset_review.completion_quote, "Reset all propagated.");
  assert.ok(signal.data.extraction.reset_review.citations.length >= 1);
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

  // Unchanged evidence does not re-review or append duplicate signal
  const second = await reviewResetClaims(store, config, {
    now: "2026-09-14T21:00:00Z",
    clock: () => "2026-09-14T21:00:00Z",
  });
  assert.equal(second.reviewed, 0);
  assert.equal((await store.all("normalized_signal")).length, 1);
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

test("ambiguous short post without reset context stays pending_context and censors negative training labels", async (t) => {
  const directory = await fs.mkdtemp(path.join(os.tmpdir(), "reset-tagger-pending-"));
  t.after(() => fs.rm(directory, { recursive: true, force: true }));
  const config = await loadConfig({
    configPath: "config/tibo-authority-live.json",
    overrides: { runtime: { data_dir: directory } },
  });
  const store = await new SqliteStore(directory).init();
  t.after(() => store.close());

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
        config: config.providers.rsshub_x_timeline,
        firstSeenAt: at,
        fetchedAt: at,
      },
    );

  // Earlier unlinked reset context in the 36h window makes the orphan reply a review candidate,
  // while its missing immediate native parent forces pending_context.
  const earlierPlan = makeObs(
    "2098612714704891959",
    "Hi Astra users. A reset is landing by midnight today.",
    "2026-09-12T03:20:36.181Z",
  );
  const orphanReply = makeObs(
    "2098685367058612998",
    "All done.",
    "2026-09-12T08:09:17.852Z",
    [{ type: "in_reply_to", provider_item_id: "2098600000000000000" }],
  );
  await store.appendMany([earlierPlan, orphanReply]);

  const tagged = tagAuthorityResetPost(orphanReply, [earlierPlan, orphanReply], config, NOW);
  assert.equal(tagged.eligible, true);
  assert.equal(tagged.tag, "pending_context");

  const result = await reviewResetClaims(store, config, {
    now: NOW,
    clock: () => NOW,
  });
  assert.equal(result.pending, 1);
  assert.equal(result.confirmed, 0);

  const signals = await store.all("normalized_signal");
  assert.equal(signals[0].data.extraction.reset_review.tag, "pending_context");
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
  const { config, store, anchor, obs } = await setup(t);
  await reviewResetClaims(store, config, { now: NOW, clock: () => NOW });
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

test("late-arriving clarifying future self-reply withdraws prior confirmation while >14d eligible confirmation stays intact", async (t) => {
  const { config, store, anchor, obs } = await setup(t);
  await reviewResetClaims(store, config, { now: NOW, clock: () => NOW });

  // Clearing cache after >14 days must NOT withdraw an eligible confirmed signal
  await store.writeState("reset-review", { reviews: {} });
  const laterNow = "2026-10-10T14:00:00.000Z";
  const noopRes = await reviewResetClaims(store, config, {
    now: laterNow,
    clock: () => laterNow,
  });
  assert.equal(noopRes.pending, 0);
  const latestBeforeReply = (await store.all("normalized_signal"))[0];
  assert.equal(latestBeforeReply.data.claim.phase, "completed");

  // Late-arriving clarifying self-reply disqualifies and withdraws confirmation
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
  });
  assert.equal(withdrawRes.pending, 1);
  const afterSignals = await store.all("normalized_signal");
  assert.ok(afterSignals.some((s) => s.data.extraction.reset_review?.decision === "pending"));
});

test("deterministic rule-extractor confirmation skips reset review and handles multi-product scope", async (t) => {
  const { config, store, obs } = await setup(t);
  const directAnchor = obs(
    "2098800000000000001",
    "We have reset Codex and ChatGPT usage limits across all paid plans.",
    "2026-09-13T18:00:00.000Z",
  );
  await store.append(directAnchor);
  const res = await processRecords(store, config, { now: new Date(NOW) });
  // Only the setup's contextual anchor goes through reset_review; directAnchor is confirmed by extract.mjs.
  assert.equal(res.resetReview.reviewed, 1);
  const outcomes = await store.all("reset_outcome");
  assert.equal(outcomes.filter((o) => o.data.status === "confirmed").length, 2);
});

test("authority-reset-review/2 and /3 confirmed records stay read-only valid and carry forward to v4 with zero recomputation", async (t) => {
  for (const legacyPolicy of [LEGACY_RESET_REVIEW_POLICY_V2, LEGACY_RESET_REVIEW_POLICY_V3]) {
    const { config, store, anchor, parent, product } = await setup(t);
    const anchorPublished = anchor.data.published_at;
    const legacyCompletedAt = "2026-09-12T08:15:00.000Z";
    const legacyPolicyHash = hashLabel({ legacy: `${legacyPolicy}-prod-policy` });
    const legacyExtractorHash = hashLabel({ legacy: "0.3.9-extractor-contract" });
    const occurred = halfOpenRange(
      floorHour(anchorPublished),
      addHours(floorHour(anchorPublished), 1),
      "interval_observed",
      "authority completion notification hour",
    );

    const legacyReview = {
      policy_version: legacyPolicy,
      policy_hash: legacyPolicyHash,
      model: "deepseek-flash",
      decision: "confirmed",
      subject: "Astra",
      confidence: 0.95,
      reason: `历史 ${legacyPolicy} 已确认：完成声明引用同次预告并确认 Codex 范围。`,
      knowledge_cutoff: legacyCompletedAt,
      completed_at: legacyCompletedAt,
      input_hash: hashLabel({ legacy_input: anchor.record_id }),
      response_hash: hashLabel({ legacy_response: `confirmed-${legacyPolicy}` }),
      ...(legacyPolicy === LEGACY_RESET_REVIEW_POLICY_V3
        ? {
            is_platform_codex_scope: true,
            is_banked_or_narrow: false,
            completion_quote: "Reset all propagated.",
          }
        : {}),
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

    const legacySignal = createRecord({
      recordType: "normalized_signal",
      naturalKey: `authority-reset-review:${anchor.data.provider_item_id}:${legacyPolicyHash}`,
      createdAt: legacyCompletedAt,
      producer: producer("rule-claim-extractor", "0.3.9", {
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
          model_version: "0.3.9",
          prompt_version: config.extractor.prompt_version,
          semantic_policy_hash: legacyExtractorHash,
          confidence: 0.95,
          reset_review: legacyReview,
        },
      },
    });

    await store.append(legacySignal);
    await linkEventCandidates(store, config, { asOf: new Date(legacyCompletedAt) });
    await adjudicateOutcomes(store, config, { now: new Date(legacyCompletedAt) });
    const [legacyOutcome] = await store.all("reset_outcome");
    assert.ok(legacyOutcome, `${legacyPolicy} signal must adjudicate to confirmed outcome`);

    const observations = await store.all("raw_observation");
    assert.equal(resetReviewEvidenceValid(legacyReview, anchor, observations, config), true);
    const eligibilityCtx = buildOutcomeEligibilityContext({
      observations,
      signals: [legacySignal],
      config,
    });
    assert.equal(isEligibleConfirmedOutcome(legacyOutcome, eligibilityCtx), true);

    const historyBefore = await loadConfirmedHistoryResults(store, config);
    assert.equal(historyBefore.length, 1);

    const carryRes = await reviewResetClaims(store, config, {
      now: NOW,
      clock: () => NOW,
    });
    assert.equal(carryRes.confirmed, 1);
    assert.equal(carryRes.reviewed, 0, `${legacyPolicy} must carry forward with zero recomputation`);

    const carriedV4 = (await store.all("normalized_signal")).find(
      (s) => s.data.extraction?.reset_review?.policy_version === RESET_REVIEW_POLICY,
    );
    assert.ok(carriedV4, `must append carried-forward ${RESET_REVIEW_POLICY} signal`);
    assert.equal(carriedV4.data.claim.phase, "completed");
    assert.equal(carriedV4.data.extraction.reset_review.completion_quote, "Reset all propagated.");
    assert.equal(carriedV4.data.extraction.reset_review.is_platform_codex_scope, true);
    assert.equal(carriedV4.data.extraction.reset_review.is_banked_or_narrow, false);

    await linkEventCandidates(store, config, { asOf: new Date(NOW) });
    await adjudicateOutcomes(store, config, { now: new Date(NOW) });
    const historyAfter = await loadConfirmedHistoryResults(store, config);
    assert.equal(historyAfter.length, 1);
    assert.equal(historyAfter[0].source.canonical_url, anchor.data.canonical_url);
  }
});

test("legacy extractor + authority-reset-review/2 outcome (>30d old) stays valid across extractor upgrade in features, training, and processRecords", async (t) => {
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
      },
      model: { outcome_coverage_providers: ["demo"] },
    },
  });
  const upgradedConfig = await loadConfig({
    configPath: "config/tibo-authority-live.json",
    overrides: {
      runtime: { data_dir: directory },
      extractor: {
        model_version: "0.3.10",
        prompt_version: "reset-extract/rules-0.3.10",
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

  await assertFeatureAndBundleValid(upgradeNow, "read-only before re-extraction");
  await normalizeNewObservations(store, upgradedConfig, { now: new Date(upgradeNow) });
  await assertFeatureAndBundleValid(upgradeNow, "after deterministic re-extraction shadowing v2");

  const processed = await processRecords(store, upgradedConfig, {
    now: new Date(upgradeNow),
    fullHistory: false,
  });
  assert.equal(processed.resetReview.confirmed, 1);
  assert.equal(processed.resetReview.reviewed, 0);

  const carriedV4 = (await store.all("normalized_signal")).find(
    (s) =>
      s.data.extraction?.reset_review?.policy_version === RESET_REVIEW_POLICY &&
      s.data.extraction?.model_version === "0.3.10",
  );
  assert.ok(carriedV4, "must carry forward >30d v2 confirmed review to v4 under 0.3.10");
  assert.equal(carriedV4.data.claim.phase, "completed");

  await assertFeatureAndBundleValid(upgradeNow, "after processRecords at upgradeNow");
  await assertFeatureAndBundleValid(midHistoryCutoff, "after processRecords at historical cutoff");
});

test("ownResetCompletion and tagAuthorityResetPost cover post-Dec-3 patterns, exclude external Re @handle, and reject decoys", async () => {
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

  // External-user reply prefixed with "Re @YvonneL_YL" must NOT receive reset context from unrelated posts
  const config = await loadConfig({ configPath: "config/tibo-authority-live.json" });
  const mkObs = (id, text, at, relations = []) =>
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
        content: { text, media_type: "text/plain", language: "en" },
        native_relations: relations,
      },
      {
        providerName: "rsshub_x_timeline",
        providerVersion: "test",
        config: config.providers.rsshub_x_timeline,
        firstSeenAt: at,
        fetchedAt: at,
      },
    );

  const unrelatedPlan = mkObs(
    "2125000000000000001",
    "Global Codex reset landing today.",
    "2026-12-20T01:00:00.000Z",
  );
  const externalReply = mkObs(
    "2125000000000000002",
    "Re @YvonneL_YL Was stuck, got through",
    "2026-12-20T02:00:00.000Z",
  );
  const externalTag = tagAuthorityResetPost(
    externalReply,
    [unrelatedPlan, externalReply],
    config,
    "2026-12-20T03:00:00.000Z",
  );
  assert.equal(externalTag.eligible, false);
  assert.equal(externalTag.tag, "disqualified");

  // Direct reply to authority plan confirms with completed_explicit / completed_contextual
  const selfQuoted = mkObs(
    "2125000000000000003",
    "Reset landed.",
    "2026-12-20T02:30:00.000Z",
    [{ type: "quotes", provider_item_id: unrelatedPlan.data.provider_item_id }],
  );
  const explicitTag = tagAuthorityResetPost(
    selfQuoted,
    [unrelatedPlan, selfQuoted],
    config,
    "2026-12-20T03:00:00.000Z",
  );
  assert.equal(explicitTag.eligible, true);
  assert.equal(explicitTag.tag, "completed_explicit");
});

test("buildTrainingExamples sharedRowCache produces bit-for-bit identical examples to uncached runs", async (t) => {
  const { config, store, obs } = await setup(t);
  const anchor2 = obs(
    "2098900000000000001",
    "We have reset Codex usage limits for all paid users.",
    "2026-09-13T10:00:00.000Z",
  );
  await store.append(anchor2);
  const manifest = {
    method: "verified_source_exhaustion",
    exhausted_at: NOW,
    start: "2026-09-11T00:00:00Z",
    end: NOW,
  };
  const manifestHash = hashLabel(manifest);
  const manifestRef = await store.writeBlob("coverage-test", manifestHash, manifest);
  const coverageProvider = config.model.outcome_coverage_providers[0] ?? "x";
  await addCoverageAssertion(store, {
    provider: coverageProvider,
    start: "2026-09-11T00:00:00Z",
    end: NOW,
    mode: "verified_complete",
    adequacy: COVERAGE_ADEQUACY.NEGATIVE_LABEL_ELIGIBLE,
    evidenceRefs: [{
      kind: "complete_poll",
      ref: manifestRef,
      sha256: manifestHash,
      method: manifest.method,
      exhausted_at: manifest.exhausted_at,
    }],
    assertedAt: NOW,
  });
  await processRecords(store, config, { now: new Date(NOW) });
  const coverageAssertionRecords = await coverageAssertionRevisions(
    store,
    config.model.outcome_coverage_providers,
    { config },
  );

  const cutoff = new Date(NOW);
  const coverageIntervals = [{ start: "2026-09-11T00:00:00Z", end: NOW }];
  const uncached = await buildTrainingExamples(store, config, {
    trainingCutoff: cutoff,
    coverageIntervals,
    coverageAssertionRecords,
  });
  const sharedRowCache = { baseRowsBySlot: new Map(), eventRowsByKey: new Map() };
  const cachedFirst = await buildTrainingExamples(store, config, {
    trainingCutoff: cutoff,
    coverageIntervals,
    coverageAssertionRecords,
    sharedRowCache,
  });
  const cachedSecond = await buildTrainingExamples(store, config, {
    trainingCutoff: cutoff,
    coverageIntervals,
    coverageAssertionRecords,
    sharedRowCache,
  });

  assert.deepEqual(cachedFirst.examples, uncached.examples);
  assert.deepEqual(cachedSecond.examples, uncached.examples);
  assert.equal(cachedFirst.negativeCount, uncached.negativeCount);
  assert.equal(cachedSecond.negativeCount, uncached.negativeCount);
  assert.equal(cachedFirst.eventCount, uncached.eventCount);
  assert.equal(cachedSecond.eventCount, uncached.eventCount);
  assert.equal(cachedFirst.eventExposureHours, uncached.eventExposureHours);
  assert.equal(cachedSecond.eventExposureHours, uncached.eventExposureHours);
});

test("Round 1 regressions: reposts, rumors/hedges, reply relation, non-Codex ancestor, quote extraction, withdrawal, and idempotent processRecords", async (t) => {
  // 1. Quote extraction returns verbatim completion clause quote
  assert.equal(findResetCompletionQuote("Global Codex reset. Done.", false), "Done.");

  const { config, store, anchor, obs } = await setup(t);

  const REVIEW_AT = "2026-09-14T18:00:00.000Z";

  // 2. Repost (RT prefix & native repost relation) rejected
  const rtPost = obs("2098910000000000001", "RT @other: We just reset Codex usage limits!", "2026-09-14T16:00:00.000Z");
  const nativeRepost = obs(
    "2098910000000000002",
    "We just reset Codex usage limits!",
    "2026-09-14T16:05:00.000Z",
    [{ type: "repost", provider_item_id: "2098900000000000099" }],
  );
  assert.equal(tagAuthorityResetPost(rtPost, [rtPost], config, REVIEW_AT).eligible, false);
  assert.equal(tagAuthorityResetPost(nativeRepost, [nativeRepost], config, REVIEW_AT).eligible, false);

  // 3. Rumor & modal hedging rejected
  const rumorPost = obs("2098910000000000003", "Rumor: the Codex reset landed.", "2026-09-14T16:10:00.000Z");
  const hedgePost = obs("2098910000000000004", "Codex reset may have landed.", "2026-09-14T16:15:00.000Z");
  assert.equal(tagAuthorityResetPost(rumorPost, [rumorPost], config, REVIEW_AT).eligible, false);
  assert.equal(tagAuthorityResetPost(hedgePost, [hedgePost], config, REVIEW_AT).eligible, false);

  // 4. Canonical "reply" relation works for Codex parent, non-Codex native ancestor rejected
  const codexParent = obs("2098910000000000010", "We are preparing a Codex rate limit reset.", "2026-09-14T15:00:00.000Z");
  const codexReply = obs(
    "2098910000000000011",
    "Done!",
    "2026-09-14T15:10:00.000Z",
    [{ type: "reply", provider_item_id: "2098910000000000010" }],
  );
  assert.equal(tagAuthorityResetPost(codexReply, [codexParent, codexReply], config, REVIEW_AT).eligible, true);

  const nonCodexParent = obs("2098910000000000020", "We are resetting Sora usage limits right now.", "2026-09-14T15:00:00.000Z");
  const nonCodexReply = obs(
    "2098910000000000021",
    "Done!",
    "2026-09-14T15:10:00.000Z",
    [{ type: "reply", provider_item_id: "2098910000000000020" }],
  );
  assert.equal(tagAuthorityResetPost(nonCodexReply, [nonCodexParent, nonCodexReply], config, REVIEW_AT).eligible, false);

  // 5. Repeated processRecords at later timestamps do NOT grow normalized_signal or reset_outcome
  await processRecords(store, config, { now: new Date("2026-09-14T20:00:00Z") });
  const sigCount1 = (await store.all("normalized_signal", { latestOnly: false })).length;
  const outCount1 = (await store.all("reset_outcome", { latestOnly: false })).length;
  await processRecords(store, config, { now: new Date("2026-09-15T04:00:00Z") });
  const sigCount2 = (await store.all("normalized_signal", { latestOnly: false })).length;
  const outCount2 = (await store.all("reset_outcome", { latestOnly: false })).length;
  assert.equal(sigCount2, sigCount1);
  assert.equal(outCount2, outCount1);

  // 6. Later authority cancellation withdraws prior confirmation
  const cancelPost = obs(
    "2098910000000000099",
    "Correction: the Codex reset was cancelled and not completed.",
    "2026-09-12T10:30:00.000Z",
    [{ type: "reply", provider_item_id: anchor.data.provider_item_id }],
  );
  await store.append(cancelPost);
  const withdrawRun = await reviewResetClaims(store, config, {
    now: "2026-09-15T05:00:00Z",
    clock: () => "2026-09-15T05:00:00Z",
  });
  assert.ok(withdrawRun.withdrawn >= 1 || (await store.all("normalized_signal")).some((s) => s.data.extraction?.reset_review?.decision === "pending"));
});

test("latestSignalsAsOf preserves first-visible-revision encounter order on frozen cached and mutable arrays", () => {
  const sigA2Future = {
    record_id: "sig_A",
    revision: 2,
    created_at: "2026-09-15T00:00:00Z",
    data: { available_at: "2026-09-15T00:00:00Z" },
  };
  const sigB1Visible = {
    record_id: "sig_B",
    revision: 1,
    created_at: "2026-09-14T10:00:00Z",
    data: { available_at: "2026-09-14T10:00:00Z" },
  };
  const sigA1Visible = {
    record_id: "sig_A",
    revision: 1,
    created_at: "2026-09-14T09:00:00Z",
    data: { available_at: "2026-09-14T09:00:00Z" },
  };
  const frozen = Object.freeze([sigA2Future, sigB1Visible, sigA1Visible]);
  assert.deepEqual(
    latestSignalsAsOf(frozen, "2026-09-14T12:00:00Z").map((r) => `${r.record_id}@${r.revision}`),
    ["sig_B@1", "sig_A@1"],
  );
  // Cached second read on frozen array matches identically.
  assert.deepEqual(
    latestSignalsAsOf(frozen, "2026-09-14T12:00:00Z").map((r) => `${r.record_id}@${r.revision}`),
    ["sig_B@1", "sig_A@1"],
  );

  // Mutable array bypasses WeakMap cache: both push and mid-element replacement reflect immediately.
  const mutable = [sigA2Future, sigB1Visible, sigA1Visible];
  assert.deepEqual(
    latestSignalsAsOf(mutable, "2026-09-14T12:00:00Z").map((r) => `${r.record_id}@${r.revision}`),
    ["sig_B@1", "sig_A@1"],
  );
  mutable[1] = {
    record_id: "sig_C",
    revision: 1,
    created_at: "2026-09-14T10:00:00Z",
    data: { available_at: "2026-09-14T10:00:00Z" },
  };
  mutable.push({
    record_id: "sig_A",
    revision: 3,
    created_at: "2026-09-14T11:00:00Z",
    data: { available_at: "2026-09-14T11:00:00Z" },
  });
  assert.deepEqual(
    latestSignalsAsOf(mutable, "2026-09-14T12:00:00Z").map((r) => `${r.record_id}@${r.revision}`),
    ["sig_C@1", "sig_A@3"],
  );
});

test("Round 2 regressions: non-Codex ancestor blocks 36h fallback, contradiction scoping, future schedule cue, and pending_context dedup", async (t) => {
  const { config, store, obs } = await setup(t);
  const REVIEW_AT = "2026-09-14T18:00:00.000Z";

  // Item 2: non-Codex native ancestor MUST block fallback to an unrelated 36h Codex reset post
  const earlierCodex = obs("2098920000000000001", "We are preparing a Codex reset soon.", "2026-09-14T12:00:00.000Z");
  const soraParent = obs("2098920000000000002", "We are resetting Sora usage limits right now.", "2026-09-14T15:00:00.000Z");
  const doneReplyToSora = obs(
    "2098920000000000003",
    "Done!",
    "2026-09-14T15:10:00.000Z",
    [{ type: "reply", provider_item_id: "2098920000000000002" }],
  );
  assert.equal(
    tagAuthorityResetPost(doneReplyToSora, [earlierCodex, soraParent, doneReplyToSora], config, REVIEW_AT).eligible,
    false,
  );

  // Item 3: unrelated migration/Sora negation within 36h must NOT withdraw an earlier Codex reset confirmation
  const confirmed = obs("2098920000000000010", "Reset all propagated.", "2026-09-14T14:00:00.000Z");
  const unrelatedMigration = obs("2098920000000000011", "The migration is not done.", "2026-09-14T15:00:00.000Z");
  const unrelatedSoraCancel = obs("2098920000000000012", "The Sora reset was cancelled.", "2026-09-14T15:30:00.000Z");
  assert.equal(
    tagAuthorityResetPost(confirmed, [confirmed, unrelatedMigration, unrelatedSoraCancel], config, REVIEW_AT).eligible,
    true,
  );

  // Item 4: scheduled-for-next-week must NOT match completion
  assert.equal(findResetCompletionQuote("I scheduled a Codex reset for next week. Done!", false), null);
  assert.equal(findResetCompletionQuote("Global Codex reset. Done.", false), "Done.");

  // Item 5: unchanged pending_context does NOT append duplicate normalized_signal revisions
  const orphanReply = obs(
    "2098920000000000020",
    "Done!",
    "2026-09-14T16:00:00.000Z",
    [{ type: "reply", provider_item_id: "2098929999999999999" }],
  );
  await store.append(orphanReply);
  await reviewResetClaims(store, config, { now: "2026-09-14T16:30:00Z", clock: () => "2026-09-14T16:30:00Z" });
  const pendingCount1 = (await store.all("normalized_signal", { latestOnly: false })).length;
  await reviewResetClaims(store, config, { now: "2026-09-14T17:30:00Z", clock: () => "2026-09-14T17:30:00Z" });
  const pendingCount2 = (await store.all("normalized_signal", { latestOnly: false })).length;
  assert.equal(pendingCount2, pendingCount1);

  // Direct-extractor confirmation also withdraws when authority posts an explicit cancellation reply
  const directConfirmed = obs(
    "2098920000000000030",
    "We have reset Codex usage limits for all users.",
    "2026-09-14T16:10:00.000Z",
  );
  await store.append(directConfirmed);
  await processRecords(store, config, { now: new Date("2026-09-14T16:15:00.000Z") });
  const beforeCancelOutcomes = (await store.all("reset_outcome")).filter(
    (o) => o.data.status === "confirmed" && o.data.verification.some((v) => v.observation_ref.record_id === directConfirmed.record_id),
  );
  assert.equal(beforeCancelOutcomes.length, 1);

  const directCancelReply = obs(
    "2098920000000000031",
    "Actually, the Codex reset was cancelled and did not happen.",
    "2026-09-14T16:20:00.000Z",
    [{ type: "reply", provider_item_id: "2098920000000000030" }],
  );
  await store.append(directCancelReply);
  await processRecords(store, config, { now: new Date("2026-09-14T16:25:00.000Z") });
  const afterCancelOutcome = (await store.all("reset_outcome")).find(
    (o) => o.record_id === beforeCancelOutcomes[0].record_id,
  );
  assert.equal(afterCancelOutcome.data.status, "cancelled");
});
