import assert from "node:assert/strict";
import fs from "node:fs/promises";
import test from "node:test";
import { loadConfig } from "../src/core/config.mjs";
import { recordRef } from "../src/core/records.mjs";
import { rawObservationFromItem } from "../src/providers/raw.mjs";
import { SqliteStore } from "../src/store/sqlite-store.mjs";
import { processRecords, earliestPendingResetReviewRecheckMs } from "../src/pipeline/run.mjs";
import { buildResetReviewBundle, reviewResetClaims, pendingResetReviewRanges, resetReviewEvidenceValid, ownResetCompletion } from "../src/semantic-assistance/reset-review.mjs";
import { linkEventCandidates } from "../src/pipeline/link.mjs";
import { adjudicateOutcomes, buildOutcomeEligibilityContext, isEligibleConfirmedOutcome } from "../src/pipeline/outcomes.mjs";
import { latestSignalsAsOf } from "../src/model/as-of.mjs";
import { causalWindowLabel } from "../src/model/evaluation.mjs";
import { buildTrainingExamples } from "../src/model/training.mjs";
import { loadConfirmedHistoryResults } from "../src/query/history-results.mjs";
import { extractSignal } from "../src/pipeline/extract.mjs";
import { primaryEvidenceAllowed } from "../src/core/sources.mjs";

const NOW = "2026-09-14T14:00:00.000Z";

test("primary-source cutover preserves old evidence but refuses new reference judgments", async () => {
  const config = await loadConfig({ configPath: "config/tibo-authority-live.json" });
  const policy = config.live_evidence_policy;
  const observation = rawObservationFromItem({
    provider_item_id: "2098685367058612394",
    canonical_url: "https://x.com/thsottiaux/status/2098685367058612394",
    published_at: "2026-09-12T08:09:17.852Z",
    author: { identity_id: "person_tibo_sottiaux" },
    content: { media_type: "text/plain", text: "We have reset Codex usage limits for all users." },
  }, {
    providerName: "historical_monitor", providerVersion: "test", config: {},
    firstSeenAt: "2026-09-12T09:00:00.000Z",
  });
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
  corrected.data.native_relations = [{ type: "quotes", provider_item_id: "2098612714704891959" }];
  const bundle = buildResetReviewBundle(corrected, [observation, corrected, referenceParent], config, policy.effective_at);
  assert.ok(bundle.evidence.every((item) => item.observation_ref.record_id === corrected.record_id));
  // An archive's old publication time cannot backdate newly learned evidence.
  assert.equal(primaryEvidenceAllowed(observation, config, policy.effective_at), false);
});
async function setup(t) {
  const directory = await fs.mkdtemp("/tmp/reset-semantic-review-test-");
  t.after(() => fs.rm(directory, { recursive: true, force: true }));
  const config = await loadConfig({ configPath: "config/tibo-authority-live.json", overrides: {
    runtime: { data_dir: directory }, extractor: { semantic_assistance: { enabled: true, token_file: "/unused-test-token" } },
  } });
  const store = await new SqliteStore(directory).init();
  const obs = (id, content, at, relations = [], overrides = {}) => rawObservationFromItem({
    provider_item_id: id, canonical_url: `https://x.com/thsottiaux/status/${id}`,
    published_at: at, author: { identity_id: "person_tibo_sottiaux", provider_author_id: "thsottiaux", display_handle: "@thsottiaux" },
    content: { text: content, media_type: "text/plain", language: "en" }, native_relations: relations, ...overrides,
  }, { providerName: "rsshub_x_timeline", providerVersion: "test", config: config.providers.rsshub_x_timeline, firstSeenAt: at, fetchedAt: at });
  const product = obs("2095961185262997556", "We are progressing through the rollout of Astra across ChatGPT Work and Codex.", "2026-09-04T19:44:22.299Z");
  const parent = obs("2098612714704891959", "Hi Astra users. A reset is landing by midnight today.", "2026-09-12T03:20:36.181Z");
  const anchor = obs("2098685367058612394", "Reset all propagated. Sweet dreams.", "2026-09-12T08:09:17.852Z", [{ type: "quotes", provider_item_id: parent.data.provider_item_id, url: parent.data.canonical_url }]);
  await store.appendMany([product, parent, anchor]);
  const assessment = () => ({ decision: "confirmed", subject: "Astra", confidence: 0.95, reason: "完成声明引用同次预告，权威背景确认产品范围。", citations: [
    { observation_ref: recordRef(anchor), quote: "Reset all propagated.", purpose: "completion" },
    { observation_ref: recordRef(parent), quote: parent.data.content.text, purpose: "scope" },
    { observation_ref: recordRef(product), quote: product.data.content.text, purpose: "product" },
  ] });
  return { config, store, anchor, parent, product, assessment, obs };
}

test("window review confirms a source-backed completion and preserves live knowledge time", async (t) => {
  const { config, store, anchor, assessment } = await setup(t);
  let calls = 0;
  const assessor = { requestContent: async () => { calls += 1; return JSON.stringify(assessment()); } };
  const result = await reviewResetClaims(store, config, { now: NOW, clock: () => NOW, assessor });
  assert.equal(result.confirmed, 1);
  const [signal] = await store.all("normalized_signal");
  assert.equal(signal.data.available_at, NOW);
  assert.equal(signal.data.extraction.reset_review.citations.length, 3);
  assert.deepEqual(latestSignalsAsOf([signal], "2026-09-13T00:00:00Z"), []);
  await linkEventCandidates(store, config, { asOf: new Date(NOW) });
  await adjudicateOutcomes(store, config, { now: new Date(NOW) });
  const [outcome] = await store.all("reset_outcome");
  assert.equal(outcome.data.status, "confirmed");
  assert.equal(outcome.data.occurred_time_range.start, "2026-09-12T08:00:00.000Z");
  assert.equal(outcome.data.known_at, NOW);
  assert.equal(outcome.data.replay_available_at, null);
  const context = buildOutcomeEligibilityContext({ observations: await store.all("raw_observation"), signals: [signal], config });
  assert.equal(isEligibleConfirmedOutcome(outcome, context), true);
  const history = await loadConfirmedHistoryResults(store, config);
  assert.equal(history.length, 1, "history projection must load the original context needed for verification");
  assert.equal(history[0].source.canonical_url, anchor.data.canonical_url);
  assert.equal(context.currentSignalsByObservationId.has(signal.data.observation_refs[1].record_id), false,
    "a context citation must not inherit the anchor's completed claim");
  const forged = structuredClone(signal); forged.data.extraction.reset_review.citations[0].quote = "Invented completion statement";
  assert.equal(resetReviewEvidenceValid(forged.data.extraction.reset_review, anchor, await store.all("raw_observation"), config), false);
  await reviewResetClaims(store, config, { now: "2026-09-14T21:00:00Z", clock: () => NOW, assessor });
  assert.equal(calls, 1, "unchanged evidence must not repeatedly call AI");
});

test("cross-provider copies are deduplicated and future knowledge is excluded", async (t) => {
  const { config, store, anchor, parent, product } = await setup(t);
  const records = await store.all("raw_observation");
  const mirror = structuredClone(anchor); mirror.record_id = "obs_mirror"; mirror.data.ingest_provider = "historical_monitor"; mirror.data.native_relations = [];
  const future = structuredClone(product); future.record_id = "obs_future"; future.revision = 2; future.data.fetched_at = "2026-09-15T00:00:00Z";
  const bundle = buildResetReviewBundle(anchor, [...records, mirror, future], config, NOW);
  assert.equal(bundle.evidence.filter((e) => e.status_id === anchor.data.provider_item_id).length, 1);
  assert.ok(bundle.evidence.some((e) => e.observation_ref.record_id === parent.record_id));
  assert.ok(!bundle.evidence.some((e) => e.observation_ref.record_id === future.record_id));
});

test("missing product evidence stays pending and censors negative labels", async (t) => {
  const { config, store, assessment } = await setup(t);
  const assessor = { requestContent: async () => { const a = assessment(); a.citations.pop(); return JSON.stringify(a); } };
  const result = await reviewResetClaims(store, config, { now: NOW, clock: () => NOW, assessor });
  assert.equal(result.pending, 1);
  const signals = await store.all("normalized_signal");
  const ranges = pendingResetReviewRanges(signals);
  assert.equal(ranges.length, 1);
  assert.equal(causalWindowLabel("2026-09-12T05:00:00Z", "2026-09-12T09:00:00Z", [], [], ranges), null);
  assert.equal(pendingResetReviewRanges(latestSignalsAsOf(signals, "2026-09-13T00:00:00Z")).length, 0);
  await linkEventCandidates(store, config, { asOf: new Date(NOW) });
  await adjudicateOutcomes(store, config, { now: new Date(NOW) });
  assert.deepEqual(await store.all("reset_outcome"), []);
  const training = await buildTrainingExamples(store, config, { trainingCutoff: new Date(NOW),
    coverageIntervals: [{ start: "2026-09-12T05:00:00Z", end: "2026-09-12T10:00:00Z" }],
    coverageAssertionRecords: null });
  assert.equal(training.negativeCount, 1);
  assert.equal(training.censoredSlotCount, 4);
});

test("AI cannot invent completion, cite summaries, or override a future/limited claim", async (t) => {
  const { config, store, anchor, assessment } = await setup(t);
  await reviewResetClaims(store, config, { now: NOW, clock: () => NOW, assessor: { requestContent: async () => JSON.stringify(assessment()) } });
  const [signal] = await store.all("normalized_signal");
  const records = await store.all("raw_observation");
  for (const content of ["If all reset for everyone, enjoy Astra.", "We will have reset Astra tomorrow.", "My usage has reset after using a banked reset.", "We have not reset usage."]) {
    const edited = structuredClone(anchor); edited.data.content.text = content;
    assert.equal(resetReviewEvidenceValid(signal.data.extraction.reset_review, edited, records, config), false, content);
  }
  const summaries = records.map((r) => { const copy = structuredClone(r); copy.data.content.media_type = "application/vnd.x-search-summary+text"; return copy; });
  assert.equal(resetReviewEvidenceValid(signal.data.extraction.reset_review, anchor, summaries, config), false);
  for (const body of ["All reset for Pro users.", "All reset for users in the EU."]) {
    const limited = structuredClone(anchor); limited.data.content.text = body;
    const review = structuredClone(signal.data.extraction.reset_review);
    review.citations[0].quote = body;
    assert.equal(resetReviewEvidenceValid(review, limited, records.map(r => r.record_id === anchor.record_id ? limited : r), config), false);
  }
});

test("transient API failure retries after transient_retry_minutes (10m) while evidence_window_incomplete waits 6h", async (t) => {
  const { config, store } = await setup(t);
  let calls = 0;
  const assessor = { requestContent: async () => { calls += 1; throw new Error("HTTP 502 Bad Gateway"); } };
  await processRecords(store, config, {
    now: NOW,
    resetReviewAssessor: assessor,
    resetReviewClock: () => NOW,
  });
  assert.equal(calls, 1);
  const stateAfterFail = await store.readState("reset-review", { reviews: {} });
  assert.equal(
    earliestPendingResetReviewRecheckMs(stateAfterFail, config),
    Date.parse("2026-09-14T14:10:00.000Z"),
  );
  // 9m59s later: still in 10m transient cooldown -> processRecords short-circuits
  const early = await processRecords(store, config, {
    now: "2026-09-14T14:09:59.000Z",
    resetReviewAssessor: assessor,
    resetReviewClock: () => "2026-09-14T14:09:59.000Z",
  });
  assert.equal(early.short_circuited, true);
  assert.equal(calls, 1);
  // 10m later: transient retry wakes processRecords and retries immediately
  const retry = await processRecords(store, config, {
    now: "2026-09-14T14:10:00.000Z",
    resetReviewAssessor: assessor,
    resetReviewClock: () => "2026-09-14T14:10:00.000Z",
  });
  assert.equal(retry.short_circuited, false);
  assert.equal(calls, 2);
  assert.equal(pendingResetReviewRanges(await store.all("normalized_signal")).length, 1);
});

test("evidence_window_incomplete stays on 6-hour refresh_interval_hours cooldown", async (t) => {
  const { config, store, obs } = await setup(t);
  // Anchor quoting a missing parent status -> bundle.incomplete = true
  await store.append(obs("2098685367058612999", "Reset all propagated.", "2026-09-12T10:00:00.000Z", [
    { type: "quotes", provider_item_id: "2098685367058600000", url: "https://x.com/thsottiaux/status/2098685367058600000" },
  ]));
  const assessor = { requestContent: async () => { throw new Error("should not call when incomplete"); } };
  // First mark the original anchor confirmed so only the incomplete one is pending
  await reviewResetClaims(store, config, {
    now: NOW,
    clock: () => NOW,
    assessor: {
      requestContent: async (bundle) => {
        if (bundle.anchor_ref.record_id) {
          return JSON.stringify({
            decision: "pending", subject: "", confidence: 0.2, reason: "skip", citations: [],
          });
        }
        return assessor.requestContent();
      },
    },
  });
  const state = await store.readState("reset-review", { reviews: {} });
  const incompleteEntry = state.reviews["2098685367058612999"];
  assert.equal(incompleteEntry.failure, "evidence_window_incomplete");
  assert.equal(incompleteEntry.transient_failure, false);
  assert.equal(
    earliestPendingResetReviewRecheckMs({ reviews: { "2098685367058612999": incompleteEntry } }, config),
    Date.parse("2026-09-14T20:00:00.000Z"),
  );
});

test("a short native completion reply can use its parent's reset scope", async (t) => {
  const { config, store, anchor, assessment } = await setup(t);
  const edited = structuredClone(anchor);
  edited.revision = 2; edited.supersedes = recordRef(anchor);
  edited.data.content.text = "Done.";
  await store.append(edited);
  const response = assessment(); response.citations[0] = {
    observation_ref: recordRef(edited), quote: "Done.", purpose: "completion",
  };
  const result = await reviewResetClaims(store, config, { now: NOW, clock: () => NOW,
    assessor: { requestContent: async () => JSON.stringify(response) } });
  assert.equal(result.confirmed, 1);
});

test("a benchmark mentioning a product is not evidence of model availability", async (t) => {
  const { config, store, product, assessment } = await setup(t);
  const edited = structuredClone(product);
  edited.revision = 2; edited.supersedes = recordRef(product);
  edited.data.content.text = "Astra won a benchmark using the Codex harness.";
  await store.append(edited);
  const response = assessment(); response.citations[2] = {
    observation_ref: recordRef(edited), quote: edited.data.content.text, purpose: "product",
  };
  const result = await reviewResetClaims(store, config, { now: NOW, clock: () => NOW,
    assessor: { requestContent: async () => JSON.stringify(response) } });
  assert.equal(result.confirmed, 0);
  assert.equal(result.pending, 1);
});

test("statements beyond the API budget are pending immediately", async (t) => {
  const { config, store, obs, parent } = await setup(t);
  config.extractor.reset_review.maximum_reviews_per_run = 1;
  await store.append(obs("2098685367058612395", "All reset for everyone. Enjoy Astra.", "2026-09-12T09:00:00.000Z",
    [{ type: "quotes", provider_item_id: parent.data.provider_item_id, url: parent.data.canonical_url }]));
  let calls = 0;
  const assessor = { requestContent: async () => { calls += 1; throw new Error("unavailable"); } };
  await reviewResetClaims(store, config, { now: NOW, clock: () => NOW, assessor });
  assert.equal(calls, 1);
  assert.equal(pendingResetReviewRanges(await store.all("normalized_signal")).length, 2);
  await reviewResetClaims(store, config, { now: "2026-09-14T14:10:00Z", clock: () => NOW, assessor });
  assert.equal(calls, 2, "the queued statement need not wait for a failed-attempt cooldown");
});

test("malformed model citations fail closed without crashing the pipeline", async (t) => {
  const { config, store, assessment } = await setup(t);
  const response = assessment(); response.citations = [null];
  const result = await reviewResetClaims(store, config, { now: NOW, clock: () => NOW,
    assessor: { requestContent: async () => JSON.stringify(response) } });
  assert.equal(result.pending, 1);
  const [signal] = await store.all("normalized_signal");
  assert.deepEqual(signal.data.extraction.reset_review.citations, []);
  assert.equal(signal.data.provenance.feature_eligible, false);
});

test("new evidence arriving during reset-review cooldown records pending_recheck_after, saves audit_blob_ref, and re-runs via processRecords when cooldown expires", async (t) => {
  const directory = await fs.mkdtemp("/tmp/reset-review-cooldown-recheck-");
  t.after(() => fs.rm(directory, { recursive: true, force: true }));
  const config = await loadConfig({
    configPath: "config/tibo-authority-live.json",
    overrides: {
      runtime: { data_dir: directory },
      extractor: {
        semantic_assistance: { enabled: true, token_file: "/unused-test-token" },
      },
    },
  });
  const store = await new SqliteStore(directory).init();
  t.after(() => store.close());

  const makeObs = (id, content, at, relations = []) => rawObservationFromItem({
    provider_item_id: id,
    canonical_url: `https://x.com/thsottiaux/status/${id}`,
    published_at: at,
    author: { identity_id: "person_tibo_sottiaux", provider_author_id: "thsottiaux", display_handle: "@thsottiaux" },
    content: { text: content, media_type: "text/plain", language: "en" },
    native_relations: relations,
  }, {
    providerName: "rsshub_x_timeline",
    providerVersion: "test",
    config: config.providers.rsshub_x_timeline,
    firstSeenAt: at,
    fetchedAt: at,
  });

  const parent = makeObs("2098612714704891959", "Hi Astra users. A reset is landing by midnight today.", "2026-09-12T03:20:36.181Z");
  const anchor = makeObs("2098685367058612394", "Reset all propagated. Sweet dreams.", "2026-09-12T08:09:17.852Z", [
    { type: "quotes", provider_item_id: parent.data.provider_item_id, url: parent.data.canonical_url },
  ]);
  await store.appendMany([parent, anchor]);

  const product = makeObs("2095961185262997556", "We are progressing through the rollout of Astra across ChatGPT Work and Codex.", "2026-09-04T19:44:22.299Z");
  // Set product fetched_at to 1h after initial review so it arrives during cooldown
  product.data.fetched_at = "2026-09-14T15:00:00.000Z";
  product.data.first_seen_at = "2026-09-14T15:00:00.000Z";
  product.created_at = "2026-09-14T15:00:00.000Z";

  let calls = 0;
  const assessor = {
    requestContent: async (bundle) => {
      calls += 1;
      const hasProduct = bundle.evidence.some((item) => item.observation_ref.record_id === product.record_id);
      if (!hasProduct) {
        return JSON.stringify({
          decision: "pending",
          subject: "Astra",
          confidence: 0.4,
          reason: "缺少产品范围背景证据。",
          citations: [
            { observation_ref: recordRef(anchor), quote: "Reset all propagated.", purpose: "completion" },
            { observation_ref: recordRef(parent), quote: parent.data.content.text, purpose: "scope" },
          ],
        });
      }
      return JSON.stringify({
        decision: "confirmed",
        subject: "Astra",
        confidence: 0.95,
        reason: "补齐权威产品背景后确认完成。",
        citations: [
          { observation_ref: recordRef(anchor), quote: "Reset all propagated.", purpose: "completion" },
          { observation_ref: recordRef(parent), quote: parent.data.content.text, purpose: "scope" },
          { observation_ref: recordRef(product), quote: product.data.content.text, purpose: "product" },
        ],
      });
    },
  };

  // 1. Initial processRecords at 14:00 -> calls assessor -> pending with response_hash + audit_blob_ref
  const run1 = await processRecords(store, config, {
    now: "2026-09-14T14:00:00.000Z",
    resetReviewAssessor: assessor,
    resetReviewClock: () => "2026-09-14T14:00:00.000Z",
  });
  assert.equal(run1.short_circuited, false);
  assert.equal(calls, 1);
  const state1 = await store.readState("reset-review", { reviews: {} });
  const entry1 = state1.reviews["2098685367058612394"];
  assert.equal(entry1.decision, "pending");
  assert.ok(entry1.response_hash);
  assert.match(entry1.audit_blob_ref ?? "", /^blob:\/\/semantic-reset-reviews\/[a-f0-9]{64}\.json$/);
  const auditPayload = await store.readBlob(entry1.audit_blob_ref);
  assert.equal(auditPayload.review.input_hash, entry1.input_hash);
  const sig1 = (await store.all("normalized_signal")).find((s) => s.data.extraction.reset_review);
  assert.equal(sig1.data.extraction.reset_review.audit_blob_ref, entry1.audit_blob_ref);

  // 2. New product evidence arrives at 15:00 (inside 6h cooldown) -> skips LLM call, records pending_recheck_after = 20:00
  await store.append(product);
  const run2 = await processRecords(store, config, {
    now: "2026-09-14T15:05:00.000Z",
    resetReviewAssessor: assessor,
    resetReviewClock: () => "2026-09-14T15:05:00.000Z",
  });
  assert.equal(run2.short_circuited, false);
  assert.equal(calls, 1, "Must still respect 6-hour cooldown");
  const state2 = await store.readState("reset-review", { reviews: {} });
  const entry2 = state2.reviews["2098685367058612394"];
  assert.equal(entry2.pending_recheck_after, "2026-09-14T20:00:00.000Z");

  // 3. Idle tick at 18:00 (before cooldown expires) -> short-circuits cleanly
  const run3 = await processRecords(store, config, {
    now: "2026-09-14T18:00:00.000Z",
    resetReviewAssessor: assessor,
    resetReviewClock: () => "2026-09-14T18:00:00.000Z",
  });
  assert.equal(run3.short_circuited, true);
  assert.equal(calls, 1);

  // 4. Cooldown expires at 20:05 -> processRecords MUST NOT short-circuit, re-reviews, confirms, and clears pending_recheck_after
  const run4 = await processRecords(store, config, {
    now: "2026-09-14T20:05:00.000Z",
    resetReviewAssessor: assessor,
    resetReviewClock: () => "2026-09-14T20:05:00.000Z",
  });
  assert.equal(run4.short_circuited, false);
  assert.equal(calls, 2);
  assert.equal(run4.resetReview.confirmed, 1);
  const state4 = await store.readState("reset-review", { reviews: {} });
  const entry4 = state4.reviews["2098685367058612394"];
  assert.equal(entry4.decision, "confirmed");
  assert.equal(entry4.pending_recheck_after, undefined);

  // 5. Subsequent idle tick short-circuits cleanly
  const run5 = await processRecords(store, config, {
    now: "2026-09-14T20:15:00.000Z",
    resetReviewAssessor: assessor,
    resetReviewClock: () => "2026-09-14T20:15:00.000Z",
  });
  assert.equal(run5.short_circuited, true);
  assert.equal(calls, 2);
});

test("reset-review clears stale pending_recheck_after when rule extractor directly confirms anchor", async (t) => {
  const directory = await fs.mkdtemp("/tmp/reset-review-rule-clear-");
  t.after(() => fs.rm(directory, { recursive: true, force: true }));
  const config = await loadConfig({
    configPath: "config/tibo-authority-live.json",
    overrides: {
      runtime: { data_dir: directory },
      extractor: {
        semantic_assistance: { enabled: true, token_file: "/unused-test-token" },
      },
    },
  });
  const store = await new SqliteStore(directory).init();
  t.after(() => store.close());

  const anchor = rawObservationFromItem({
    provider_item_id: "2098685367058619999",
    canonical_url: "https://x.com/thsottiaux/status/2098685367058619999",
    published_at: "2026-09-12T08:09:17.852Z",
    author: { identity_id: "person_tibo_sottiaux", provider_author_id: "thsottiaux", display_handle: "@thsottiaux" },
    content: { text: "We have reset Codex usage limits for all paid users.", media_type: "text/plain", language: "en" },
  }, {
    providerName: "rsshub_x_timeline",
    providerVersion: "test",
    config: config.providers.rsshub_x_timeline,
    firstSeenAt: "2026-09-12T08:10:00.000Z",
    fetchedAt: "2026-09-12T08:10:00.000Z",
  });
  await store.append(anchor);

  // Seed a stale pending_recheck_after entry in state/reset-review.json for this anchor
  await store.writeState("reset-review", {
    reviews: {
      "2098685367058619999": {
        decision: "pending",
        policy_hash: "sha256:" + "0".repeat(64),
        response_hash: "sha256:" + "1".repeat(64),
        pending_recheck_after: "2026-09-14T13:00:00.000Z",
        pending_input_hash: "sha256:" + "2".repeat(64),
      },
    },
  });

  const assessor = {
    requestContent: async () => {
      throw new Error("should not call LLM when rule extractor already confirmed");
    },
  };
  const run1 = await processRecords(store, config, {
    now: "2026-09-14T14:00:00.000Z",
    resetReviewAssessor: assessor,
  });
  assert.equal(run1.short_circuited, false);
  const stateAfter = await store.readState("reset-review", { reviews: {} });
  assert.equal(stateAfter.reviews["2098685367058619999"].pending_recheck_after, undefined);
  assert.equal(stateAfter.reviews["2098685367058619999"].pending_input_hash, undefined);

  // Align policy_hash with current policy to verify next idle tick short-circuits cleanly
  // (stale pending_recheck_after no longer blocks short-circuiting!)
  const { resetReviewPolicy } = await import("../src/semantic-assistance/reset-review.mjs");
  const { hashLabel } = await import("../src/core/hash.mjs");
  stateAfter.reviews["2098685367058619999"].policy_hash = hashLabel(resetReviewPolicy(config));
  await store.writeState("reset-review", stateAfter);
  await processRecords(store, config, {
    now: "2026-09-14T14:05:00.000Z",
    resetReviewAssessor: assessor,
  });
  const idle = await processRecords(store, config, {
    now: "2026-09-14T14:15:00.000Z",
    resetReviewAssessor: assessor,
  });
  assert.equal(idle.short_circuited, true);
});

test("all 12 post-cutover Tibo platform reset completion patterns are confirmed end-to-end via fullHistory processRecords", async (t) => {
  const directory = await fs.mkdtemp("/tmp/reset-review-12-cases-");
  t.after(() => fs.rm(directory, { recursive: true, force: true }));
  const config = await loadConfig({
    configPath: "config/tibo-authority-live.json",
    overrides: {
      runtime: { data_dir: directory },
      extractor: {
        semantic_assistance: { enabled: true, token_file: "/unused-test-token" },
      },
    },
  });
  const store = await new SqliteStore(directory).init();
  t.after(() => store.close());

  const makeObs = (id, content, at, relations = []) => rawObservationFromItem({
    provider_item_id: id,
    canonical_url: `https://x.com/thsottiaux/status/${id}`,
    published_at: at,
    author: { identity_id: "person_tibo_sottiaux", provider_author_id: "thsottiaux", display_handle: "@thsottiaux" },
    content: { text: content, media_type: "text/plain", language: "en" },
    native_relations: relations,
  }, {
    providerName: "rsshub_x_timeline",
    providerVersion: "test",
    config: config.providers.rsshub_x_timeline,
    firstSeenAt: at,
    fetchedAt: at,
  });
  const rel = (type, parent) => ({
    type,
    provider_item_id: parent.data.provider_item_id,
    url: parent.data.canonical_url,
  });

  // Case 1 (2026-09-26): standalone ~18h after prior authority announcement naming Codex + "That will be all."
  const c1Plan = makeObs(
    "2103637477760311522",
    "o yes… we’re back in action and we’ll reset usage limits for all paid users across codex and ChatGPT work",
    "2026-09-26T00:10:00.000Z",
  );
  const c1Anchor = makeObs(
    "2103911959544610829",
    "Resets all propagated. That will be all. Have a fantastic weekend.",
    "2026-09-26T18:17:00.000Z",
  );

  // Case 2 (2026-10-02): quotes "Global reset ... all paid ChatGPT accounts" + 7h later Pro 500 bug report
  const c2Plan = makeObs(
    "2105843926221660585",
    "Global reset landing tomorrow 10am PST for all paid ChatGPT accounts.",
    "2026-10-01T22:00:00.000Z",
  );
  const c2Anchor = makeObs(
    "2106131810921136451",
    "Reset all propagated. Enjoy.",
    "2026-10-02T21:18:00.000Z",
    [rel("quotes", c2Plan)],
  );
  const c2Pro500Bug = makeObs(
    "2106233145163141249",
    "Seeing some reports that the Pro 500 didn’t get the reset as expected earlier. Investigating and will make up for it",
    "2026-10-03T04:18:00.000Z",
  );

  // Oct 4 28-day Codex/work background post
  const bgOct4 = makeObs(
    "2106845241357824205",
    "Over the next 28 days, each day we’ll either ship one thing that is a clear improvement and relevant for most codex/work users or ship a full reset",
    "2026-10-04T20:00:00.000Z",
  );

  // Case 3 (2026-10-07): "We shipped four things ... Therefore ... the reset has been processed. Enjoy!"
  const c3Anchor = makeObs(
    "2107676072871600470",
    "We shipped four things that were deemed good to great and some math proofs, but the vote is clear and the community demands a reset. I did calibrate it and it *seems* that the game is rigged in reset's favor, but such are the rules at the moment.\n\nTherefore ... the reset has been processed. Enjoy!",
    "2026-10-07T03:35:00.000Z",
  );
  // Deterministic extraction must classify Case 3 as quota_reset (not development_activity)
  const c3Det = extractSignal(c3Anchor, config);
  assert.equal(c3Det?.data.claim.event_type, "quota_reset");
  assert.equal(c3Det?.data.claim.phase, "completed");

  // Case 4 (2026-10-11): cross-sentence "Put the reset in the bag. All propagated." + 2-hop quote->reply
  const c4Root = makeObs("2109045220411351517", "Day 6/ Reset", "2026-10-10T22:15:00.000Z");
  const c4Reply = makeObs("2109045392684032299", "Re Global reset by EOD. May the tokens do good things for you.", "2026-10-10T22:16:00.000Z", [rel("reply", c4Root)]);
  const c4Anchor = makeObs("2109132167112782291", "Put the reset in the bag. All propagated.", "2026-10-11T04:01:00.000Z", [rel("quotes", c4Reply)]);

  // Case 5 (2026-10-13): "What would you like with your side of reset? It's done." + background mentioning banked alongside Codex
  const bgWithBanked = makeObs(
    "2108500000000000001",
    "Reminder: both full resets and any banked reset apply across Codex and ChatGPT Work paid accounts.",
    "2026-10-09T12:00:00.000Z",
  );
  const c5Root = makeObs("2109812216212099456", "Day 8/ Reset", "2026-10-13T01:00:00.000Z");
  const c5Reply = makeObs("2109812360596865224", "Re Global reset landing by EOD PST time. Enjoy", "2026-10-13T01:01:00.000Z", [rel("reply", c5Root)]);
  const c5Anchor = makeObs("2109873287853707513", "What would you like with your side of reset? It's done.", "2026-10-13T05:06:00.000Z", [rel("quotes", c5Reply)]);

  // Case 6 (2026-10-15): 2-hop "Done and dusted" -> "Re Landing within the next 2 hours" -> "Day 10/ Reset"
  const c6Root = makeObs("2110595484180214059", "The reports of my reset button being lost are greatly exaggerated Day 10/ Reset", "2026-10-15T04:55:00.000Z");
  const c6Reply = makeObs("2110595554036400151", "Re Landing within the next 2 hours", "2026-10-15T04:56:00.000Z", [rel("reply", c6Root)]);
  const c6Anchor = makeObs("2110618732666257557", "Done and dusted", "2026-10-15T06:28:00.000Z", [rel("quotes", c6Reply)]);

  // Case 7 (2026-10-17): standalone "Done" 4.8h after "Day 13/ Le limit reset"
  const c7Plan = makeObs("2111492673890824348", "Day 13/ Le limit reset", "2026-10-17T16:24:00.000Z");
  const c7Anchor = makeObs("2111566005684289735", "Done", "2026-10-17T21:12:00.000Z");

  // Case 8 (2026-10-20): "Day 15/ Nevermind, we're still cooking... and reset. Enjoy." quoting "Day 15/ We're cooked"
  const c8Parent = makeObs("2112268918681485431", "Day 15/ We're cooked", "2026-10-19T19:45:00.000Z");
  const c8Anchor = makeObs("2112432076767289678", "Day 15/ Nevermind, we're still cooking... and reset. Enjoy.", "2026-10-20T06:33:00.000Z", [rel("quotes", c8Parent)]);

  // Case 9 (2026-10-25): 2-hop + "It is all propagated. Enjoy some mad codexing tomorrow."
  const c9Root = makeObs("2114200152701575656", "Day 20/ Rest and reset", "2026-10-25T03:39:00.000Z");
  const c9Reply = makeObs("2114200291319124163", "Re By midnight PST", "2026-10-25T03:40:00.000Z", [rel("reply", c9Root)]);
  const c9Anchor = makeObs("2114237083652882932", "It is all propagated. Enjoy some mad codexing tomorrow. Fun week ahead too.", "2026-10-25T06:06:00.000Z", [rel("quotes", c9Reply)]);

  // Case 10 (2026-10-28): 2-hop + "And it's done. See you tomorrow for some good news."
  const c10Root = makeObs("2115273064481218829", "Day 23/ Much requested iCloud Main & Calendar plugins. Just kidding, today is a reset. Still much requested though!", "2026-10-28T02:42:00.000Z");
  const c10Reply = makeObs("2115273253711409208", "Re Lands by midnight PST.", "2026-10-28T02:43:00.000Z", [rel("reply", c10Root)]);
  const c10Anchor = makeObs("2115330127886463244", "And it's done. See you tomorrow for some good news.", "2026-10-28T06:29:00.000Z", [rel("quotes", c10Reply)]);

  // Nov background post naming Codex + resets for Dec 2 & Dec 3 (within 30d background_days)
  const bgNov = makeObs(
    "2123000000000000001",
    "We continue running global Codex and ChatGPT Work usage limit resets for paid accounts.",
    "2026-11-18T18:00:00.000Z",
  );

  // Case 11 (2026-12-02): "Took a while longer to propagate, but all done. Tomorrow, we reset again..." quoting Dec 1
  const c11Plan = makeObs("2127647342405054646", "Global reset tomorrow around 4pm PST. We're so back", "2026-12-01T06:13:00.000Z");
  const c11Anchor = makeObs(
    "2127987172976529572",
    "Took a while longer to propagate, but all done. Tomorrow, we reset again. Will just say that it will by by EOD and not a specific time to give a little more flexibility.",
    "2026-12-02T04:44:00.000Z",
    [rel("quotes", c11Plan)],
  );

  // Case 12 (2026-12-03): standalone 27.05h after Case 11 -> pulls Dec 2 + Dec 1 via 36h window & windowRelated
  const c12Anchor = makeObs(
    "2128395632465576043",
    "My dot just confirmed that the reset is done",
    "2026-12-03T07:47:00.000Z",
  );

  const allObs = [
    c1Plan, c1Anchor,
    c2Plan, c2Anchor, c2Pro500Bug,
    bgOct4, c3Anchor,
    c4Root, c4Reply, c4Anchor,
    bgWithBanked, c5Root, c5Reply, c5Anchor,
    c6Root, c6Reply, c6Anchor,
    c7Plan, c7Anchor,
    c8Parent, c8Anchor,
    c9Root, c9Reply, c9Anchor,
    c10Root, c10Reply, c10Anchor,
    bgNov, c11Plan, c11Anchor,
    c12Anchor,
  ];
  await store.appendMany(allObs);

  const reprocessNow = "2026-12-03T09:00:00.000Z";
  // Verify Case 12 bundle includes both Case 11 (27.05h earlier) and its quoted Dec 1 parent (49.5h earlier)
  const c12Bundle = buildResetReviewBundle(c12Anchor, allObs, config, reprocessNow);
  assert.equal(c12Bundle.incomplete, false);
  assert.ok(c12Bundle.evidence.some((e) => e.status_id === "2127987172976529572"));
  assert.ok(c12Bundle.evidence.some((e) => e.status_id === "2127647342405054646"));

  const byAnchorId = new Map([
    ["2103911959544610829", () => ({
      decision: "confirmed", subject: "Codex", confidence: 0.96, reason: "确认平台重置完成。",
      citations: [
        { observation_ref: recordRef(c1Anchor), quote: "Resets all propagated.", purpose: "completion" },
        { observation_ref: recordRef(c1Plan), quote: "we’ll reset usage limits for all paid users across codex and ChatGPT work", purpose: "scope" },
      ],
    })],
    ["2106131810921136451", () => ({
      decision: "confirmed", subject: "Global reset", confidence: 0.94, reason: "Pro 500 局部故障调查不推翻已传播的平台重置。",
      citations: [
        { observation_ref: recordRef(c2Anchor), quote: "Reset all propagated. Enjoy.", purpose: "completion" },
        { observation_ref: recordRef(c2Plan), quote: "Global reset landing tomorrow 10am PST for all paid ChatGPT accounts.", purpose: "scope" },
        { observation_ref: recordRef(c1Plan), quote: "we’ll reset usage limits for all paid users across codex and ChatGPT work", purpose: "product" },
      ],
    })],
    ["2107676072871600470", () => ({
      decision: "confirmed", subject: "Codex", confidence: 0.93, reason: "28天系列明确包含 codex/work 用户全量重置。",
      citations: [
        { observation_ref: recordRef(c3Anchor), quote: "Therefore ... the reset has been processed. Enjoy!", purpose: "completion" },
        { observation_ref: recordRef(c3Anchor), quote: "the community demands a reset.", purpose: "scope" },
        { observation_ref: recordRef(bgOct4), quote: "relevant for most codex/work users or ship a full reset", purpose: "product" },
      ],
    })],
    ["2109132167112782291", () => ({
      decision: "confirmed", subject: "Global reset", confidence: 0.95, reason: "跨句完成声明并引用 Day 6 全球重置。",
      citations: [
        { observation_ref: recordRef(c4Anchor), quote: "Put the reset in the bag. All propagated.", purpose: "completion" },
        { observation_ref: recordRef(c4Reply), quote: "Re Global reset by EOD.", purpose: "scope" },
        { observation_ref: recordRef(bgOct4), quote: "relevant for most codex/work users or ship a full reset", purpose: "product" },
      ],
    })],
    ["2109873287853707513", () => ({
      decision: "confirmed", subject: "Global reset", confidence: 0.92, reason: "第二句确认完成，背景同时提及 banked 不影响产品归属。",
      citations: [
        { observation_ref: recordRef(c5Anchor), quote: "It's done.", purpose: "completion" },
        { observation_ref: recordRef(c5Reply), quote: "Re Global reset landing by EOD PST time.", purpose: "scope" },
        { observation_ref: recordRef(bgWithBanked), quote: "both full resets and any banked reset apply across Codex and ChatGPT Work paid accounts.", purpose: "product" },
      ],
    })],
    ["2110618732666257557", () => ({
      decision: "confirmed", subject: "Day 10/ Reset", confidence: 0.94, reason: "2跳引用链指向 Day 10 重置。",
      citations: [
        { observation_ref: recordRef(c6Anchor), quote: "Done and dusted", purpose: "completion" },
        { observation_ref: recordRef(c6Root), quote: "Day 10/ Reset", purpose: "scope" },
        { observation_ref: recordRef(bgOct4), quote: "relevant for most codex/work users or ship a full reset", purpose: "product" },
      ],
    })],
    ["2111566005684289735", () => ({
      decision: "confirmed", subject: "Le limit reset", confidence: 0.91, reason: "独立完成帖对应 4.8 小时前同权威重置预告。",
      citations: [
        { observation_ref: recordRef(c7Anchor), quote: "Done", purpose: "completion" },
        { observation_ref: recordRef(c7Plan), quote: "Day 13/ Le limit reset", purpose: "scope" },
        { observation_ref: recordRef(bgOct4), quote: "relevant for most codex/work users or ship a full reset", purpose: "product" },
      ],
    })],
    ["2112432076767289678", () => ({
      decision: "confirmed", subject: "Day 15", confidence: 0.92, reason: "即时赠予式完成声明，无延期自回复。",
      citations: [
        { observation_ref: recordRef(c8Anchor), quote: "and reset. Enjoy.", purpose: "completion" },
        { observation_ref: recordRef(c8Anchor), quote: "Day 15/ Nevermind, we're still cooking... and reset. Enjoy.", purpose: "scope" },
        { observation_ref: recordRef(bgOct4), quote: "relevant for most codex/work users or ship a full reset", purpose: "product" },
      ],
    })],
    ["2114237083652882932", () => ({
      decision: "confirmed", subject: "Day 20/ Rest and reset", confidence: 0.95, reason: "首句确认已传播，次句明日祝福不否定完成。",
      citations: [
        { observation_ref: recordRef(c9Anchor), quote: "It is all propagated.", purpose: "completion" },
        { observation_ref: recordRef(c9Root), quote: "Day 20/ Rest and reset", purpose: "scope" },
        { observation_ref: recordRef(bgOct4), quote: "relevant for most codex/work users or ship a full reset", purpose: "product" },
      ],
    })],
    ["2115330127886463244", () => ({
      decision: "confirmed", subject: "Day 23", confidence: 0.95, reason: "首句确认完成，2跳链指向 Day 23 重置。",
      citations: [
        { observation_ref: recordRef(c10Anchor), quote: "And it's done.", purpose: "completion" },
        { observation_ref: recordRef(c10Root), quote: "Just kidding, today is a reset.", purpose: "scope" },
        { observation_ref: recordRef(bgOct4), quote: "relevant for most codex/work users or ship a full reset", purpose: "product" },
      ],
    })],
    ["2127987172976529572", () => ({
      decision: "confirmed", subject: "Global reset", confidence: 0.94, reason: "首句确认今日传播完成，后句预告次日重置。",
      citations: [
        { observation_ref: recordRef(c11Anchor), quote: "Took a while longer to propagate, but all done.", purpose: "completion" },
        { observation_ref: recordRef(c11Plan), quote: "Global reset tomorrow around 4pm PST.", purpose: "scope" },
        { observation_ref: recordRef(bgNov), quote: "global Codex and ChatGPT Work usage limit resets for paid accounts.", purpose: "product" },
      ],
    })],
    ["2128395632465576043", () => ({
      decision: "confirmed", subject: "Global reset", confidence: 0.93, reason: "36小时窗口拉入次日重置预告及其引用的 Global reset。",
      citations: [
        { observation_ref: recordRef(c12Anchor), quote: "My dot just confirmed that the reset is done", purpose: "completion" },
        { observation_ref: recordRef(c11Plan), quote: "Global reset tomorrow around 4pm PST.", purpose: "scope" },
        { observation_ref: recordRef(bgNov), quote: "global Codex and ChatGPT Work usage limit resets for paid accounts.", purpose: "product" },
      ],
    })],
  ]);

  const assessor = {
    requestContent: async (bundle) => {
      const anchorItem = bundle.evidence.find((e) =>
        e.observation_ref.record_id === bundle.anchor_ref.record_id &&
        e.observation_ref.revision === bundle.anchor_ref.revision
      );
      const factory = byAnchorId.get(anchorItem?.status_id);
      assert.ok(factory, `Unexpected candidate reviewed: ${anchorItem?.status_id} (${anchorItem?.text})`);
      return JSON.stringify(factory());
    },
  };

  const processed = await processRecords(store, config, {
    now: reprocessNow,
    fullHistory: true,
    resetReviewAssessor: assessor,
    resetReviewClock: () => reprocessNow,
  });
  assert.equal(processed.resetReview.reviewed, 12);
  assert.equal(processed.resetReview.confirmed, 12);
  assert.equal(processed.resetReview.pending, 0);

  const history = await loadConfirmedHistoryResults(store, config);
  assert.equal(history.length, 12);
  const confirmedUrls = new Set(history.map((row) => row.source.canonical_url));
  for (const id of byAnchorId.keys()) {
    assert.ok(
      confirmedUrls.has(`https://x.com/thsottiaux/status/${id}`),
      `Expected status ${id} in confirmed history results`,
    );
  }
});

test("banked resets, replies/praise, future-schedule plans, and banked-parent quotes stay strictly rejected", async (t) => {
  const directory = await fs.mkdtemp("/tmp/reset-review-negatives-");
  t.after(() => fs.rm(directory, { recursive: true, force: true }));
  const config = await loadConfig({
    configPath: "config/tibo-authority-live.json",
    overrides: {
      runtime: { data_dir: directory },
      extractor: {
        semantic_assistance: { enabled: true, token_file: "/unused-test-token" },
      },
    },
  });
  const store = await new SqliteStore(directory).init();
  t.after(() => store.close());

  const makeObs = (id, content, at, relations = [], author = {
    identity_id: "person_tibo_sottiaux", provider_author_id: "thsottiaux", display_handle: "@thsottiaux",
  }) => rawObservationFromItem({
    provider_item_id: id,
    canonical_url: `https://x.com/${author.provider_author_id}/status/${id}`,
    published_at: at,
    author,
    content: { text: content, media_type: "text/plain", language: "en" },
    native_relations: relations,
  }, {
    providerName: "rsshub_x_timeline",
    providerVersion: "test",
    config: config.providers.rsshub_x_timeline,
    firstSeenAt: at,
    fetchedAt: at,
  });
  const rel = (type, parent) => ({
    type,
    provider_item_id: parent.data.provider_item_id,
    url: parent.data.canonical_url,
  });

  // Authoritative background + recent non-banked announcement to stress-test false attachment
  const bgCodex = makeObs("2110000000000000001", "Full resets cover all paid Codex and ChatGPT Work accounts.", "2026-10-05T12:00:00.000Z");
  const recentPlan = makeObs("2110000000000000002", "Global reset tomorrow around 4pm PST.", "2026-10-16T10:00:00.000Z");
  const communityPost = makeObs(
    "2110000000000000003",
    "Great feature rollout!",
    "2026-10-16T11:00:00.000Z",
    [],
    { identity_id: "person_tsoinotes", provider_author_id: "TsoiNotes", display_handle: "@TsoiNotes" },
  );

  // Banked resets + banked-parent quote
  const banked1 = makeObs("2110000000000000010", "Banked 1/2", "2026-10-16T12:00:00.000Z");
  const banked2 = makeObs("2110000000000000011", "Day 28/ Banked 2/2", "2026-10-16T12:05:00.000Z");
  const bankedOnline = makeObs("2110000000000000012", "Banked reset is online", "2026-10-16T12:10:00.000Z");
  const bankedParent = makeObs("2110000000000000013", "Day 3/ Loading a banked reset for everyone to use whenever.", "2026-10-16T12:15:00.000Z");
  const bankedQuotedLanded = makeObs("2110000000000000014", "Confirmed landed across all accounts", "2026-10-16T13:00:00.000Z", [rel("quotes", bankedParent)]);
  const bankedQuotedPropagated = makeObs("2110000000000000015", "All propagated.", "2026-10-16T13:05:00.000Z", [rel("quotes", bankedParent)]);
  const bankedBusiness = makeObs("2110000000000000016", "To all the ChatGPT Business teams: we added a banked reset for you.", "2026-10-16T13:10:00.000Z");
  const bankedActivated = makeObs("2110000000000000017", "the banked reset has been activated across all accounts.", "2026-10-16T13:15:00.000Z");

  // Replies / praise / unrelated "done" (even within 36h of recentPlan!)
  const wellDone = makeObs("2110000000000000020", "Re @TsoiNotes Well done", "2026-10-16T14:00:00.000Z", [rel("reply", communityPost)]);
  const mustBeDone = makeObs("2110000000000000021", "Re @itsmattfranco It must be done", "2026-10-16T14:05:00.000Z");
  const getItDone = makeObs("2110000000000000022", "I have never in my life achieved inbox zero until I just made it an active goal for my dot to help get it done.", "2026-10-16T14:10:00.000Z");
  const replyBareDone = makeObs("2110000000000000023", "Re @TsoiNotes Done", "2026-10-16T14:15:00.000Z", [rel("reply", communityPost)]);

  // Pure schedule / same-day plan announcements without completion
  const day6 = makeObs("2110000000000000030", "Day 6/ Reset", "2026-10-16T15:00:00.000Z");
  const day6Reply = makeObs("2110000000000000031", "Re Global reset by EOD. May the tokens do good things for you.", "2026-10-16T15:01:00.000Z", [rel("reply", day6)]);
  const day17 = makeObs("2110000000000000032", "Day 17/ The community has spoken, it's reset day today", "2026-10-16T15:10:00.000Z");
  const day17Reply = makeObs("2110000000000000033", "Re Lands tomorrow before 10am PST.", "2026-10-16T15:11:00.000Z", [rel("reply", day17)]);
  const day18 = makeObs("2110000000000000034", "Day 18/ Big update coming. But yes… that’s a reset!", "2026-10-16T15:20:00.000Z");
  const day18Reply = makeObs("2110000000000000035", "Re Landing tomorrow before 10am PST", "2026-10-16T15:21:00.000Z", [rel("reply", day18)]);
  const day21 = makeObs("2110000000000000036", "Day 21/ Shipping soon. But today is a reset.", "2026-10-16T15:30:00.000Z");

  // Immediate gift cue invalidated by a clarifying future-schedule self-reply
  const giftWithFutureReply = makeObs("2110000000000000040", "Day 22/ Still cooking... and reset. Enjoy.", "2026-10-16T16:00:00.000Z");
  const giftFutureSelfReply = makeObs("2110000000000000041", "Re Lands tomorrow before 10am PST.", "2026-10-16T16:02:00.000Z", [rel("reply", giftWithFutureReply)]);

  // Standalone "Done" immediately after a banked reset (even when a non-banked reset happened 20h earlier)
  const bankedAfterPlan = makeObs("2110000000000000050", "Day 28/ Banked reset 2/2 coming soon.", "2026-10-16T18:00:00.000Z");
  const standaloneDoneAfterBanked = makeObs("2110000000000000051", "Done", "2026-10-16T20:00:00.000Z");

  const allNegatives = [
    bgCodex, recentPlan, communityPost,
    banked1, banked2, bankedOnline, bankedParent, bankedQuotedLanded, bankedQuotedPropagated, bankedBusiness, bankedActivated,
    wellDone, mustBeDone, getItDone, replyBareDone,
    day6, day6Reply, day17, day17Reply, day18, day18Reply, day21,
    giftWithFutureReply, giftFutureSelfReply,
    bankedAfterPlan, standaloneDoneAfterBanked,
  ];
  await store.appendMany(allNegatives);

  const checkNow = "2026-10-17T00:00:00.000Z";
  let llmCalls = 0;
  const assessor = {
    requestContent: async (bundle) => {
      llmCalls += 1;
      throw new Error(`Negative counterexample must not enter reset review: ${JSON.stringify(bundle.anchor_ref)}`);
    },
  };
  const processed = await processRecords(store, config, {
    now: checkNow,
    fullHistory: true,
    resetReviewAssessor: assessor,
    resetReviewClock: () => checkNow,
  });
  assert.equal(llmCalls, 0);
  assert.equal(processed.resetReview.reviewed, 0);
  assert.deepEqual(await loadConfirmedHistoryResults(store, config), []);

  // Adversarial check: even if forged LLM response claims confirmed, resetReviewEvidenceValid rejects!
  const { resetReviewPolicy } = await import("../src/semantic-assistance/reset-review.mjs");
  const { hashLabel } = await import("../src/core/hash.mjs");
  const policyHash = hashLabel(resetReviewPolicy(config));
  for (const [candidate, completionQuote, scopeObs, scopeQuote] of [
    [bankedQuotedPropagated, "All propagated.", bankedParent, "Loading a banked reset"],
    [replyBareDone, "Re @TsoiNotes Done", recentPlan, "Global reset tomorrow around 4pm PST."],
    [giftWithFutureReply, "and reset. Enjoy.", giftWithFutureReply, "and reset. Enjoy."],
  ]) {
    const forgedReview = {
      policy_version: "authority-reset-review/2",
      policy_hash: policyHash,
      model: config.extractor.semantic_assistance.model,
      decision: "confirmed",
      subject: "Codex",
      confidence: 0.99,
      reason: "adversarial",
      knowledge_cutoff: checkNow,
      completed_at: checkNow,
      input_hash: "sha256:" + "a".repeat(64),
      response_hash: "sha256:" + "b".repeat(64),
      citations: [
        { observation_ref: recordRef(candidate), quote: completionQuote, purpose: "completion" },
        { observation_ref: recordRef(scopeObs), quote: scopeQuote, purpose: "scope" },
        { observation_ref: recordRef(bgCodex), quote: bgCodex.data.content.text, purpose: "product" },
      ],
      window: { start: "2026-10-15T00:00:00.000Z", end: "2026-10-16T17:00:00.000Z", boundary: "[start,end)" },
    };
    assert.equal(
      resetReviewEvidenceValid(forgedReview, candidate, allNegatives, config),
      false,
      `Adversarial review must fail for ${candidate.data.content.text}`,
    );
  }
  assert.equal(ownResetCompletion("Re @TsoiNotes Well done", true), false);
  assert.equal(ownResetCompletion("Re @itsmattfranco It must be done", true), false);
  assert.equal(ownResetCompletion("I have never in my life achieved inbox zero until I just made it an active goal for my dot to help get it done.", true), false);
});
