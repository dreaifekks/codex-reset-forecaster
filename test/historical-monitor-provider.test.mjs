import assert from "node:assert/strict";
import fs from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import test from "node:test";
import { loadConfig } from "../src/core/config.mjs";
import {
  historicalDailyLedgerAttestationReasons,
  historicalDailyLedgerContractHash,
} from "../src/core/coverage-contract.mjs";
import { processRecords } from "../src/pipeline/run.mjs";
import { collectAndProject } from "../src/pipeline/collect-and-project.mjs";
import {
  HistoricalMonitorProvider,
  parseHistoricalMonitorHtml,
  timestampFromXSnowflake,
} from "../src/providers/historical-monitor-provider.mjs";
import {
  adequateCoverageIntervals,
  coverageAssertions,
  verifyCoverageAssertionEvidence,
} from "../src/pipeline/coverage.mjs";
import { SqliteStore } from "../src/store/sqlite-store.mjs";

const ITEMS = [
  {
    id: "2075330198887940337",
    at: "2026-07-09T21:24:11.842Z",
    text: "Enjoy a full reset of your usage limits for ChatGPT Work and Codex. Propagating in the next hour.",
  },
  {
    id: "2075641131002700120",
    at: "2026-07-10T17:59:43.835Z",
    text: "We have reset usage limits across Codex and ChatGPT Work.",
  },
];

const LINKED_ITEM = {
  id: "2075200000000000000",
  text: "We are investigating elevated Codex usage drain and working on a fix.",
};

function archiveHtml() {
  const coverage = ["2026-07-09", "2026-07-10", "2026-07-11"]
    .map((date, index) => `<button data-date="${date}" data-count="${index < 2 ? 1 : 0}"></button>`)
    .join("");
  const items = ITEMS.map((item) => `
    <li class="log-item">
      <span data-datetime="${item.at}"></span>
      <p class="log-item-text">${item.text.replaceAll("&", "&amp;")}</p>
      <a href="https://x.com/thsottiaux/status/${item.id}">View</a>
    </li>`).join("");
  return `${coverage}<ol>${items}</ol>`;
}

function oembed(item) {
  const linkedPost = item.id === ITEMS[0].id
    ? ' <a href="https://t.co/incident-context">https://t.co/incident-context</a>'
    : "";
  return {
    url: `https://x.com/thsottiaux/status/${item.id}`,
    author_name: "Tibo",
    author_url: "https://x.com/thsottiaux",
    html: `<blockquote><p lang="en">${item.text}${linkedPost}</p></blockquote>`,
  };
}

const AUTHORITY_OUTCOME_DEFINITION = {
  version: "authority-announced-platform-reset/2",
  event_semantics: "qualifying_authority_completion_statement",
  authority_identity_ids: ["person_tibo_sottiaux"],
  scope_policy: "explicit-platform-or-authority-general-codex/1",
  negative_label_policy: "authoritative_daily_ledger_absence",
};

const AUTHORITY_TARGET = {
  vendor: "openai",
  product: "codex",
  population: "platform",
  plans: ["paid"],
  regions: ["global"],
  quota_bucket: null,
};

const AUTHORITY_ATTESTATION = {
  version: "historical-daily-authority-ledger/1",
  provider: "historical_monitor",
  independent: true,
  attestor: "https://archive.example/",
  method: "contiguous_daily_grid+x_oembed+snowflake",
  exhaustive_for: "qualifying_completed_platform_reset_outcomes",
  target_scope: AUTHORITY_TARGET,
  confirmation_identity_ids: ["person_tibo_sottiaux"],
  day_close_lag_hours: 36,
  minimum_stability_hours: 6,
};

test("authority ledger coverage requires the versioned scope policy", () => {
  const reasons = historicalDailyLedgerAttestationReasons({
    attestation: AUTHORITY_ATTESTATION,
    outcomeDefinition: {
      ...AUTHORITY_OUTCOME_DEFINITION,
      scope_policy: "legacy-explicit-only/1",
    },
    providerName: "historical_monitor",
    sourceUrl: "https://archive.example/",
    target: AUTHORITY_TARGET,
    confirmationIdentityIds: ["person_tibo_sottiaux"],
  });
  assert.ok(reasons.includes("outcome_definition_scope_policy_invalid"));
});

async function authoritativeHarness(t) {
  const directory = await fs.mkdtemp(path.join(os.tmpdir(), "reset-historical-authority-"));
  t.after(() => fs.rm(directory, { recursive: true, force: true }));
  const clock = {
    now: new Date("2026-07-11T06:00:00.000Z"),
    html: archiveHtml(),
  };
  const config = await loadConfig({ overrides: {
    runtime: { data_dir: directory },
    outcome_definition: AUTHORITY_OUTCOME_DEFINITION,
    target: AUTHORITY_TARGET,
    providers: { historical_monitor: {
      enabled: true,
      base_url: "https://archive.example/",
      verify_x_oembed: false,
      discover_linked_posts: false,
      coverage_adequacy: "negative_label_eligible",
      coverage_completeness_attestation: AUTHORITY_ATTESTATION,
    } },
    model: { outcome_coverage_providers: ["historical_monitor"] },
  } });
  const store = await new SqliteStore(directory).init();
  const provider = new HistoricalMonitorProvider({
    config: config.providers.historical_monitor,
    target: config.target,
    outcomeDefinition: config.outcome_definition,
    fetchFn: async (input) => {
      assert.equal(new URL(input).origin, "https://archive.example");
      return new Response(clock.html);
    },
    now: () => new Date(clock.now),
  });
  return { clock, config, directory, provider, store };
}

test("archive failures wait for the refresh interval without claiming recovery", async (t) => {
  const { clock, config, store } = await authoritativeHarness(t);
  let requests = 0;
  let failing = true;
  const provider = new HistoricalMonitorProvider({
    config: { ...config.providers.historical_monitor, refresh_interval_hours: 6 },
    target: config.target,
    outcomeDefinition: config.outcome_definition,
    now: () => new Date(clock.now),
    fetchFn: async () => {
      requests += 1;
      if (failing) throw new Error("archive unavailable");
      return new Response(clock.html);
    },
  });
  await assert.rejects(provider.collect(store), /archive unavailable/);
  clock.now = new Date("2026-07-11T11:59:59.999Z");
  const skipped = await provider.collect(store);
  assert.equal(skipped.fetched, false);
  assert.equal(skipped.next_fetch_at, "2026-07-11T12:00:00.000Z");
  assert.equal(skipped.health.ok, false);
  assert.equal(skipped.health.error, "archive unavailable");
  assert.equal(requests, 1);
  assert.equal((await store.readState("historical-monitor-provider")).last_success_at, undefined);
  failing = false;
  clock.now = new Date("2026-07-11T12:00:00.000Z");
  assert.equal((await provider.collect(store)).health.ok, true);
  assert.equal(requests, 2);
  assert.equal((await store.readState("historical-monitor-provider")).last_error, null);
});

test("a reference archive cannot revise stored evidence or training coverage", async (t) => {
  const { clock, provider, store } = await authoritativeHarness(t);
  await provider.collect(store, { force: true });
  clock.now = new Date("2026-07-12T18:00:00.000Z");
  await provider.collect(store, { force: true });
  const coverage = await coverageAssertions(store, ["historical_monitor"]);
  await processRecords(store, (await loadConfig({ overrides: {
    outcome_definition: AUTHORITY_OUTCOME_DEFINITION,
    target: AUTHORITY_TARGET,
  } })), { now: clock.now });
  const outcomes = await store.all("reset_outcome");
  assert.ok(outcomes.some((record) => record.data.status === "confirmed"));
  const before = (await store.all("raw_observation")).filter((r) => r.data.content.media_type === "text/plain");
  provider.evidencePolicy = {
    version: "primary-full-text/1", primary_providers: ["rsshub_x_timeline"],
    effective_at: "2026-07-13T00:00:00.000Z",
  };
  clock.now = new Date("2026-07-13T06:00:00.000Z");
  clock.html = clock.html.replace(ITEMS[1].text, "We have not reset usage limits across Codex.");
  const result = await provider.collect(store, { force: true });
  assert.equal(result.reference_only, true);
  assert.equal(result.collected, 0);
  assert.deepEqual(await coverageAssertions(store, ["historical_monitor"]), coverage);
  assert.deepEqual((await store.all("raw_observation")).filter((r) => r.data.content.media_type === "text/plain"), before);
  assert.equal((await store.readState("historical-monitor-provider")).last_error, null);
  const primaryConfig = await loadConfig({ overrides: {
    outcome_definition: AUTHORITY_OUTCOME_DEFINITION,
    target: AUTHORITY_TARGET,
    live_evidence_policy: provider.evidencePolicy,
  } });
  await processRecords(store, primaryConfig, { now: clock.now });
  assert.deepEqual(await store.all("reset_outcome"), outcomes);
});

test("historical monitor preserves source evidence without treating its date grid as negative coverage", async (t) => {
  const directory = await fs.mkdtemp(path.join(os.tmpdir(), "reset-historical-monitor-"));
  t.after(() => fs.rm(directory, { recursive: true, force: true }));
  const config = await loadConfig({ overrides: {
    runtime: { data_dir: directory },
    providers: { historical_monitor: {
      enabled: true,
      base_url: "https://archive.example/",
      x_oembed_url: "https://oembed.example/",
    } },
    model: { outcome_coverage_providers: ["historical_monitor"] },
  } });
  const now = new Date("2026-07-12T12:00:00Z");
  const fetchFn = async (input) => {
    const url = new URL(input);
    if (url.origin === "https://archive.example") return new Response(archiveHtml());
    if (url.origin === "https://t.co") {
      return { url: `https://x.com/thsottiaux/status/${LINKED_ITEM.id}` };
    }
    const id = url.searchParams.get("url").match(/status\/(\d+)/)[1];
    const item = [...ITEMS, LINKED_ITEM].find((candidate) => candidate.id === id);
    return new Response(JSON.stringify(oembed(item)), {
      headers: { "content-type": "application/json" },
    });
  };
  const store = await new SqliteStore(directory).init();
  const provider = new HistoricalMonitorProvider({
    config: config.providers.historical_monitor,
    fetchFn,
    now: () => now,
  });
  const collected = await provider.collect(store, { force: true });
  assert.equal(collected.collected, 2);
  assert.equal(collected.verified_items, 2);
  assert.equal(collected.verified_archive_items, 2);
  assert.equal(collected.discovered_linked_items, 0);
  assert.deepEqual(collected.coverage, {
    start: "2026-07-09T00:00:00.000Z",
    end: "2026-07-12T00:00:00.000Z",
  });

  const observations = (await store.all("raw_observation"))
    .filter((record) => record.data.content.media_type === "text/plain");
  assert.equal(observations.length, 2);
  assert.equal(observations[0].data.first_seen_at, now.toISOString());
  assert.equal(observations[0].data.availability_attestation.available_at, ITEMS[0].at);
  assert.equal(observations[0].data.availability_attestation.verification, "x_oembed+snowflake");
  assert.equal(timestampFromXSnowflake(ITEMS[0].id), ITEMS[0].at);
  assert.deepEqual(observations[0].data.native_relations, []);

  const processing = await processRecords(store, config, { now });
  assert.equal(processing.outcomes.adjudicated, 1);
  assert.deepEqual(new Set(processing.normalized.records.map((record) => record.data.available_at)), new Set([
    ...ITEMS.map((item) => item.at),
  ]));
  assert.deepEqual(await adequateCoverageIntervals(store, ["historical_monitor"]), []);
  const assertions = await coverageAssertions(store, ["historical_monitor"]);
  assert.equal(assertions.length, 1);
  assert.equal(assertions[0].adequacy, "outcome_only");
  assert.ok(assertions[0].evidence_refs.some((reference) =>
    reference.kind === "archive_snapshot" &&
    reference.html_sha256 &&
    reference.coverage_grid_sha256,
  ));
  assert.equal((await provider.collect(store, { force: true })).collected, 0);
});

test("historical monitor parser accepts added card attributes without changing the ledger", () => {
  const expected = parseHistoricalMonitorHtml(archiveHtml());
  for (const html of [
    archiveHtml()
      .replaceAll('<li class="log-item">', '<li class="log-item" data-tweet-id="display-id">')
      .replaceAll('<p class="log-item-text">', '<p class="log-item-text" data-role="tweet-display-text">'),
    archiveHtml()
      .replaceAll('<li class="log-item">', '<li data-tweet-id="display-id" class="log-item">')
      .replaceAll('<p class="log-item-text">', '<p data-role="tweet-display-text" class="log-item-text">'),
  ]) {
    assert.deepEqual(parseHistoricalMonitorHtml(html), expected);
  }
});

test("historical monitor parser quarantines same-day clock drift and rejects cross-day drift", () => {
  assert.throws(
    () => parseHistoricalMonitorHtml(archiveHtml().replace("2026-07-10\"", "2026-07-12\"")),
    /coverage gap|Conflicting archive coverage/,
  );
  const sameDay = parseHistoricalMonitorHtml(
    archiveHtml().replace(ITEMS[0].at, "2026-07-09T20:24:11.000Z"),
  );
  assert.deepEqual(sameDay.coverageIneligibleDates, ["2026-07-09"]);
  assert.deepEqual(sameDay.timestampMismatches, [{
    provider_item_id: ITEMS[0].id,
    archive_published_at: "2026-07-09T20:24:11.000Z",
    snowflake_published_at: ITEMS[0].at,
    utc_date: "2026-07-09",
  }]);
  assert.throws(
    () => parseHistoricalMonitorHtml(
      archiveHtml().replace(ITEMS[0].at, "2026-07-08T20:24:11.000Z"),
    ),
    /UTC day does not match X snowflake/,
  );
  assert.throws(
    () => parseHistoricalMonitorHtml(
      archiveHtml().replace('data-date="2026-07-09" data-count="1"', 'data-date="2026-07-09" data-count="2"'),
    ),
    /item count mismatch.*2026-07-09/,
  );
  assert.throws(
    () => parseHistoricalMonitorHtml(
      archiveHtml().replace('<li class="log-item">', '<li class="log-item-drifted">'),
    ),
    /item count mismatch/,
  );
});

test("same-day clock correction requires matching X oEmbed identity and text", async () => {
  const runConfig = await loadConfig();
  const correctedHtml = archiveHtml()
    .replace(ITEMS[1].at, "2026-07-10T12:00:00.000Z")
    .replace(ITEMS[1].text, `@dtzy_88 ${ITEMS[1].text}`);
  const item = parseHistoricalMonitorHtml(correctedHtml).items[1];
  const provider = new HistoricalMonitorProvider({
    config: {
      ...runConfig.providers.historical_monitor,
      x_oembed_url: "https://oembed.example/",
    },
    fetchFn: async () => new Response(JSON.stringify(oembed(ITEMS[1])), {
      headers: { "content-type": "application/json" },
    }),
  });
  const verified = await provider.verifyWithOEmbed(item);
  assert.equal(verified.published_at, ITEMS[1].at);
  assert.equal(
    verified.timestamp_verification,
    "same_utc_day_snowflake_correction",
  );

  await assert.rejects(
    provider.verifyWithOEmbed({
      ...item,
      archive_text: "A different archived post body.",
    }),
    /Archive text does not match X oEmbed/,
  );
});

test("clock-corrected archive cards may omit one trailing X attachment link", async () => {
  const runConfig = await loadConfig();
  const item = parseHistoricalMonitorHtml(archiveHtml()
    .replace(ITEMS[1].at, "2026-07-10T12:00:00.000Z")).items[1];
  const link = "https://t.co/WBM38JotGO";
  let payload = oembed(ITEMS[1]);
  payload.html = payload.html.replace("</p>", ` <a href="${link}">${link}</a></p>`);
  const provider = new HistoricalMonitorProvider({
    config: runConfig.providers.historical_monitor,
    fetchFn: async () => Response.json(payload),
  });
  const verified = await provider.verifyWithOEmbed(item);
  assert.equal(verified.text, `${ITEMS[1].text} ${link}`);
  assert.deepEqual(verified.short_links, [link]);
  assert.deepEqual(verified.oembed, payload);
  assert.equal(verified.timestamp_verification, "same_utc_day_snowflake_correction");
  for (const archive_text of ["An actually different body.", `${item.archive_text} https://t.co/other`]) {
    await assert.rejects(provider.verifyWithOEmbed({ ...item, archive_text }), /Archive text does not match/);
  }
  payload = { ...payload, html: payload.html.replaceAll(link, "https://example.com/attachment") };
  await assert.rejects(provider.verifyWithOEmbed(item), /Archive text does not match/);
});

test("same-day clock drift never matures into negative-label coverage", async (t) => {
  const { clock, provider, store } = await authoritativeHarness(t);
  clock.html = archiveHtml().replace(
    ITEMS[0].at,
    "2026-07-09T20:24:11.000Z",
  );
  clock.now = new Date("2026-07-12T12:00:00.000Z");
  const first = await provider.collect(store, { force: true });
  assert.deepEqual(first.coverage_ineligible_dates, ["2026-07-09"]);
  assert.equal(first.timestamp_mismatches.length, 1);

  clock.now = new Date("2026-07-12T18:00:00.000Z");
  await provider.collect(store, { force: true });
  const assertions = await coverageAssertions(store, ["historical_monitor"]);
  assert.ok(assertions.some((assertion) =>
    assertion.start === "2026-07-10T00:00:00.000Z" &&
    assertion.adequacy === "negative_label_eligible"
  ));
  assert.ok(!assertions.some((assertion) =>
    assertion.start === "2026-07-09T00:00:00.000Z" &&
    assertion.adequacy === "negative_label_eligible"
  ));
});

test("new same-day clock drift revokes an already eligible UTC day", async (t) => {
  const { clock, provider, store } = await authoritativeHarness(t);
  clock.now = new Date("2026-07-12T12:00:00.000Z");
  await provider.collect(store, { force: true });
  clock.now = new Date("2026-07-12T18:00:00.000Z");
  await provider.collect(store, { force: true });
  assert.ok((await coverageAssertions(store, ["historical_monitor"]))
    .some((assertion) =>
      assertion.start === "2026-07-09T00:00:00.000Z" &&
      assertion.adequacy === "negative_label_eligible"
    ));

  clock.html = archiveHtml().replace(
    ITEMS[0].at,
    "2026-07-09T20:24:11.000Z",
  );
  clock.now = new Date("2026-07-12T19:00:00.000Z");
  await provider.collect(store, { force: true });
  const revised = (await coverageAssertions(store, ["historical_monitor"]))
    .find((assertion) =>
      assertion.start === "2026-07-09T00:00:00.000Z"
    );
  assert.equal(revised.adequacy, "outcome_only");
  assert.equal(revised.revision, 2);
  assert.match(revised.rationale, /same-day archive clock drift/);
});

test("historical monitor parser accepts preserved pre-grid items but rejects post-grid future items", () => {
  const preGridHtml = archiveHtml()
    .replace('<button data-date="2026-07-09" data-count="1"></button>', "");
  const parsed = parseHistoricalMonitorHtml(preGridHtml);
  assert.deepEqual(parsed.coverageDates, ["2026-07-10", "2026-07-11"]);
  assert.deepEqual(parsed.items.map((item) => item.id), ITEMS.map((item) => item.id));

  const postGridHtml = archiveHtml()
    .replace('<button data-date="2026-07-10" data-count="1"></button>', "")
    .replace('<button data-date="2026-07-11" data-count="0"></button>', "");
  assert.throws(
    () => parseHistoricalMonitorHtml(postGridHtml),
    /outside coverage grid for 2026-07-10/,
  );
});

test("authoritative daily coverage requires two stable snapshots and uses the second fetch clocks", async (t) => {
  const { clock, config, provider, store } = await authoritativeHarness(t);

  const first = await provider.collect(store, { force: true });
  assert.equal(first.coverage_pending, true);
  assert.deepEqual(first.coverage_assertions, []);
  assert.deepEqual(first.coverage_waiting, {
    schema_version: "coverage-waiting/1",
    status: "observing",
    reason_code: "coverage_stability_observation_pending",
    provider_id: "historical_monitor",
    candidate_count: 1,
    earliest_first_observed_at: "2026-07-11T06:00:00.000Z",
    earliest_recheck_at: "2026-07-11T12:00:00.000Z",
    observed_at: "2026-07-11T06:00:00.000Z",
  });
  assert.deepEqual(
    (await store.readState("historical-monitor-provider")).coverage_waiting,
    first.coverage_waiting,
  );
  assert.deepEqual(
    await adequateCoverageIntervals(
      store,
      ["historical_monitor"],
      { config },
    ),
    [],
  );

  const candidates = await store.readState("historical-monitor-coverage-candidates");
  assert.match(
    candidates.days["2026-07-09"].first_observation_ref,
    /^blob:\/\//,
  );
  assert.match(
    candidates.days["2026-07-09"].first_observation_hash,
    /^sha256:[a-f0-9]{64}$/,
  );
  assert.deepEqual(candidates.days["2026-07-09"], {
    coverage_contract_hash:
      candidates.days["2026-07-09"].coverage_contract_hash,
    authority_policy_hash: candidates.days["2026-07-09"].authority_policy_hash,
    day_ledger_hash: candidates.days["2026-07-09"].day_ledger_hash,
    first_observed_at: "2026-07-11T06:00:00.000Z",
    first_observation_ref:
      candidates.days["2026-07-09"].first_observation_ref,
    first_observation_hash:
      candidates.days["2026-07-09"].first_observation_hash,
    last_observed_at: "2026-07-11T06:00:00.000Z",
    observation_count: 1,
  });

  clock.now = new Date("2026-07-11T12:00:00.000Z");
  const second = await provider.collect(store);
  assert.equal(second.skipped, undefined);
  assert.equal(second.coverage_pending, false);
  assert.equal(second.coverage_waiting, null);
  assert.equal(second.coverage_assertions.length, 1);
  const [assertion] = second.coverage_assertions;
  assert.equal(assertion.start, "2026-07-09T00:00:00.000Z");
  assert.equal(assertion.end, "2026-07-10T00:00:00.000Z");
  assert.equal(assertion.adequacy, "negative_label_eligible");
  assert.equal(assertion.asserted_at, "2026-07-11T12:00:00.000Z");
  assert.equal(assertion.replay_available_at, "2026-07-11T12:00:00.000Z");
  assert.equal(assertion.evidence_refs[0].exhausted_at, "2026-07-11T12:00:00.000Z");
  assert.equal(assertion.evidence_refs[0].replay_available_at, "2026-07-11T12:00:00.000Z");

  const evidence = await store.readBlob(assertion.evidence_refs[0].ref);
  assert.equal(evidence.asserted_at, "2026-07-11T12:00:00.000Z");
  assert.equal(evidence.exhausted_at, "2026-07-11T12:00:00.000Z");
  assert.equal(evidence.replay_available_at, "2026-07-11T12:00:00.000Z");
  assert.deepEqual(await adequateCoverageIntervals(
    store,
    ["historical_monitor"],
    { config },
  ), [{
    start: "2026-07-09T00:00:00.000Z",
    end: "2026-07-10T00:00:00.000Z",
  }]);
});

test("collector waits without publishing a forecast while coverage stabilizes and no active model exists", async (t) => {
  const { clock, config, provider, store } = await authoritativeHarness(t);
  const result = await collectAndProject(store, config, {
    now: clock.now,
    providerInstances: { historical_monitor: provider },
  });

  assert.equal(result.status, "waiting_for_coverage");
  assert.equal(result.forecast, null);
  assert.deepEqual(result.coverage_waiting, {
    schema_version: "coverage-waiting/1",
    status: "waiting_for_coverage",
    reason_code: "coverage_stability_observation_pending",
    providers: ["historical_monitor"],
    candidate_count: 1,
    earliest_first_observed_at: "2026-07-11T06:00:00.000Z",
    earliest_recheck_at: "2026-07-11T12:00:00.000Z",
    recheck_due: false,
    observed_at: "2026-07-11T06:00:00.000Z",
  });
  assert.deepEqual(
    await adequateCoverageIntervals(
      store,
      ["historical_monitor"],
      { config },
    ),
    [],
  );
  const snapshot = await store.readPublishedJson("serving-snapshot", null);
  assert.equal(snapshot.prediction, null);
  assert.equal(snapshot.readiness.pipeline_status, "waiting_for_coverage");
});

test("a hot-switched authority contract forces a fresh stability observation", async (t) => {
  const {
    clock,
    config,
    directory,
    provider,
    store,
  } = await authoritativeHarness(t);
  await provider.collect(store, { force: true });
  clock.now = new Date("2026-07-11T12:00:00.000Z");
  await provider.collect(store, { force: true });
  assert.equal(
    (await adequateCoverageIntervals(
      store,
      ["historical_monitor"],
      { config },
    )).length,
    1,
  );

  const switchedIdentity = "person_tibo_sottiaux_contract_v2";
  const switchedTarget = {
    ...AUTHORITY_TARGET,
    quota_bucket: "contract-v2",
  };
  const switchedOutcomeDefinition = {
    ...AUTHORITY_OUTCOME_DEFINITION,
    authority_identity_ids: [switchedIdentity],
  };
  const switchedAttestation = {
    ...AUTHORITY_ATTESTATION,
    target_scope: switchedTarget,
    confirmation_identity_ids: [switchedIdentity],
    minimum_stability_hours: 7,
  };
  const switchedConfig = await loadConfig({ overrides: {
    runtime: { data_dir: directory },
    outcome_definition: switchedOutcomeDefinition,
    target: switchedTarget,
    providers: { historical_monitor: {
      enabled: true,
      base_url: "https://archive.example/",
      verify_x_oembed: false,
      discover_linked_posts: false,
      coverage_adequacy: "negative_label_eligible",
      coverage_completeness_attestation: switchedAttestation,
      confirmation_identities: [{
        username: "thsottiaux",
        identity_id: switchedIdentity,
        source_role: "product_lead",
      }],
    } },
    model: { outcome_coverage_providers: ["historical_monitor"] },
  } });

  const currentVerification = await verifyCoverageAssertionEvidence(
    store,
    (await coverageAssertions(store, ["historical_monitor"]))[0],
    { config: switchedConfig },
  );
  assert.equal(currentVerification.valid, false);
  assert.ok(
    currentVerification.reasons.includes(
      "historical_daily_ledger_current_contract_mismatch",
    ),
  );
  assert.deepEqual(
    await adequateCoverageIntervals(
      store,
      ["historical_monitor"],
      { config: switchedConfig },
    ),
    [],
  );

  clock.now = new Date("2026-07-11T12:01:00.000Z");
  const switchedProvider = new HistoricalMonitorProvider({
    config: switchedConfig.providers.historical_monitor,
    target: switchedConfig.target,
    outcomeDefinition: switchedConfig.outcome_definition,
    fetchFn: async (input) => {
      assert.equal(new URL(input).origin, "https://archive.example");
      return new Response(clock.html);
    },
    now: () => new Date(clock.now),
  });
  const refreshed = await switchedProvider.collect(store);
  assert.equal(refreshed.skipped, undefined);
  assert.equal(refreshed.invalidated_coverage_assertions, 1);
  assert.equal(refreshed.coverage_pending, true);
  assert.deepEqual(refreshed.coverage_waiting, {
    schema_version: "coverage-waiting/1",
    status: "observing",
    reason_code: "coverage_stability_observation_pending",
    provider_id: "historical_monitor",
    candidate_count: 1,
    earliest_first_observed_at: "2026-07-11T12:01:00.000Z",
    earliest_recheck_at: "2026-07-11T19:01:00.000Z",
    observed_at: "2026-07-11T12:01:00.000Z",
  });
  const [invalidated] = await coverageAssertions(
    store,
    ["historical_monitor"],
  );
  assert.equal(invalidated.revision, 2);
  assert.equal(invalidated.adequacy, "outcome_only");
  assert.equal(invalidated.replay_available_at, null);
  const state = await store.readState("historical-monitor-provider");
  assert.equal(
    state.coverage_contract_hash,
    historicalDailyLedgerContractHash({
      attestation: switchedAttestation,
      outcomeDefinition: switchedOutcomeDefinition,
      providerName: "historical_monitor",
      sourceUrl: "https://archive.example/",
      target: switchedTarget,
      confirmationIdentityIds: [switchedIdentity],
    }),
  );
});

test("a changed authoritative day ledger revokes eligibility until the new ledger stabilizes", async (t) => {
  const { clock, config, provider, store } = await authoritativeHarness(t);
  await provider.collect(store, { force: true });
  clock.now = new Date("2026-07-11T12:00:00.000Z");
  await provider.collect(store, { force: true });
  assert.equal((await coverageAssertions(store, ["historical_monitor"]))[0].revision, 1);

  clock.html = archiveHtml().replace(
    ITEMS[0].text,
    "Enjoy a full reset of your usage limits for ChatGPT Work and Codex. The rollout is now complete.",
  );
  clock.now = new Date("2026-07-11T13:00:00.000Z");
  const changed = await provider.collect(store, { force: true });
  assert.equal(changed.coverage_pending, true);
  assert.deepEqual(changed.coverage_assertions, []);
  assert.deepEqual(
    await adequateCoverageIntervals(
      store,
      ["historical_monitor"],
      { config },
    ),
    [],
  );
  const revoked = (await coverageAssertions(store, ["historical_monitor"]))[0];
  assert.equal(revoked.revision, 2);
  assert.equal(revoked.adequacy, "outcome_only");
  assert.equal(revoked.replay_available_at, null);

  const candidates = await store.readState("historical-monitor-coverage-candidates");
  assert.equal(candidates.days["2026-07-09"].first_observed_at, "2026-07-11T13:00:00.000Z");
  assert.equal(candidates.days["2026-07-09"].observation_count, 1);

  clock.now = new Date("2026-07-11T19:00:00.000Z");
  const restabilized = await provider.collect(store, { force: true });
  assert.equal(restabilized.coverage_pending, false);
  assert.equal(restabilized.coverage_assertions.length, 1);
  const restored = restabilized.coverage_assertions[0];
  assert.equal(restored.revision, 3);
  assert.equal(restored.adequacy, "negative_label_eligible");
  assert.equal(restored.asserted_at, "2026-07-11T19:00:00.000Z");
  assert.equal(restored.replay_available_at, "2026-07-11T19:00:00.000Z");
});

test("removing an attested day from the authority grid revokes its negative-label eligibility", async (t) => {
  const { clock, config, provider, store } = await authoritativeHarness(t);
  await provider.collect(store, { force: true });
  clock.now = new Date("2026-07-11T12:00:00.000Z");
  await provider.collect(store, { force: true });

  clock.html = archiveHtml().replace(
    '<button data-date="2026-07-09" data-count="1"></button>',
    "",
  );
  clock.now = new Date("2026-07-11T13:00:00.000Z");
  const changed = await provider.collect(store, { force: true });
  assert.equal(changed.coverage_pending, true);
  assert.deepEqual(changed.coverage_assertions, []);
  assert.deepEqual(
    await adequateCoverageIntervals(
      store,
      ["historical_monitor"],
      { config },
    ),
    [],
  );
  const revoked = (await coverageAssertions(
    store,
    ["historical_monitor"],
  ))[0];
  assert.equal(revoked.revision, 2);
  assert.equal(revoked.adequacy, "outcome_only");
  assert.match(revoked.rationale, /absent from the current authority ledger/);
});

test("tampered authoritative archive semantics fail closed on evidence re-verification", async (t) => {
  const { clock, config, provider, store } = await authoritativeHarness(t);
  await provider.collect(store, { force: true });
  clock.now = new Date("2026-07-11T12:00:00.000Z");
  const collected = await provider.collect(store, { force: true });
  const assertion = collected.coverage_assertions[0];
  const evidence = await store.readBlob(assertion.evidence_refs[0].ref);
  const snapshot = await store.readBlob(evidence.archive_snapshot_ref);
  snapshot.html = snapshot.html.replace(ITEMS[0].text, "Tampered reset statement");

  const [namespace, fileName] = evidence.archive_snapshot_ref
    .slice("blob://".length)
    .split("/");
  await fs.writeFile(
    path.join(store.blobsDir, namespace, fileName),
    `${JSON.stringify(snapshot)}\n`,
    "utf8",
  );

  const verification = await verifyCoverageAssertionEvidence(
    store,
    assertion,
    { config },
  );
  assert.equal(verification.valid, false);
  assert.ok(verification.reasons.includes("historical_daily_ledger_archive_snapshot_mismatch"));
  assert.deepEqual(
    await adequateCoverageIntervals(
      store,
      ["historical_monitor"],
      { config },
    ),
    [],
  );
});

const OBSERVED_FIXTURE = await fs.readFile(
  new URL("./fixtures/codex-resets-2026-10-31-excerpt.html", import.meta.url),
  "utf8",
);

test("observed archive cards keep the asserted time apart from the linked status time", () => {
  const parsed = parseHistoricalMonitorHtml(OBSERVED_FIXTURE);
  assert.deepEqual(parsed.timestampMismatches, []);
  assert.deepEqual(parsed.observedEntries, [
    ["observed-2114588174249071102", "2114588174249071102", "2026-10-26T07:00:00.000Z", "2026-10-26T05:21:22.546Z"],
    ["observed-2113492502355562875", "2113492502355562875", "2026-10-23T17:00:00.000Z", "2026-10-23T04:47:34.010Z"],
    ["observed-2113162413008884099", "2113162413008884099", "2026-10-22T17:00:00.000Z", "2026-10-22T06:55:54.577Z"],
    ["observed-20260929T190000Z", "2105120226027450685", "2026-09-29T19:00:00.000Z", "2026-09-30T02:19:07.784Z"],
  ].map(([archiveEntryId, providerItemId, assertedAt, publishedAt]) => ({
    archive_entry_id: archiveEntryId,
    provider_item_id: providerItemId,
    archive_asserted_at: assertedAt,
    snowflake_published_at: publishedAt,
    archive_date: assertedAt.slice(0, 10),
  })));

  const crossDay = parsed.items.find((item) => item.id === "2105120226027450685");
  assert.equal(crossDay.published_at, "2026-09-30T02:19:07.784Z");
  assert.equal(crossDay.archive_published_at, null);
  assert.equal(crossDay.archive_asserted_at, "2026-09-29T19:00:00.000Z");
  assert.equal(crossDay.timestamp_verification, "archive_asserted_observation_time");

  // The grid counts the observed card on its asserted day, not its status day.
  assert.equal(parsed.coverageByDate.get("2026-09-29"), 1);
  assert.equal(parsed.coverageByDate.get("2026-09-30"), 0);
  assert.deepEqual(parsed.coverageIneligibleDates, [
    "2026-09-29",
    "2026-10-22",
    "2026-10-23",
    "2026-10-26",
  ]);

  // A banked grid day listed by an ordinary card stays ordinary source evidence.
  const banked = parsed.items.find((item) => item.id === "2108040921044639779");
  assert.equal(banked.published_at, "2026-10-08T03:44:55.740Z");
  assert.equal(banked.timestamp_verification, "exact_snowflake_match");
  assert.equal(parsed.coverageByDate.get("2026-10-08"), 1);
  assert.ok(!parsed.coverageIneligibleDates.includes("2026-10-08"));
});

test("ordinary cards still reject cross-day clocks beside observed cards", () => {
  assert.throws(
    () => parseHistoricalMonitorHtml(OBSERVED_FIXTURE.replace(
      'data-tweet-id="observed-20260929T190000Z"',
      'data-tweet-id="2105120226027450685"',
    )),
    /UTC day does not match X snowflake 2105120226027450685/,
  );
  assert.throws(
    () => parseHistoricalMonitorHtml(OBSERVED_FIXTURE.replace(
      'data-date="2026-09-29" data-count="1"',
      'data-date="2026-09-29" data-count="0"',
    )),
    /item count mismatch for 2026-09-29: grid=0, parsed=1/,
  );
});

const OBSERVED_ITEM = {
  entry: "observed-20260710T190000Z",
  id: "2075766808912068731",
  at: "2026-07-10T19:00:00.000Z",
  archiveText: "Codex usage limits have been reset. Check your limits.",
  text: "Shhhhhh",
};

function observedArchiveHtml() {
  return archiveHtml()
    .replace('data-date="2026-07-10" data-count="1"', 'data-date="2026-07-10" data-count="2"')
    .replace("</ol>", `
    <li class="log-item" data-tweet-id="${OBSERVED_ITEM.entry}">
      <span data-datetime="${OBSERVED_ITEM.at}"></span>
      <p class="log-item-text">${OBSERVED_ITEM.archiveText}</p>
      <a href="https://x.com/thsottiaux/status/${OBSERVED_ITEM.id}">View</a>
    </li></ol>`);
}

function oembedFetch(html) {
  return async (input) => {
    const url = new URL(input);
    if (url.origin === "https://archive.example") return new Response(html);
    const id = url.searchParams.get("url").match(/status\/(\d+)/)[1];
    const item = [...ITEMS, OBSERVED_ITEM].find((entry) => entry.id === id);
    return Response.json(oembed(item));
  };
}

test("observed card verification uses the X post text and requires oEmbed", async () => {
  const runConfig = await loadConfig();
  const item = parseHistoricalMonitorHtml(observedArchiveHtml()).items
    .find((entry) => entry.id === OBSERVED_ITEM.id);
  const provider = new HistoricalMonitorProvider({
    config: { ...runConfig.providers.historical_monitor, x_oembed_url: "https://oembed.example/" },
    fetchFn: oembedFetch(observedArchiveHtml()),
  });
  const verified = await provider.verifyWithOEmbed(item);
  assert.equal(verified.text, OBSERVED_ITEM.text);
  assert.equal(verified.published_at, "2026-07-11T02:19:07.784Z");

  const archiveOnly = new HistoricalMonitorProvider({
    config: { ...runConfig.providers.historical_monitor, verify_x_oembed: false },
  });
  await assert.rejects(
    archiveOnly.verifyWithOEmbed(item),
    /Observed archive entry observed-20260710T190000Z requires X oEmbed text/,
  );
});

test("an observed card keeps its asserted day outcome-only and leaves the status day reconcilable", async (t) => {
  const { clock, config, store } = await authoritativeHarness(t);
  const html = observedArchiveHtml();
  const provider = new HistoricalMonitorProvider({
    config: {
      ...config.providers.historical_monitor,
      verify_x_oembed: true,
      x_oembed_url: "https://oembed.example/",
    },
    target: config.target,
    outcomeDefinition: config.outcome_definition,
    fetchFn: oembedFetch(html),
    now: () => new Date(clock.now),
  });
  clock.now = new Date("2026-07-13T06:00:00.000Z");
  const first = await provider.collect(store, { force: true });
  assert.deepEqual(first.coverage_ineligible_dates, ["2026-07-10"]);
  assert.equal(first.observed_entries.length, 1);
  clock.now = new Date("2026-07-13T12:00:00.000Z");
  await provider.collect(store, { force: true });

  const eligibleDays = (await coverageAssertions(store, ["historical_monitor"]))
    .filter((assertion) => assertion.adequacy === "negative_label_eligible")
    .map((assertion) => assertion.start.slice(0, 10))
    .sort();
  assert.deepEqual(eligibleDays, ["2026-07-09", "2026-07-11"]);

  const observation = (await store.all("raw_observation"))
    .find((record) => record.data.provider_item_id === OBSERVED_ITEM.id);
  assert.equal(observation.data.published_at, "2026-07-11T02:19:07.784Z");
  assert.equal(
    observation.data.availability_attestation.available_at,
    "2026-07-11T02:19:07.784Z",
  );
  assert.equal(observation.data.content.text, OBSERVED_ITEM.text);
  const payload = await store.readBlob(observation.data.content.raw_payload_ref);
  assert.equal(payload.archive_entry_id, OBSERVED_ITEM.entry);
  assert.equal(payload.archive_asserted_at, OBSERVED_ITEM.at);
  assert.equal(payload.archive_published_at, null);
  assert.equal(payload.archive_text, OBSERVED_ITEM.archiveText);
});

test("a newly observed card revokes an already eligible asserted day", async (t) => {
  const { clock, config, store } = await authoritativeHarness(t);
  clock.now = new Date("2026-07-12T12:00:00.000Z");
  const provider = new HistoricalMonitorProvider({
    config: {
      ...config.providers.historical_monitor,
      verify_x_oembed: true,
      x_oembed_url: "https://oembed.example/",
    },
    target: config.target,
    outcomeDefinition: config.outcome_definition,
    fetchFn: (input) => oembedFetch(clock.html)(input),
    now: () => new Date(clock.now),
  });
  await provider.collect(store, { force: true });
  clock.now = new Date("2026-07-12T18:00:00.000Z");
  await provider.collect(store, { force: true });
  const before = (await coverageAssertions(store, ["historical_monitor"]))
    .find((assertion) => assertion.start === "2026-07-10T00:00:00.000Z");
  assert.equal(before.adequacy, "negative_label_eligible");

  clock.html = observedArchiveHtml();
  clock.now = new Date("2026-07-12T19:00:00.000Z");
  await provider.collect(store, { force: true });
  const revised = (await coverageAssertions(store, ["historical_monitor"]))
    .find((assertion) => assertion.start === "2026-07-10T00:00:00.000Z");
  assert.equal(revised.adequacy, "outcome_only");
  assert.equal(revised.revision, before.revision + 1);
  assert.match(revised.rationale, /observed reset time/);
});

test("live_evidence_policy.coverage_providers unlocks post-cutover daily coverage while keeping zero raw writes, pre-cutover immutability, and observed-* exclusion", async (t) => {
  const directory = await fs.mkdtemp(path.join(os.tmpdir(), "reset-historical-post-cutover-"));
  t.after(() => fs.rm(directory, { recursive: true, force: true }));

  const POST_CUTOVER_OBSERVED = {
    entry: "observed-20260714T170000Z",
    id: "2077185000000000001",
    at: "2026-07-14T17:00:00.000Z",
    archiveText: "Observed reset on July 14.",
    text: "Day 14 update",
  };
  const postCutoverHtml = (preText = ITEMS[1].text) => {
    const coverage = [
      ["2026-07-09", 1],
      ["2026-07-10", 1],
      ["2026-07-11", 0],
      ["2026-07-12", 0],
      ["2026-07-13", 0],
      ["2026-07-14", 1],
      ["2026-07-15", 0],
    ].map(([date, count]) => `<button data-date="${date}" data-count="${count}"></button>`).join("");
    const items = [
      `
      <li class="log-item">
        <span data-datetime="${ITEMS[0].at}"></span>
        <p class="log-item-text">${ITEMS[0].text.replaceAll("&", "&amp;")}</p>
        <a href="https://x.com/thsottiaux/status/${ITEMS[0].id}">View</a>
      </li>`,
      `
      <li class="log-item">
        <span data-datetime="${ITEMS[1].at}"></span>
        <p class="log-item-text">${preText.replaceAll("&", "&amp;")}</p>
        <a href="https://x.com/thsottiaux/status/${ITEMS[1].id}">View</a>
      </li>`,
      `
      <li class="log-item" data-tweet-id="${POST_CUTOVER_OBSERVED.entry}">
        <span data-datetime="${POST_CUTOVER_OBSERVED.at}"></span>
        <p class="log-item-text">${POST_CUTOVER_OBSERVED.archiveText}</p>
        <a href="https://x.com/thsottiaux/status/${POST_CUTOVER_OBSERVED.id}">View</a>
      </li>`,
    ].join("");
    return `${coverage}<ol>${items}</ol>`;
  };

  const clock = {
    now: new Date("2026-07-12T12:00:00.000Z"),
    html: archiveHtml(),
  };
  const fetchFn = async (input) => {
    const url = new URL(input);
    if (url.origin === "https://archive.example") return new Response(clock.html);
    const id = url.searchParams.get("url").match(/status\/(\d+)/)[1];
    const item = [...ITEMS, POST_CUTOVER_OBSERVED].find((entry) => entry.id === id);
    return Response.json(oembed(item));
  };

  // Phase 1: Pre-cutover collection establishes eligible coverage for 2026-07-09 and 2026-07-10
  const preConfig = await loadConfig({ overrides: {
    runtime: { data_dir: directory },
    outcome_definition: AUTHORITY_OUTCOME_DEFINITION,
    target: AUTHORITY_TARGET,
    providers: { historical_monitor: {
      enabled: true,
      base_url: "https://archive.example/",
      x_oembed_url: "https://oembed.example/",
      verify_x_oembed: true,
      discover_linked_posts: false,
      coverage_adequacy: "negative_label_eligible",
      coverage_completeness_attestation: AUTHORITY_ATTESTATION,
    } },
    model: { outcome_coverage_providers: ["historical_monitor"] },
  } });
  const store = await new SqliteStore(directory).init();
  t.after(() => store.close());
  const preProvider = new HistoricalMonitorProvider({
    config: preConfig.providers.historical_monitor,
    target: preConfig.target,
    outcomeDefinition: preConfig.outcome_definition,
    fetchFn,
    now: () => new Date(clock.now),
  });
  await preProvider.collect(store, { force: true });
  clock.now = new Date("2026-07-12T18:00:00.000Z");
  await preProvider.collect(store, { force: true });
  const preCutoverAssertions = await coverageAssertions(store, ["historical_monitor"]);
  assert.deepEqual(
    preCutoverAssertions.map((a) => `${a.start.slice(0, 10)}@r${a.revision}`),
    ["2026-07-09@r1", "2026-07-10@r1"],
  );
  const preRawCount = (await store.all("raw_observation", { latestOnly: false })).length;
  assert.equal(preRawCount, 2);

  // Phase 2: Post-cutover with live_evidence_policy.coverage_providers: ["historical_monitor"]
  const cutoverPolicy = {
    version: "primary-full-text/1",
    effective_at: "2026-07-12T03:35:00.000Z",
    primary_providers: ["rsshub_x_timeline"],
    coverage_providers: ["historical_monitor"],
  };
  const postConfig = await loadConfig({ overrides: {
    runtime: { data_dir: directory },
    live_evidence_policy: cutoverPolicy,
    outcome_definition: AUTHORITY_OUTCOME_DEFINITION,
    target: AUTHORITY_TARGET,
    providers: { historical_monitor: {
      enabled: true,
      base_url: "https://archive.example/",
      x_oembed_url: "https://oembed.example/",
      verify_x_oembed: true,
      discover_linked_posts: false,
      refresh_interval_hours: 6,
      coverage_adequacy: "negative_label_eligible",
      coverage_completeness_attestation: AUTHORITY_ATTESTATION,
    } },
    model: { outcome_coverage_providers: ["historical_monitor"] },
  } });
  const postProvider = new HistoricalMonitorProvider({
    config: postConfig.providers.historical_monitor,
    target: postConfig.target,
    outcomeDefinition: postConfig.outcome_definition,
    evidencePolicy: postConfig.live_evidence_policy,
    fetchFn,
    now: () => new Date(clock.now),
  });

  // Mutate pre-cutover day text in HTML to prove pre-cutover assertions remain immutable
  clock.html = postCutoverHtml("We have not reset usage limits across Codex.");
  clock.now = new Date("2026-07-17T06:00:00.000Z");
  const firstPost = await postProvider.collect(store, { force: true });
  assert.equal(firstPost.collected, 0, "must write zero post-cutover raw observations");
  assert.equal(firstPost.reference_only, true);
  assert.equal(firstPost.coverage_authorized, true);
  assert.ok(firstPost.coverage_waiting, "must seed post-cutover coverage_waiting for scheduler wakeup");
  assert.equal(firstPost.coverage_waiting.earliest_recheck_at, "2026-07-17T12:00:00.000Z");
  assert.equal((await store.all("raw_observation", { latestOnly: false })).length, preRawCount);

  // Second fetch after 6h stability window (without force: coverageRecheckDue triggers fetch!)
  clock.now = new Date("2026-07-17T12:00:00.000Z");
  const secondPost = await postProvider.collect(store);
  assert.equal(secondPost.skipped, undefined);
  assert.equal(secondPost.collected, 0, "still writes zero raw observations");
  assert.equal(secondPost.reference_only, true);
  assert.equal(secondPost.coverage_authorized, true);
  assert.equal(secondPost.coverage_waiting, null);
  assert.equal((await store.all("raw_observation", { latestOnly: false })).length, preRawCount);

  const allAssertions = await coverageAssertions(store, ["historical_monitor"]);
  // Pre-cutover assertions (end <= 2026-07-12T03:35:00Z, i.e. 07-09 and 07-10) must be untouched at revision 1!
  for (const pre of preCutoverAssertions) {
    const current = allAssertions.find((a) => a.assertion_id === pre.assertion_id);
    assert.deepEqual(current, pre, `Pre-cutover assertion ${pre.start} must remain immutable`);
  }
  // Unpromoted pre-cutover day 07-11 (no active assertion yet) AND post-cutover eligible days (07-12, 07-13, 07-15) promote cleanly; 07-14 (observed-*) stays excluded!
  const eligibleDays = allAssertions
    .filter((a) => a.adequacy === "negative_label_eligible")
    .map((a) => a.start.slice(0, 10))
    .sort();
  assert.deepEqual(eligibleDays, ["2026-07-09", "2026-07-10", "2026-07-11", "2026-07-12", "2026-07-13", "2026-07-15"]);

  // Every assertion must pass full cryptographic evidence re-verification
  const intervals = await adequateCoverageIntervals(store, ["historical_monitor"], { config: postConfig });
  assert.deepEqual(intervals, [
    { start: "2026-07-09T00:00:00.000Z", end: "2026-07-14T00:00:00.000Z" },
    { start: "2026-07-15T00:00:00.000Z", end: "2026-07-16T00:00:00.000Z" },
  ]);
  const state = await store.readState("historical-monitor-provider");
  assert.equal(state.coverage_start, "2026-07-09T00:00:00.000Z");
  assert.equal(state.coverage_end, "2026-07-16T00:00:00.000Z");
  assert.equal(state.coverage_waiting, null);

  // Phase 3: verify_x_oembed: false must NOT unlock post-cutover coverage even if coverage_providers lists historical_monitor
  const noOembedProvider = new HistoricalMonitorProvider({
    config: { ...postConfig.providers.historical_monitor, verify_x_oembed: false },
    target: postConfig.target,
    outcomeDefinition: postConfig.outcome_definition,
    evidencePolicy: postConfig.live_evidence_policy,
    fetchFn: async () => new Response(archiveHtml()),
    now: () => new Date("2026-07-18T12:00:00.000Z"),
  });
  const blocked = await noOembedProvider.collect(store, { force: true });
  assert.equal(blocked.reference_only, true);
  assert.equal(blocked.coverage_authorized, undefined);
  assert.equal(blocked.collected, 0);
});

test("missing pre-cutover UTC days (2026-09-14 & 2026-09-15) promote after cutover while existing 2026-09-13 stays immutable", async (t) => {
  const directory = await fs.mkdtemp(path.join(os.tmpdir(), "reset-historical-gap-bridge-"));
  t.after(() => fs.rm(directory, { recursive: true, force: true }));

  const SEP13_ITEM = {
    id: "2099050000000000000",
    at: timestampFromXSnowflake("2099050000000000000"),
    text: "We have reset Codex usage limits for all paid users.",
  };
  assert.equal(SEP13_ITEM.at.slice(0, 10), "2026-09-13");

  const makeHtml = (dates, sep13Text = SEP13_ITEM.text) => {
    const coverage = dates
      .map(([date, count]) => `<button data-date="${date}" data-count="${count}"></button>`)
      .join("");
    const items = `
      <li class="log-item">
        <span data-datetime="${SEP13_ITEM.at}"></span>
        <p class="log-item-text">${sep13Text}</p>
        <a href="https://x.com/thsottiaux/status/${SEP13_ITEM.id}">View</a>
      </li>`;
    return `${coverage}<ol>${items}</ol>`;
  };

  const clock = {
    now: new Date("2026-09-15T12:00:00.000Z"),
    html: makeHtml([
      ["2026-09-13", 1],
      ["2026-09-14", 0],
    ]),
  };
  const fetchFn = async (input) => {
    const url = new URL(input);
    if (url.origin === "https://archive.example") return new Response(clock.html);
    const id = url.searchParams.get("url").match(/status\/(\d+)/)[1];
    assert.equal(id, SEP13_ITEM.id);
    return Response.json({
      url: `https://x.com/thsottiaux/status/${SEP13_ITEM.id}`,
      author_name: "Tibo",
      author_url: "https://x.com/thsottiaux",
      html: `<blockquote><p lang="en">${SEP13_ITEM.text}</p></blockquote>`,
    });
  };

  const store = await new SqliteStore(directory).init();
  t.after(() => store.close());

  // Pre-cutover: promote [2026-09-13, 2026-09-14) only (coverage_end = 2026-09-14T00:00:00Z)
  const preConfig = await loadConfig({ overrides: {
    runtime: { data_dir: directory },
    outcome_definition: AUTHORITY_OUTCOME_DEFINITION,
    target: AUTHORITY_TARGET,
    providers: { historical_monitor: {
      enabled: true,
      base_url: "https://archive.example/",
      x_oembed_url: "https://oembed.example/",
      verify_x_oembed: true,
      discover_linked_posts: false,
      coverage_adequacy: "negative_label_eligible",
      coverage_completeness_attestation: AUTHORITY_ATTESTATION,
    } },
    model: { outcome_coverage_providers: ["historical_monitor"] },
  } });
  const preProvider = new HistoricalMonitorProvider({
    config: preConfig.providers.historical_monitor,
    target: preConfig.target,
    outcomeDefinition: preConfig.outcome_definition,
    fetchFn,
    now: () => new Date(clock.now),
  });
  await preProvider.collect(store, { force: true });
  clock.now = new Date("2026-09-15T18:00:00.000Z");
  await preProvider.collect(store, { force: true });
  const preAssertions = await coverageAssertions(store, ["historical_monitor"]);
  assert.deepEqual(
    preAssertions.map((a) => `${a.start.slice(0, 10)}@r${a.revision}:${a.adequacy}`),
    ["2026-09-13@r1:negative_label_eligible"],
  );
  const preRawCount = (await store.all("raw_observation", { latestOnly: false })).length;

  // Post-cutover with effective_at = 2026-09-16T03:35:00Z and tampered 2026-09-13 HTML text
  const postConfig = await loadConfig({ overrides: {
    runtime: { data_dir: directory },
    live_evidence_policy: {
      version: "primary-full-text/1",
      effective_at: "2026-09-16T03:35:00.000Z",
      primary_providers: ["rsshub_x_timeline"],
      coverage_providers: ["historical_monitor"],
    },
    outcome_definition: AUTHORITY_OUTCOME_DEFINITION,
    target: AUTHORITY_TARGET,
    providers: { historical_monitor: {
      enabled: true,
      base_url: "https://archive.example/",
      x_oembed_url: "https://oembed.example/",
      verify_x_oembed: true,
      discover_linked_posts: false,
      refresh_interval_hours: 6,
      coverage_adequacy: "negative_label_eligible",
      coverage_completeness_attestation: AUTHORITY_ATTESTATION,
    } },
    model: { outcome_coverage_providers: ["historical_monitor"] },
  } });
  const postProvider = new HistoricalMonitorProvider({
    config: postConfig.providers.historical_monitor,
    target: postConfig.target,
    outcomeDefinition: postConfig.outcome_definition,
    evidencePolicy: postConfig.live_evidence_policy,
    fetchFn,
    now: () => new Date(clock.now),
  });

  clock.html = makeHtml([
    ["2026-09-13", 1],
    ["2026-09-14", 0],
    ["2026-09-15", 0],
    ["2026-09-16", 0],
  ], "Tampered HTML text that would otherwise trigger revocation.");
  clock.now = new Date("2026-09-18T12:00:00.000Z");
  const firstPost = await postProvider.collect(store, { force: true });
  assert.equal(firstPost.collected, 0);
  assert.equal(firstPost.coverage_waiting?.earliest_recheck_at, "2026-09-18T18:00:00.000Z");

  clock.now = new Date("2026-09-18T18:00:00.000Z");
  const secondPost = await postProvider.collect(store);
  assert.equal(secondPost.collected, 0);
  assert.equal((await store.all("raw_observation", { latestOnly: false })).length, preRawCount);

  const afterAssertions = await coverageAssertions(store, ["historical_monitor"]);
  const sep13 = afterAssertions.find((a) => a.start === "2026-09-13T00:00:00.000Z");
  assert.deepEqual(sep13, preAssertions[0], "pre-existing 2026-09-13 assertion must stay immutable");
  for (const day of ["2026-09-14", "2026-09-15", "2026-09-16"]) {
    const promoted = afterAssertions.find((a) => a.start === `${day}T00:00:00.000Z`);
    assert.ok(promoted, `expected ${day} to promote`);
    assert.equal(promoted.adequacy, "negative_label_eligible");
    assert.equal(promoted.asserted_at, "2026-09-18T18:00:00.000Z");
    assert.equal(promoted.replay_available_at, "2026-09-18T18:00:00.000Z");
  }
  const intervals = await adequateCoverageIntervals(store, ["historical_monitor"], { config: postConfig });
  assert.deepEqual(intervals, [
    { start: "2026-09-13T00:00:00.000Z", end: "2026-09-17T00:00:00.000Z" },
  ]);
});

test("asserted_at < effective_at keeps pre-cutover outcome_only/eligible immutable while post-cutover promoted gap days remain revocable", async (t) => {
  const { addCoverageAssertion } = await import("../src/pipeline/coverage.mjs");
  const directory = await fs.mkdtemp(path.join(os.tmpdir(), "reset-historical-asserted-at-gate-"));
  t.after(() => fs.rm(directory, { recursive: true, force: true }));

  const SEP13_ITEM = {
    id: "2099050000000000000",
    at: timestampFromXSnowflake("2099050000000000000"),
    text: "We have reset Codex usage limits for all paid users.",
  };
  const SEP14_OBSERVED = {
    entry: "observed-20260914T160000Z",
    id: "2099450000000000000",
    at: "2026-09-14T16:00:00.000Z",
    archiveText: "Observed reset on Sep 14.",
    text: "Day update",
  };
  const SEP13_OBSERVED = {
    entry: "observed-20260913T160000Z",
    id: "2099050000000000000",
    at: "2026-09-13T16:00:00.000Z",
    archiveText: "Observed reset on Sep 13.",
    text: SEP13_ITEM.text,
  };

  const makeHtml = ({ sep13Observed = false, sep14Observed = false, dates }) => {
    const coverage = dates
      .map(([date, count]) => `<button data-date="${date}" data-count="${count}"></button>`)
      .join("");
    const items = [
      sep13Observed
        ? `<li class="log-item" data-tweet-id="${SEP13_OBSERVED.entry}">
            <span data-datetime="${SEP13_OBSERVED.at}"></span>
            <p class="log-item-text">${SEP13_OBSERVED.archiveText}</p>
            <a href="https://x.com/thsottiaux/status/${SEP13_OBSERVED.id}">View</a>
          </li>`
        : `<li class="log-item">
            <span data-datetime="${SEP13_ITEM.at}"></span>
            <p class="log-item-text">${SEP13_ITEM.text}</p>
            <a href="https://x.com/thsottiaux/status/${SEP13_ITEM.id}">View</a>
          </li>`,
      ...(sep14Observed
        ? [`<li class="log-item" data-tweet-id="${SEP14_OBSERVED.entry}">
            <span data-datetime="${SEP14_OBSERVED.at}"></span>
            <p class="log-item-text">${SEP14_OBSERVED.archiveText}</p>
            <a href="https://x.com/thsottiaux/status/${SEP14_OBSERVED.id}">View</a>
          </li>`]
        : []),
    ].join("");
    return `${coverage}<ol>${items}</ol>`;
  };

  const clock = {
    now: new Date("2026-09-15T12:00:00.000Z"),
    html: makeHtml({ dates: [["2026-09-13", 1], ["2026-09-14", 0]] }),
  };
  const fetchFn = async (input) => {
    const url = new URL(input);
    if (url.origin === "https://archive.example") return new Response(clock.html);
    const id = url.searchParams.get("url").match(/status\/(\d+)/)[1];
    const item = [SEP13_ITEM, SEP14_OBSERVED].find((entry) => entry.id === id);
    return Response.json({
      url: `https://x.com/thsottiaux/status/${item.id}`,
      author_name: "Tibo",
      author_url: "https://x.com/thsottiaux",
      html: `<blockquote><p lang="en">${item.text}</p></blockquote>`,
    });
  };

  const store = await new SqliteStore(directory).init();
  t.after(() => store.close());

  // Pre-cutover: seed an outcome_only assertion on 2026-09-12 AND promote 2026-09-13 before cutover (2026-09-16T03:35Z)
  await addCoverageAssertion(store, {
    provider: "historical_monitor",
    start: "2026-09-12T00:00:00.000Z",
    end: "2026-09-13T00:00:00.000Z",
    mode: "authoritative_daily_tibo_ledger",
    adequacy: "outcome_only",
    evidenceRefs: [{ kind: "archive_snapshot", ref: "blob:pre", html_sha256: "sha256:" + "a".repeat(64) }],
    rationale: "Pre-cutover observed day remained outcome-only.",
    assertedAt: new Date("2026-09-15T18:00:00.000Z"),
    replayAvailableAt: null,
  });

  const preConfig = await loadConfig({ overrides: {
    runtime: { data_dir: directory },
    outcome_definition: AUTHORITY_OUTCOME_DEFINITION,
    target: AUTHORITY_TARGET,
    providers: { historical_monitor: {
      enabled: true,
      base_url: "https://archive.example/",
      x_oembed_url: "https://oembed.example/",
      verify_x_oembed: true,
      discover_linked_posts: false,
      coverage_adequacy: "negative_label_eligible",
      coverage_completeness_attestation: AUTHORITY_ATTESTATION,
    } },
    model: { outcome_coverage_providers: ["historical_monitor"] },
  } });
  const preProvider = new HistoricalMonitorProvider({
    config: preConfig.providers.historical_monitor,
    target: preConfig.target,
    outcomeDefinition: preConfig.outcome_definition,
    fetchFn,
    now: () => new Date(clock.now),
  });
  await preProvider.collect(store, { force: true });
  clock.now = new Date("2026-09-15T18:00:00.000Z");
  await preProvider.collect(store, { force: true });

  const preAssertions = await coverageAssertions(store, ["historical_monitor"]);
  const sep12Pre = preAssertions.find((a) => a.start === "2026-09-12T00:00:00.000Z");
  const sep13Pre = preAssertions.find((a) => a.start === "2026-09-13T00:00:00.000Z");
  assert.equal(sep12Pre.adequacy, "outcome_only");
  assert.equal(sep13Pre.adequacy, "negative_label_eligible");

  const postConfig = await loadConfig({ overrides: {
    runtime: { data_dir: directory },
    live_evidence_policy: {
      version: "primary-full-text/1",
      effective_at: "2026-09-16T03:35:00.000Z",
      primary_providers: ["rsshub_x_timeline"],
      coverage_providers: ["historical_monitor"],
    },
    outcome_definition: AUTHORITY_OUTCOME_DEFINITION,
    target: AUTHORITY_TARGET,
    providers: { historical_monitor: {
      enabled: true,
      base_url: "https://archive.example/",
      x_oembed_url: "https://oembed.example/",
      verify_x_oembed: true,
      discover_linked_posts: false,
      refresh_interval_hours: 6,
      coverage_adequacy: "negative_label_eligible",
      coverage_completeness_attestation: AUTHORITY_ATTESTATION,
    } },
    model: { outcome_coverage_providers: ["historical_monitor"] },
  } });
  const postProvider = new HistoricalMonitorProvider({
    config: postConfig.providers.historical_monitor,
    target: postConfig.target,
    outcomeDefinition: postConfig.outcome_definition,
    evidencePolicy: postConfig.live_evidence_policy,
    fetchFn,
    now: () => new Date(clock.now),
  });

  // Post-cutover: 09-12 is clean count=0 (must NOT re-promote!), 09-13 has observed-* (must NOT revoke!), 09-14 is clean (promotes!)
  clock.html = makeHtml({
    sep13Observed: true,
    dates: [["2026-09-12", 0], ["2026-09-13", 1], ["2026-09-14", 0]],
  });
  clock.now = new Date("2026-09-18T12:00:00.000Z");
  await postProvider.collect(store, { force: true });
  clock.now = new Date("2026-09-18T18:00:00.000Z");
  await postProvider.collect(store);

  const midAssertions = await coverageAssertions(store, ["historical_monitor"]);
  assert.deepEqual(
    midAssertions.find((a) => a.start === "2026-09-12T00:00:00.000Z"),
    sep12Pre,
    "pre-cutover outcome_only assertion must stay immutable and never re-promote",
  );
  assert.deepEqual(
    midAssertions.find((a) => a.start === "2026-09-13T00:00:00.000Z"),
    sep13Pre,
    "pre-cutover negative_label_eligible assertion must stay immutable even if observed-* appears",
  );
  const sep14Promoted = midAssertions.find((a) => a.start === "2026-09-14T00:00:00.000Z");
  assert.equal(sep14Promoted.adequacy, "negative_label_eligible");
  assert.equal(sep14Promoted.asserted_at, "2026-09-18T18:00:00.000Z");

  // Later poll: observed-* appears on post-cutover-promoted 2026-09-14 -> MUST revoke to outcome_only!
  clock.html = makeHtml({
    sep13Observed: true,
    sep14Observed: true,
    dates: [["2026-09-12", 0], ["2026-09-13", 1], ["2026-09-14", 1]],
  });
  clock.now = new Date("2026-09-19T00:00:00.000Z");
  await postProvider.collect(store, { force: true });

  const finalAssertions = await coverageAssertions(store, ["historical_monitor"]);
  assert.deepEqual(
    finalAssertions.find((a) => a.start === "2026-09-13T00:00:00.000Z"),
    sep13Pre,
    "pre-cutover 2026-09-13 remains immutable",
  );
  const sep14Revoked = finalAssertions.find((a) => a.start === "2026-09-14T00:00:00.000Z");
  assert.equal(sep14Revoked.adequacy, "outcome_only");
  assert.equal(sep14Revoked.revision, sep14Promoted.revision + 1);
  assert.match(sep14Revoked.rationale, /observed reset time/);
});
