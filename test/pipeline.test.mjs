import assert from "node:assert/strict";
import fs from "node:fs/promises";
import http from "node:http";
import os from "node:os";
import path from "node:path";
import test from "node:test";
import { loadConfig } from "../src/core/config.mjs";
import { addHours } from "../src/core/time.mjs";
import { generateDemoHistory } from "../src/demo/history.mjs";
import { exportTrainingBundle } from "../src/model/dataset-export.mjs";
import { trainModelBundleFromDataset } from "../src/model/batch-train.mjs";
import { publishModelBundle } from "../src/model/batch-publish.mjs";
import { FixtureProvider } from "../src/providers/fixture-provider.mjs";
import { processRecords } from "../src/pipeline/run.mjs";
import {
  collectAndProject,
  evidenceTierForSignal,
} from "../src/pipeline/collect-and-project.mjs";
import { SqliteStore } from "../src/store/sqlite-store.mjs";
import { createPublishedReader } from "../src/store/published-reader.mjs";
import {
  createRequestHandler,
  SERVING_SNAPSHOT_SCHEMA_VERSION,
  servingSnapshotConfig,
} from "../src/web/app.mjs";
import { getReadiness } from "../src/runtime/readiness.mjs";

test("repository license metadata and bundled GitHub mark stay attributable", async () => {
  const [licenseText, packageText, lockText, notices, githubMark] = await Promise.all([
    fs.readFile(new URL("../LICENSE", import.meta.url), "utf8"),
    fs.readFile(new URL("../package.json", import.meta.url), "utf8"),
    fs.readFile(new URL("../package-lock.json", import.meta.url), "utf8"),
    fs.readFile(new URL("../THIRD_PARTY_NOTICES.md", import.meta.url), "utf8"),
    fs.readFile(new URL("../public/github-mark.svg", import.meta.url), "utf8"),
  ]);
  assert.match(licenseText, /Apache License\s+Version 2\.0, January 2004/);
  assert.equal(JSON.parse(packageText).license, "Apache-2.0");
  assert.equal(JSON.parse(lockText).packages[""].license, "Apache-2.0");
  assert.match(notices, /Primer Octicons/);
  assert.match(githubMark, /viewBox="0 0 24 24"/);
});

test("evidence view keeps only Tibo and authoritative Codex or ChatGPT product events in core", () => {
  const config = {
    providers: {
      test: {
        confirmation_identities: [{ identity_id: "person_tibo_sottiaux" }],
      },
    },
  };
  const signal = ({
    identity = null,
    role = "official",
    eventType = "release",
    vendor = "openai",
    product = "codex",
    impact = null,
    competitiveContext = null,
  } = {}) => ({
    data: {
      claim: {
        event_type: eventType,
        scope: { vendor, product },
        impact,
        competitive_context: competitiveContext,
      },
      provenance: {
        source_identity_id: identity,
        source_role: role,
      },
    },
  });
  const observation = (text) => ({ data: { content: { text } } });

  assert.equal(
    evidenceTierForSignal(
      signal({ identity: "person_tibo_sottiaux", role: "product_lead", eventType: "quota_reset" }),
      observation("Reset usage limits."),
      config,
    ),
    "core",
  );
  assert.equal(
    evidenceTierForSignal(signal(), observation("Codex released a new coding model."), config),
    "core",
  );
  assert.equal(
    evidenceTierForSignal(
      signal({ eventType: "incident" }),
      observation("A ChatGPT incident is fixed."),
      config,
    ),
    "core",
  );
  assert.equal(
    evidenceTierForSignal(signal(), observation("OpenAI released a new Sora model."), config),
    "other_context",
  );
  assert.equal(
    evidenceTierForSignal(
      signal({ role: "aggregator" }),
      observation("Codex released a new coding model."),
      config,
    ),
    "other_context",
  );
  assert.equal(
    evidenceTierForSignal(
      signal({ vendor: "other", product: "competing_model" }),
      observation("Claude released a new model."),
      config,
    ),
    "other_context",
  );
  assert.equal(
    evidenceTierForSignal(
      signal({
        role: "community",
        eventType: "experience_issue",
        impact: { severity: "medium" },
      }),
      observation("Codex CLI hangs during tool use."),
      config,
    ),
    "experience",
  );
  assert.equal(
    evidenceTierForSignal(
      signal({
        role: "official",
        eventType: "competitor_model_release",
        vendor: "other",
        product: "competing_model",
        competitiveContext: {
          kind: "model_release",
          relevance: "adjacent",
          stage: "rolled_out",
        },
      }),
      observation("Claude 5 was released."),
      config,
    ),
    "competition",
  );
});

test("confirmed history stays available when evaluation summary is absent", async (t) => {
  const config = await loadConfig();
  const snapConfig = servingSnapshotConfig(config);
  let snapshotReads = 0;
  const servingSnapshotProvider = {
    async get() {
      snapshotReads += 1;
      return {
        schema_version: SERVING_SNAPSHOT_SCHEMA_VERSION,
        config_hash: snapConfig.config_hash,
        serving_config_hash: snapConfig.serving_config_hash,
        materialized_at: new Date().toISOString(),
        prediction_ref: null,
        prediction: null,
        prediction_hash: null,
        readiness: {
          serving_ready: false,
          serving_stage: "blocked",
          publication_ready: false,
          synthetic_only: false,
          serving_blockers: ["model_missing"],
          publication_blockers: ["model_missing"],
        },
        history_results: [],
        evidence_projection: { items: [], core: [], experience: [], competition: [], other_context: [], timeline: [] },
        evaluation_result: { evaluation: null, compatibility: null, invalidated: [] },
        evaluation_event_views: { all_history: [], reporting: [] },
        provider_states: {},
        collector_runtime: {},
      };
    },
  };
  const server = http.createServer(createRequestHandler({
    servingSnapshotProvider,
    config,
  }));
  await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
  t.after(() => new Promise((resolve) => server.close(resolve)));
  const address = server.address();
  const response = await fetch(
    `http://127.0.0.1:${address.port}/api/history/results`,
  );
  assert.equal(response.status, 200);
  assert.deepEqual(await response.json(), { results: [] });
  const repeated = await fetch(
    `http://127.0.0.1:${address.port}/api/history/results`,
  );
  assert.equal(repeated.status, 200);
  assert.deepEqual(await repeated.json(), { results: [] });
  assert.equal(snapshotReads, 2);
});

test("covered end-to-end pipeline passes the meaningful 80% gate and serves the website", async (t) => {
  const directory = await fs.mkdtemp(path.join(os.tmpdir(), "reset-forecaster-integration-"));
  t.after(() => fs.rm(directory, { recursive: true, force: true }));
  const config = await loadConfig({ overrides: {
    runtime: { data_dir: directory },
    model: {
      max_iterations: 450,
      minimum_outcomes: 3,
      minimum_live_evaluation_windows: 1008,
      minimum_live_evaluation_events: 6,
      outcome_coverage_providers: ["demo"],
      promotion: {
        minimum_event_window_recall: 0.8,
        top_window_hours_per_week: 36,
        require_brier_skill_above: 0,
        maximum_expected_calibration_error: 0.1,
      },
    },
  } });
  const store = await new SqliteStore(directory).init();
  const now = new Date("2026-07-22T18:00:00Z");
  const fixture = generateDemoHistory({ now, days: 84 });
  const collection = await new FixtureProvider({ items: fixture, name: "demo", now: () => now }).collect(store);
  assert.ok(collection.collected > 0);

  const processing = await processRecords(store, config, { now });
  assert.equal(processing.outcomes.adjudicated, fixture.items.filter((item) => item.content.text.startsWith("We have now")).length);
  const scheduledSignals = processing.normalized.records.filter((signal) => signal.data.claim.phase === "scheduled");
  assert.ok(scheduledSignals.length > 0);
  const outcomeObservationIds = new Set(
    (await store.all("reset_outcome")).flatMap((outcome) =>
      outcome.data.verification.map((entry) => entry.observation_ref.record_id),
    ),
  );
  for (const signal of scheduledSignals.filter((item) => item.data.provenance.source_identity_id === "person_tibo_sottiaux")) {
    assert.ok(!outcomeObservationIds.has(signal.data.observation_refs[0].record_id), "scheduled post leaked into labels");
  }

  // Plane 3: offline dataset export -> compute-agnostic training -> atomic publish
  const datasetDir = path.join(directory, "tmp-dataset");
  const bundleDir = path.join(directory, "tmp-bundle");
  await exportTrainingBundle(store, config, { outputDir: datasetDir, now });
  const trained = await trainModelBundleFromDataset({
    datasetDir,
    outputDir: bundleDir,
    now,
  });
  assert.equal(
    trained.evaluation_summary.gate.passed,
    true,
    `synthetic evaluation gate failed: ${JSON.stringify(trained.evaluation_summary.metrics)}`,
  );
  assert.equal(trained.evaluation_summary.evidence_mode, "synthetic_replay");
  assert.ok(trained.evaluation_summary.metrics.event_window_recall >= 0.8);
  assert.ok(trained.evaluation_summary.metrics.brier_skill > 0);
  assert.ok(trained.evaluation_summary.metrics.expected_calibration_error <= 0.1);
  assert.ok(trained.evaluation_summary.metrics.average_precision > 0);
  assert.ok(Number.isFinite(trained.evaluation_summary.metrics.calibration_intercept));
  assert.ok(Number.isFinite(trained.evaluation_summary.metrics.calibration_slope));
  assert.ok(Array.isArray(trained.evaluation_summary.metrics.false_high_probability_alerts_by_month));
  assert.ok(
    Number.isFinite(
      trained.evaluation_summary.metrics.median_policy_peak_absolute_error_hours,
    ),
  );
  assert.ok(trained.evaluation_summary.events.every((event) =>
    event.forecast_issued_at && event.ranked_window && event.model_version && event.settlement,
  ));

  const published = await publishModelBundle(store, config, {
    bundleDir,
    now,
  });
  assert.equal(published.published, true);
  assert.equal(published.model.validation_status, "validated");

  await store.writeState("x-search-gateway-provider", {
    upstream_provider: "hermes",
    last_success_at: "2026-07-22T17:30:00.000Z",
    last_error: null,
  });

  // Plane 2: online collector projects serving-snapshot.json in memory (zero bloat)
  const collected = await collectAndProject(store, config, {
    now,
    collect: false,
    process: false,
  });
  assert.equal(collected.status, "completed");
  assert.equal(collected.forecast.prediction.data.slots.length, 168);
  assert.equal(collected.forecast.prediction.data.data_quality.provider_coverage, 1);
  assert.equal(collected.forecast.prediction.data.model.validation_status, "validated");
  const readiness = await getReadiness(store, config, { now });
  assert.equal(readiness.synthetic_only, true);
  assert.equal(readiness.model.active_available, true);
  assert.equal(readiness.model.champion_available, true);
  assert.equal(readiness.model.real_walk_forward_acceptance_proven, false);

  // Plane 1: isolated read-only forecaster-web serves everything from published/
  const publishedReader = createPublishedReader(directory);
  const server = http.createServer(createRequestHandler({
    publishedReader,
    config,
    now: () => now,
  }));
  await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
  t.after(() => new Promise((resolve) => server.close(resolve)));
  const address = server.address();
  const base = `http://127.0.0.1:${address.port}`;
  const [
    healthResponse,
    forecastResponse,
    evaluationResponse,
    historyResponse,
    evidenceResponse,
    pageResponse,
    appScriptResponse,
    accuracyPageResponse,
    accuracyScriptResponse,
    stylesResponse,
    englishPageResponse,
    englishAccuracyPageResponse,
    localeChoiceResponse,
    sitemapResponse,
    robotsResponse,
    englishManifestResponse,
    socialPreviewZhResponse,
    socialPreviewEnResponse,
    englishAliasResponse,
  ] = await Promise.all([
    fetch(`${base}/api/health`),
    fetch(`${base}/api/forecast/current`),
    fetch(`${base}/api/evaluation/summary`),
    fetch(`${base}/api/history/results`),
    fetch(`${base}/api/evidence/recent`),
    fetch(`${base}/`),
    fetch(`${base}/app.js`),
    fetch(`${base}/accuracy`),
    fetch(`${base}/accuracy.js`),
    fetch(`${base}/styles.css`),
    fetch(`${base}/en`),
    fetch(`${base}/en/accuracy`),
    fetch(`${base}/locale-choice.js`),
    fetch(`${base}/sitemap.xml`),
    fetch(`${base}/robots.txt`),
    fetch(`${base}/manifest-en.webmanifest`),
    fetch(`${base}/social-preview-zh.png`),
    fetch(`${base}/social-preview-en.png`),
    fetch(`${base}/en/index.html?source=alias`, { redirect: "manual" }),
  ]);
  assert.equal(healthResponse.status, 200);
  const health = await healthResponse.json();
  assert.equal(
    health.evaluation_gate_passed,
    true,
    `health evaluation compatibility failed: ${JSON.stringify(health.evaluation_invalidated)}`,
  );
  assert.equal(health.provider_last_success_at, "2026-07-22T17:30:00.000Z");
  assert.equal(health.providers.x_search_gateway.upstream_provider, "hermes");
  assert.equal(forecastResponse.status, 200);
  assert.equal(historyResponse.status, 200);
  assert.equal(accuracyPageResponse.status, 200);
  assert.equal(accuracyScriptResponse.status, 200);
  assert.equal(stylesResponse.status, 200);
  assert.equal(englishPageResponse.status, 200);
  assert.equal(englishAccuracyPageResponse.status, 200);
  assert.equal(localeChoiceResponse.status, 200);
  assert.equal(sitemapResponse.status, 200);
  assert.equal(robotsResponse.status, 200);
  assert.equal(englishManifestResponse.status, 200);
  assert.equal(socialPreviewZhResponse.status, 200);
  assert.equal(socialPreviewEnResponse.status, 200);
  assert.equal(englishAliasResponse.status, 308);
  assert.equal(englishAliasResponse.headers.get("location"), "/en?source=alias");
  assert.equal(pageResponse.headers.get("content-language"), "zh-CN");
  assert.equal(accuracyPageResponse.headers.get("content-language"), "zh-CN");
  assert.equal(englishPageResponse.headers.get("content-language"), "en");
  assert.equal(englishAccuracyPageResponse.headers.get("content-language"), "en");
  assert.match(sitemapResponse.headers.get("content-type"), /application\/xml/);
  assert.match(robotsResponse.headers.get("content-type"), /text\/plain/);
  assert.equal(socialPreviewZhResponse.headers.get("content-type"), "image/png");
  assert.equal(socialPreviewEnResponse.headers.get("content-type"), "image/png");
  assert.equal(accuracyScriptResponse.headers.get("cache-control"), "no-cache");
  assert.equal(stylesResponse.headers.get("cache-control"), "no-cache");
  const servedForecast = await forecastResponse.json();
  assert.equal(servedForecast.data.slots.length, 168);
  assert.equal(servedForecast.serving.synthetic_demo, true);
  assert.equal(servedForecast.serving.publication_ready, false);
  assert.ok(servedForecast.serving.publication_blockers.includes("synthetic_only"));
  assert.ok((await evaluationResponse.json()).metrics.event_window_recall >= 0.8);
  const history = await historyResponse.json();
  assert.ok(history.results.length > 0);
  assert.ok(history.results.every((result) => result.status === "confirmed"));
  assert.ok(history.results.every((result) => result.source?.observation_ref));
  assert.ok(history.results.every((result) => !("evaluation" in result)));
  assert.deepEqual(
    history.results.map((result) => result.occurred_time_range.start),
    history.results
      .map((result) => result.occurred_time_range.start)
      .toSorted((left, right) => right.localeCompare(left)),
  );
  const evidence = await evidenceResponse.json();
  assert.ok(evidence.core.length > 0);
  assert.equal("community" in evidence, false, "deprecated community field is removed in v0.8.0");
  assert.ok(Array.isArray(evidence.experience));
  assert.ok(Array.isArray(evidence.competition));
  assert.ok(Array.isArray(evidence.other_context));
  assert.ok(evidence.core.every((item) => item.source_identity_id === "person_tibo_sottiaux"));
  assert.ok(evidence.items.every((item) => item.scope && "derivation" in item && "published_at" in item.source));
  const page = await pageResponse.text();
  const appScript = await appScriptResponse.text();
  const accuracyPage = await accuracyPageResponse.text();
  const accuracyScript = await accuracyScriptResponse.text();
  const styles = await stylesResponse.text();
  const englishPage = await englishPageResponse.text();
  const englishAccuracyPage = await englishAccuracyPageResponse.text();
  const localeChoiceScript = await localeChoiceResponse.text();
  const sitemap = await sitemapResponse.text();
  const robots = await robotsResponse.text();
  const englishManifest = await englishManifestResponse.json();
  const socialPreviewZh = Buffer.from(await socialPreviewZhResponse.arrayBuffer());
  const socialPreviewEn = Buffer.from(await socialPreviewEnResponse.arrayBuffer());

  for (const preview of [socialPreviewZh, socialPreviewEn]) {
    assert.ok(preview.length > 100_000);
    assert.deepEqual(
      [...preview.subarray(0, 8)],
      [137, 80, 78, 71, 13, 10, 26, 10],
    );
    assert.equal(preview.readUInt32BE(16), 1200);
    assert.equal(preview.readUInt32BE(20), 630);
    assert.deepEqual(
      [...preview.subarray(-12)],
      [0, 0, 0, 0, 73, 69, 78, 68, 174, 66, 96, 130],
    );
  }

  assert.match(page, /<html lang="zh-CN">/);
  assert.match(page, /<link rel="canonical" href="https:\/\/codexreset\.dreaife\.tokyo\/">/);
  assert.match(page, /hreflang="en" href="https:\/\/codexreset\.dreaife\.tokyo\/en"/);
  assert.match(page, /hreflang="x-default" href="https:\/\/codexreset\.dreaife\.tokyo\/en"/);
  assert.match(accuracyPage, /<link rel="canonical" href="https:\/\/codexreset\.dreaife\.tokyo\/accuracy">/);
  assert.match(accuracyPage, /hreflang="en" href="https:\/\/codexreset\.dreaife\.tokyo\/en\/accuracy"/);
  assert.match(englishPage, /<html lang="en">/);
  assert.match(englishPage, /<link rel="canonical" href="https:\/\/codexreset\.dreaife\.tokyo\/en">/);
  assert.match(englishPage, /hreflang="zh-Hans" href="https:\/\/codexreset\.dreaife\.tokyo\/"/);
  assert.match(englishPage, /<h1>7-Day Reset Forecast<\/h1>/);
  assert.match(englishAccuracyPage, /<link rel="canonical" href="https:\/\/codexreset\.dreaife\.tokyo\/en\/accuracy">/);
  assert.match(englishAccuracyPage, /<h1>Reset History<\/h1>/);
  assert.match(englishPage, /data-locale-choice="zh">中文<\/a>/);
  assert.match(page, /data-locale-choice="en">EN<\/a>/);

  const publicOrigin = "https://codexreset.dreaife.tokyo";
  const websiteNodes = [];
  for (const expected of [
    {
      html: page,
      url: `${publicOrigin}/`,
      type: "WebPage",
      language: "zh-CN",
      name: "Codex 重置预测：未来 7 天额度重置概率",
      description: "查看未来 168 小时 Codex 付费计划全平台额度重置概率、每小时风险、最新信号与已确认重置记录。",
      image: `${publicOrigin}/social-preview-zh.png`,
      imageAlt: "Codex 重置预测的未来 168 小时每小时概率可视化",
    },
    {
      html: accuracyPage,
      url: `${publicOrigin}/accuracy`,
      type: "CollectionPage",
      language: "zh-CN",
      name: "Codex 已确认重置历史 · Codex 重置预测",
      description: "查看 Codex 付费计划已经确认发生的额度重置结果、发生时间、确认等级与来源。",
      image: `${publicOrigin}/social-preview-zh.png`,
      imageAlt: "Codex 重置预测的未来 168 小时每小时概率可视化",
    },
    {
      html: englishPage,
      url: `${publicOrigin}/en`,
      type: "WebPage",
      language: "en",
      name: "Codex Reset Forecast: 7-Day Quota Reset Probability",
      description: "See the probability of a Codex platform-wide quota reset over the next 168 hours, hourly risk, current signals, and confirmed reset history.",
      image: `${publicOrigin}/social-preview-en.png`,
      imageAlt: "Codex Reset Forecast 168-hour hourly probability visualization",
    },
    {
      html: englishAccuracyPage,
      url: `${publicOrigin}/en/accuracy`,
      type: "CollectionPage",
      language: "en",
      name: "Confirmed Codex Reset History · Codex Reset Forecast",
      description: "See confirmed Codex quota reset outcomes, occurrence times, official confirmation times, and sources.",
      image: `${publicOrigin}/social-preview-en.png`,
      imageAlt: "Codex Reset Forecast 168-hour hourly probability visualization",
    },
  ]) {
    const structuredData = [...expected.html.matchAll(
      /<script type="application\/ld\+json">([\s\S]*?)<\/script>/g,
    )].map((match) => JSON.parse(match[1]));
    assert.equal(structuredData.length, 1);
    assert.equal(structuredData[0]["@context"], "https://schema.org");
    const nodes = structuredData[0]["@graph"] ?? [structuredData[0]];
    const pageNode = nodes.find((node) => node["@id"] === `${expected.url}#webpage`);
    assert.ok(pageNode, `missing structured page node for ${expected.url}`);
    assert.equal(pageNode["@type"], expected.type);
    assert.equal(pageNode.url, expected.url);
    assert.equal(pageNode.name, expected.name);
    assert.equal(pageNode.description, expected.description);
    assert.equal(pageNode.inLanguage, expected.language);
    assert.deepEqual(pageNode.isPartOf, { "@id": `${publicOrigin}/#website` });
    assert.equal(pageNode.image, expected.image);
    websiteNodes.push(...nodes.filter((node) => node["@type"] === "WebSite"));

    for (const metadata of [
      `<meta property="og:image" content="${expected.image}">`,
      '<meta property="og:image:type" content="image/png">',
      '<meta property="og:image:width" content="1200">',
      '<meta property="og:image:height" content="630">',
      `<meta property="og:image:alt" content="${expected.imageAlt}">`,
      '<meta name="twitter:card" content="summary_large_image">',
      `<meta name="twitter:image" content="${expected.image}">`,
      `<meta name="twitter:image:alt" content="${expected.imageAlt}">`,
    ]) assert.ok(expected.html.includes(metadata), `missing metadata: ${metadata}`);
  }
  assert.equal(websiteNodes.length, 1);
  assert.deepEqual(websiteNodes[0], {
    "@type": "WebSite",
    "@id": `${publicOrigin}/#website`,
    url: `${publicOrigin}/`,
    name: "Codex 重置预测",
    alternateName: [
      "Codex Reset Forecast",
      "Codex Reset",
      "codexreset.dreaife.tokyo",
    ],
    description: "查看未来 168 小时 Codex 付费计划全平台额度重置概率、每小时风险、最新信号与已确认重置记录。",
    inLanguage: ["zh-CN", "en"],
  });

  assert.match(localeChoiceScript, /navigator\.languages/);
  assert.match(localeChoiceScript, /language\.toLowerCase\(\)\.startsWith\("zh"\)/);
  assert.doesNotMatch(localeChoiceScript, /(?:window\.)?location\s*=/);
  assert.deepEqual(englishManifest.lang, "en");
  assert.equal(englishManifest.start_url, "/en");
  for (const path of ["/", "/accuracy", "/en", "/en/accuracy"]) {
    assert.match(sitemap, new RegExp(`<loc>https://codexreset\\.dreaife\\.tokyo${path === "/" ? "/" : path}<\\/loc>`));
  }
  assert.match(robots, /Disallow: \/api\//);
  assert.match(robots, /Sitemap: https:\/\/codexreset\.dreaife\.tokyo\/sitemap\.xml/);
  assert.match(page, /每小时重置概率/);
  assert.match(page, /未来 7 天重置概率/);
  assert.match(page, /未来 168 小时内发生重置的可能性/);
  assert.match(page, /id="probability-72h"/);
  assert.match(page, /id="data-quality-tooltip"/);
  assert.match(page, /id="heat-tooltip"/);
  assert.match(page, /id="heat-detail" data-mode="empty"/);
  assert.match(page, /<dialog class="signal-dialog"/);
  assert.match(page, /id="signal-dialog-source-link"/);
  assert.match(appScript, /aria-haspopup", "dialog"/);
  assert.match(appScript, /rel="noopener noreferrer"/);
  assert.match(appScript, /reset_by_end_probability/);
  assert.match(appScript, /clearSlotSelection/);
  assert.match(appScript, /showHourlySlotDetail/);
  assert.match(appScript, /showSelectedSlotDetail/);
  assert.match(appScript, /restoreSlotDetail/);
  assert.match(appScript, /let selectedSlotDetail = null/);
  assert.match(
    appScript,
    /selectedSlotDetail = \{ slot, cumulativeProbability, index: selectedIndex \}/,
  );
  assert.match(appScript, /createRangeBackdrop/);
  assert.match(appScript, /roundedPolygonPath/);
  assert.match(appScript, /updateRangeBackdrop\(selectedIndex\)/);
  assert.match(appScript, /const column = Math\.floor\(selectedIndex \/ 12\)/);
  assert.match(appScript, /if \(column > 0 && row < 11\)/);
  assert.match(
    appScript,
    /const notchX = previousBox\.right \+ padding/,
  );
  assert.match(appScript, /backdrop\.append\(path\)/);
  assert.match(appScript, /detail\.dataset\.mode = "hourly"/);
  assert.match(appScript, /detail\.dataset\.mode = "cumulative"/);
  assert.match(appScript, /range-selected/);
  assert.match(
    appScript,
    /levelForProbability\(slot\.first_reset_probability,\s*maximum\)/,
  );
  assert.match(appScript, /const relative = probability \/ maximum/);
  assert.doesNotMatch(appScript, /Math\.sqrt\(probability \/ maximum\)/);
  assert.match(appScript, /closest\("\.contribution-cell"\)/);
  assert.match(appScript, /未来\$\{dayNames\[dayIndex\]\}天内重置概率/);
  assert.doesNotMatch(appScript, /button\.title\s*=/);
  assert.doesNotMatch(appScript, /textContent = `\$\{dateFormatter[^`]+起`/);
  assert.match(styles, /\.heat-tooltip/);
  assert.doesNotMatch(styles, /\.contribution-cell\.range-selected/);
  assert.match(styles, /\.range-backdrop-path/);
  assert.match(styles, /z-index: -1/);
  assert.match(styles, /drop-shadow\(0 0 3px rgba\(255, 255, 255, 0\.3\)\)/);
  assert.match(styles, /stroke-linejoin: round/);
  assert.match(styles, /padding: 6px;/);
  assert.doesNotMatch(
    page,
    /未来 168 小时内的重置概率|未重置概率|与 OpenAI 无关联|时间与模型|指标含义/,
  );
  assert.doesNotMatch(
    appScript,
    /未重置概率|与 OpenAI 无关联|原始陈述/,
  );
  assert.match(appScript, /模型已训练 · 评估中/);
  assert.match(appScript, /实时来源正常/);
  assert.match(appScript, /负标签按审计延迟成熟/);
  assert.doesNotMatch(appScript, /data_quality\?\.score/);
  assert.match(page, /app\.js\?v=v08-2/);
  assert.doesNotMatch(page, /lite-mode-notice/);
  assert.doesNotMatch(appScript, /lite_mode/);
  assert.match(page, /styles\.css\?v=v08-2/);
  assert.match(
    page,
    /href="https:\/\/t\.me\/codex_reset_7day_bot"[\s\S]*?target="_blank"[\s\S]*?rel="noopener noreferrer"[\s\S]*?>Telegram Bot<\/a>/,
  );
  assert.match(
    appScript,
    /notification-preferences\.js\?v=seo-i18n-1/,
  );
  assert.match(
    page,
    /<header class="site-header">[\s\S]*?<div class="header-brand-group">[\s\S]*?class="brand"[\s\S]*?class="repository-link"[\s\S]*?href="https:\/\/github\.com\/dreaifekks\/codex-reset-forecaster"[\s\S]*?target="_blank"[\s\S]*?rel="noopener noreferrer"[\s\S]*?<img class="repository-mark"[\s\S]*?<\/div>[\s\S]*?<nav aria-label="主导航">[\s\S]*?<\/header>[\s\S]*?<main class="page-shell">/,
  );
  assert.match(
    accuracyPage,
    /<header class="site-header">[\s\S]*?<div class="header-brand-group">[\s\S]*?class="brand"[\s\S]*?class="repository-link"[\s\S]*?href="https:\/\/github\.com\/dreaifekks\/codex-reset-forecaster"[\s\S]*?target="_blank"[\s\S]*?rel="noopener noreferrer"[\s\S]*?<img class="repository-mark"[\s\S]*?<\/div>[\s\S]*?<nav aria-label="主导航">[\s\S]*?<\/header>[\s\S]*?<main class="page-shell">/,
  );
  const mainNavigation = page.match(/<nav aria-label="主导航">[\s\S]*?<\/nav>/)?.[0] ?? "";
  const historyNavigation = accuracyPage.match(/<nav aria-label="主导航">[\s\S]*?<\/nav>/)?.[0] ?? "";
  assert.equal((mainNavigation.match(/<a\b/g) ?? []).length, 2);
  assert.equal((historyNavigation.match(/<a\b/g) ?? []).length, 2);
  assert.doesNotMatch(`${mainNavigation}\n${historyNavigation}`, /github/i);
  const mainHeading = page.match(/<section class="page-heading">[\s\S]*?<\/section>/)?.[0] ?? "";
  const historyHeading = accuracyPage.match(/<section class="page-heading">[\s\S]*?<\/section>/)?.[0] ?? "";
  assert.doesNotMatch(`${mainHeading}\n${historyHeading}`, /repository-link/);
  assert.doesNotMatch(`${page}\n${accuracyPage}`, /repository-link-label|repository-url/);
  assert.doesNotMatch(`${page}\n${accuracyPage}\n${styles}`, /repository-strip/);
  assert.match(accuracyPage, /styles\.css\?v=v08-2/);
  assert.match(appScript, /window\.addEventListener\(\s*"scroll"[\s\S]*?hideHeatTooltip\(\)[\s\S]*?passive:\s*true/);
  assert.doesNotMatch(styles, /\.status-popover:focus-within\s+\.status-tooltip/);
  assert.match(styles, /\.status-popover\s*>\s*\[aria-expanded="true"\]\s*\+\s*\.status-tooltip/);
  assert.match(styles, /\.header-brand-group\s*\{[\s\S]*?display:\s*flex;[\s\S]*?align-items:\s*center;/);
  assert.match(styles, /\.repository-link\s*\{[\s\S]*?width:\s*28px;[\s\S]*?height:\s*28px;/);
  assert.match(styles, /\.page-shell\s*\{[\s\S]*?padding:\s*44px 24px 40px;/);
  assert.match(styles, /\.repository-mark[\s\S]*?filter:\s*invert\(1\)/);
  assert.match(page, /<legend>选择提醒内容<\/legend>/);
  assert.match(page, /预测时间有变化/);
  assert.match(page, /重置结果有更新/);
  assert.match(page, /概率达到我的门槛/);
  assert.match(page, /浏览器通知 · 也包含在稳定 Atom/);
  assert.match(page, /浏览器通知 · 可生成个性化 Atom/);
  assert.match(
    page,
    /id="notification-topic-probability"[^>]*aria-controls="notification-probability-rule"[^>]*aria-expanded="false"/,
  );
  assert.match(
    page,
    /id="notification-probability-rule"[^>]*data-enabled="false" hidden inert/,
  );
  assert.equal((page.match(/id="notification-threshold"/g) ?? []).length, 1);
  const thresholdInput = page.match(
    /<input\s+class="calibration-threshold-input"[\s\S]*?>/,
  )?.[0] ?? "";
  assert.notEqual(thresholdInput, "");
  assert.doesNotMatch(thresholdInput, /\shidden(?:\s|>)|aria-hidden|tabindex="-1"/);
  assert.match(
    page,
    /id="notification-threshold"[\s\S]*?type="range"[\s\S]*?min="1"[\s\S]*?max="99"[\s\S]*?step="1"/,
  );
  assert.match(
    page,
    /id="notification-probability-rule"[\s\S]*class="personalized-feed"[\s\S]*<\/section>\s*<aside class="feed-options"/,
  );
  assert.match(
    page,
    /href="\/feed\.xml" target="_blank" rel="noopener noreferrer">稳定事件流（权威时间窗 \+ 确认与修正）/,
  );
  assert.match(
    page,
    /href="\/feeds\/experimental\.xml" target="_blank" rel="noopener noreferrer">稳定事件 \+ 公共 4h 实验观察/,
  );
  assert.match(page, /公共实验源固定使用 4 小时 \/ 50% 的观察规则/);
  assert.match(
    styles,
    /calibration-card:has\(\.calibration-threshold-input:focus-visible\)[\s\S]*outline: 2px solid #86efac/,
  );
  assert.match(
    styles,
    /\.calibration-crosshair\[hidden\],[\s\S]*?\.calibration-marker\[hidden\][\s\S]*?display:\s*none/,
  );
  assert.match(page, /id="calibration-threshold-range"/);
  assert.match(page, /触发阈值 · 50%/);
  assert.match(
    styles,
    /\.calibration-threshold-range\s*\{[\s\S]*?fill:\s*url\(#calibration-threshold-fill\)/,
  );
  assert.match(
    styles,
    /@media \(max-width: 680px\)[\s\S]*?\.feed-option-links\s*\{[\s\S]*?flex:\s*none/,
  );
  assert.match(page, /滚动到此处后加载核心信号/);
  assert.match(appScript, /current_prediction_ref/);
  assert.match(appScript, /snapshot_url/);
  assert.match(appScript, /IntersectionObserver/);
  assert.match(appScript, /cache: "default"/);
  assert.doesNotMatch(appScript, /\/api\/forecast\/current/);
  assert.doesNotMatch(appScript, /\/api\/readiness/);
  assert.match(page, /href="\/accuracy">历史结果</);
  assert.match(accuracyPage, /<h1>历史结果<\/h1>/);
  assert.match(accuracyPage, /只列出已经确认发生的 Codex 重置结果/);
  assert.match(accuracyPage, /id="result-table"/);
  assert.match(accuracyPage, /accuracy\.js\?v=seo-i18n-1/);
  assert.match(accuracyPage, /确认发生时间/);
  assert.match(accuracyPage, /确认时间/);
  assert.match(accuracyPage, /状态与等级/);
  assert.match(accuracyScript, /\/api\/history\/results/);
  assert.match(accuracyScript, /rel="noopener noreferrer"/);
  assert.match(accuracyScript, /source\?\.published_at/);
  assert.match(accuracyScript, /请求超时/);
  assert.doesNotMatch(accuracyScript, /\/api\/evaluation\//);
  assert.doesNotMatch(
    `${accuracyPage}\n${accuracyScript}`,
    /历史精度|历史预测精度|历史事件召回率|概率误差|相对基线|校准曲线|高概率误报|策略非事件|提前量中位数|发布评估|评估已失效/,
  );
  const contentSecurityPolicy = pageResponse.headers.get("content-security-policy");
  assert.match(contentSecurityPolicy, /default-src 'self'/);
  assert.match(
    contentSecurityPolicy,
    /script-src[^;]*https:\/\/static\.cloudflareinsights\.com\/beacon\.min\.js/,
  );
  assert.match(
    contentSecurityPolicy,
    /script-src[^;]*https:\/\/static\.cloudflareinsights\.com\/beacon\.min\.js\//,
  );
  assert.match(contentSecurityPolicy, /connect-src[^;]*'self'/);

  const [allEventsResponse, reportingEventsResponse] = await Promise.all([
    fetch(`${base}/api/evaluation/events`),
    fetch(`${base}/api/evaluation/events?scope=reporting`),
  ]);
  const allEvents = await allEventsResponse.json();
  const reportingEvents = await reportingEventsResponse.json();
  assert.equal(allEvents.scope, "all_history");
  assert.equal(reportingEvents.scope, "reporting");
  assert.ok(allEvents.events.length >= reportingEvents.events.length);
  assert.equal((await getReadiness(store, config, { now })).publication_ready, false);

  const calibrationResponse = await fetch(
    `${base}/api/notification-preferences/calibration?horizon_hours=4&view=compact`,
  );
  assert.equal(calibrationResponse.status, 200);
  const calibration = await calibrationResponse.json();
  assert.equal(calibration.horizon_hours, 4);
  assert.ok(Array.isArray(calibration.points));
});

test("provisional offline bundles gate bootstrap and required source freshness gates serving", async (t) => {
  const directory = await fs.mkdtemp(path.join(
    os.tmpdir(),
    "reset-forecaster-evaluation-wait-",
  ));
  t.after(() => fs.rm(directory, { recursive: true, force: true }));
  const config = await loadConfig({ overrides: {
    providers: {
      rsshub_x_timeline: { enabled: true },
      historical_monitor: { enabled: true },
    },
    runtime: {
      data_dir: directory,
      required_source_providers: ["rsshub_x_timeline"],
      provisional_bootstrap: {
        enabled: false,
        minimum_outcomes: 3,
      },
    },
    model: {
      max_iterations: 450,
      minimum_outcomes: 3,
      minimum_live_evaluation_windows: 1008,
      minimum_live_evaluation_events: 20,
      outcome_coverage_providers: ["x"],
    },
  } });
  const store = await new SqliteStore(directory).init();
  const now = new Date("2026-07-25T20:07:30.000Z");
  const fixture = generateDemoHistory({ now, days: 42 });
  await new FixtureProvider({
    items: fixture,
    name: "x",
    now: () => now,
  }).collect(store);
  await processRecords(store, config, { now });

  const datasetDir = path.join(directory, "tmp-dataset");
  const bundleDir = path.join(directory, "tmp-bundle");
  await exportTrainingBundle(store, config, { outputDir: datasetDir, now });
  const trained = await trainModelBundleFromDataset({
    datasetDir,
    outputDir: bundleDir,
    now,
  });
  assert.equal(trained.model.validation_status, "provisional");

  const rejectedPublish = await publishModelBundle(store, config, {
    bundleDir,
    now,
  });
  assert.equal(rejectedPublish.published, false);
  assert.equal(
    rejectedPublish.reason,
    "provisional_model_requires_force_provisional_or_bootstrap",
  );
  assert.equal(await store.readActiveModel({ invalidAsNull: true }), null);

  config.runtime.provisional_bootstrap.enabled = true;
  const acceptedPublish = await publishModelBundle(store, config, {
    bundleDir,
    now,
  });
  assert.equal(acceptedPublish.published, true);
  assert.equal(acceptedPublish.model.validation_status, "provisional");

  const servingNow = addHours(now, 2);
  await store.writeState("rsshub-x-timeline-provider", {
    last_success_at: servingNow.toISOString(),
  });
  await store.writeState("historical-monitor-provider", {
    last_failure_at: servingNow.toISOString(),
    last_error: "archive markup changed",
  });
  const projected = await collectAndProject(store, config, {
    now: servingNow,
    collect: false,
    process: false,
  });
  assert.equal(projected.status, "completed");
  assert.equal(
    projected.forecast.prediction.data.model.validation_status,
    "provisional",
  );
  const readiness = await getReadiness(store, config, { now: servingNow });
  assert.equal(readiness.serving_ready, true);
  assert.deepEqual(readiness.serving_blockers, []);

  const publishedReader = createPublishedReader(directory);
  const server = http.createServer(createRequestHandler({
    publishedReader,
    config,
    now: () => servingNow,
  }));
  await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
  t.after(() => new Promise((resolve) => server.close(resolve)));
  const base = `http://127.0.0.1:${server.address().port}`;
  assert.equal((await fetch(`${base}/api/health`)).status, 200);
  assert.equal((await fetch(`${base}/api/forecast/current`)).status, 200);

  await store.writeState("rsshub-x-timeline-provider", {
    last_failure_at: servingNow.toISOString(),
    last_error: "primary feed failed",
  });
  await collectAndProject(store, config, {
    now: servingNow,
    collect: false,
    process: false,
  });
  const blocked = await fetch(`${base}/api/health`);
  assert.equal(blocked.status, 503);
  assert.deepEqual((await blocked.json()).serving_blockers, ["required_source_not_fresh"]);
  assert.equal((await fetch(`${base}/api/forecast/current`)).status, 503);

  await store.writeState("rsshub-x-timeline-provider", {
    last_success_at: servingNow.toISOString(),
  });
  await collectAndProject(store, config, {
    now: servingNow,
    collect: false,
    process: false,
  });
  assert.equal((await fetch(`${base}/api/forecast/current`)).status, 200);
});
