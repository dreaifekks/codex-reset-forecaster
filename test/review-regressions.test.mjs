import assert from "node:assert/strict";
import { execFile, spawn } from "node:child_process";
import fs from "node:fs/promises";
import http from "node:http";
import os from "node:os";
import path from "node:path";
import test from "node:test";
import { promisify } from "node:util";
import { loadConfig, projectRoot } from "../src/core/config.mjs";
import { hashLabel } from "../src/core/hash.mjs";
import { createRecord, producer, recordRef } from "../src/core/records.mjs";
import { addHours, halfOpenRange, toUtcIso } from "../src/core/time.mjs";
import { generateDemoHistory } from "../src/demo/history.mjs";
import { applyAuthorityTimingMixture } from "../src/model/authority-timing.mjs";
import {
  publishModelBundle,
  validateModelBundle,
} from "../src/model/batch-publish.mjs";
import { trainModelBundleFromDataset } from "../src/model/batch-train.mjs";
import { exportTrainingBundle } from "../src/model/dataset-export.mjs";
import {
  FEATURE_NAMES,
  buildInMemoryForecastFeatures,
  featureVectorForPreparedTarget,
  featuresToArray,
  prepareAsOfFeatureContext,
} from "../src/model/features.mjs";
import { generateInMemoryForecast } from "../src/model/forecast.mjs";
import {
  computePortableModelHash,
  predictAnyModelHazard,
} from "../src/model/portable-model.mjs";
import { createForecastInputStream } from "../src/notifications/forecast-input.mjs";
import {
  createPublicationLedger,
  publicationDeliveryKey,
} from "../src/notifications/ledger.mjs";
import { createPublicationProjector } from "../src/notifications/projector.mjs";
import { collectAndProject } from "../src/pipeline/collect-and-project.mjs";
import { processRecords } from "../src/pipeline/run.mjs";
import { FixtureProvider } from "../src/providers/fixture-provider.mjs";
import { rawObservationFromItem } from "../src/providers/raw.mjs";
import { DeliveryStore } from "../src/store/delivery-store.mjs";
import { JsonlStore } from "../src/store/jsonl-store.mjs";
import { createPublishedReader } from "../src/store/published-reader.mjs";
import { ForecasterClient } from "../src/telegram/client.mjs";
import { createRequestHandler } from "../src/web/app.mjs";
import { createWebPushRuntime } from "../src/web-push/runtime.mjs";

const execFileAsync = promisify(execFile);
const CLI_PATH = path.join(projectRoot, "src", "cli.mjs");
const COLLECTOR_PATH = path.join(projectRoot, "src", "collector.mjs");
const PYTHON_TRAINER = path.join(projectRoot, "scripts", "train_external.py");

async function writeJson(filePath, value, mode = null) {
  await fs.mkdir(path.dirname(filePath), { recursive: true });
  await fs.writeFile(
    filePath,
    `${JSON.stringify(value, null, 2)}\n`,
    mode === null ? "utf8" : { encoding: "utf8", mode },
  );
  if (mode !== null) await fs.chmod(filePath, mode);
}

async function seedTrainedStore(t, { days = 42, extraOverrides = {} } = {}) {
  const dir = await fs.mkdtemp(path.join(os.tmpdir(), "reset-rev-seed-"));
  t.after(() => fs.rm(dir, { recursive: true, force: true }));
  const now = new Date("2026-07-22T18:00:00.000Z");
  const config = await loadConfig({
    overrides: {
      runtime: {
        data_dir: dir,
        provisional_bootstrap: { enabled: true, minimum_outcomes: 3 },
        publication: { enabled: true },
        ...(extraOverrides.runtime ?? {}),
      },
      model: {
        max_iterations: 450,
        minimum_outcomes: 3,
        minimum_live_evaluation_windows: 168,
        minimum_live_evaluation_events: 2,
        outcome_coverage_providers: ["demo"],
        promotion: {
          minimum_event_window_recall: 0.5,
          top_window_hours_per_week: 36,
          require_brier_skill_above: -1,
          maximum_expected_calibration_error: 0.25,
        },
        ...(extraOverrides.model ?? {}),
      },
      ...(extraOverrides.extractor ? { extractor: extraOverrides.extractor } : {}),
      ...(extraOverrides.providers ? { providers: extraOverrides.providers } : {}),
    },
  });
  const store = await new JsonlStore(dir).init();
  await new FixtureProvider({
    items: generateDemoHistory({ now, days }),
    name: "demo",
    now: () => now,
  }).collect(store);
  await processRecords(store, config, { now });

  const datasetDir = path.join(dir, "tmp-dataset");
  const bundleDir = path.join(dir, "tmp-bundle");
  await exportTrainingBundle(store, config, { outputDir: datasetDir, now });
  const trained = await trainModelBundleFromDataset({
    datasetDir,
    outputDir: bundleDir,
    now,
  });
  return { dir, store, config, now, datasetDir, bundleDir, trained };
}

// ---------------------------------------------------------------------------
// Item 1: compose.yaml split env config_hash parity & no token_file required for web/CLI
// ---------------------------------------------------------------------------
test("Item 1: compose.yaml split environments for collector and web produce identical config_hash and web serves 200 OK", async (t) => {
  const dir = await fs.mkdtemp(path.join(os.tmpdir(), "reset-rev-env-"));
  t.after(() => fs.rm(dir, { recursive: true, force: true }));

  const configPath = path.join(projectRoot, "config", "tibo-authority-live.json");
  const collectorEnv = {
    ...process.env,
    RESET_CONFIG: configPath,
    RESET_DATA_DIR: dir,
    RESET_RUN_ON_START: "true",
    RESET_PUBLIC_BASE_URL: "https://codexreset.dreaife.tokyo",
    RESET_PUBLICATION_ENABLED: "true",
    X_BEARER_TOKEN_FILE: "",
    X_SEARCH_GATEWAY_ENABLED: "true",
    X_SEARCH_GATEWAY_URL: "http://host.docker.internal:8787",
    X_SEARCH_GATEWAY_PROVIDER: "grokbuild",
    X_SEARCH_GATEWAY_TOKEN_FILE: "/run/secrets/x-search-gateway-token",
    RESET_SEMANTIC_ASSISTANCE_ENABLED: "true",
    RESET_SEMANTIC_ASSISTANCE_BASE_URL: "https://tokenflux.dev/v1",
    RESET_SEMANTIC_ASSISTANCE_MODEL: "deepseek-flash",
    RESET_SEMANTIC_ASSISTANCE_TOKEN_FILE: "/run/secrets/semantic-assistance-token",
    RSSHUB_BASE_URL: "https://rss.dreaife.tokyo",
    HISTORICAL_MONITOR_ENABLED: "true",
    HISTORICAL_MONITOR_URL: "https://codex-resets.com/",
  };
  // Exact compose.yaml forecaster-web environment: NO provider secret files, NO gateway/LLM URLs
  const webEnv = {
    ...process.env,
    RESET_CONFIG: configPath,
    RESET_DATA_DIR: dir,
    RESET_PUBLIC_BASE_URL: "https://codexreset.dreaife.tokyo",
    RESET_PUBLICATION_ENABLED: "true",
    RESET_SEMANTIC_ASSISTANCE_ENABLED: "true",
    RESET_SEMANTIC_ASSISTANCE_MODEL: "deepseek-flash",
    X_SEARCH_GATEWAY_ENABLED: "true",
    X_SEARCH_GATEWAY_PROVIDER: "grokbuild",
    HISTORICAL_MONITOR_ENABLED: "true",
    HISTORICAL_MONITOR_URL: "https://codex-resets.com/",
    RSSHUB_BASE_URL: "https://rss.dreaife.tokyo",
    WEB_PUSH_ENABLED: "false",
    WEB_PUSH_VAPID_KEYS_FILE: "/run/secrets/web-push-vapid.json",
    TRAFFIC_MONITOR_ENABLED: "true",
    FORECASTER_OPERATIONS_TOKEN_FILE: "/run/secrets/forecaster-operations-token",
  };
  delete webEnv.X_BEARER_TOKEN_FILE;
  delete webEnv.X_SEARCH_GATEWAY_URL;
  delete webEnv.X_SEARCH_GATEWAY_TOKEN_FILE;
  delete webEnv.RESET_SEMANTIC_ASSISTANCE_BASE_URL;
  delete webEnv.RESET_SEMANTIC_ASSISTANCE_TOKEN_FILE;

  const inspectScript = `
    import { loadConfig } from "./src/core/config.mjs";
    import { servingSnapshotConfig } from "./src/core/serving-snapshot-contract.mjs";
    const c = await loadConfig();
    console.log(JSON.stringify({ config_hash: c.config_hash, serving: servingSnapshotConfig(c) }));
  `;
  const [{ stdout: colOut }, { stdout: webOut }] = await Promise.all([
    execFileAsync("node", ["--input-type=module", "-e", inspectScript], {
      cwd: projectRoot,
      env: collectorEnv,
    }),
    execFileAsync("node", ["--input-type=module", "-e", inspectScript], {
      cwd: projectRoot,
      env: webEnv,
    }),
  ]);
  const colHashes = JSON.parse(colOut);
  const webHashes = JSON.parse(webOut);
  assert.equal(webHashes.config_hash, colHashes.config_hash);
  assert.equal(
    webHashes.serving.serving_config_hash,
    colHashes.serving.serving_config_hash,
  );

  // Verify collector writes serving-snapshot with collector config and web serves 200 OK with web config
  const { store, config: baseConfig, now, bundleDir } = await seedTrainedStore(t, {
    extraOverrides: {
      extractor: {
        semantic_assistance: {
          enabled: true,
          token_file: null,
        },
      },
      providers: {
        x_search_gateway: {
          enabled: true,
          token_file: null,
        },
      },
    },
  });
  await publishModelBundle(store, baseConfig, { bundleDir, now, forceProvisional: true });

  const collectorConfig = await loadConfig({
    overrides: {
      runtime: baseConfig.runtime,
      model: baseConfig.model,
      extractor: {
        semantic_assistance: {
          enabled: true,
          base_url: "https://proxy.internal.example/v1",
          token_file: "/run/secrets/semantic-token",
        },
      },
      providers: {
        x_search_gateway: {
          enabled: true,
          base_url: "http://host.docker.internal:8787",
          token_file: "/run/secrets/gateway-token",
        },
      },
    },
  });
  const webConfig = await loadConfig({
    overrides: {
      runtime: {
        ...baseConfig.runtime,
        host: "0.0.0.0",
        port: 9999,
        web_push: { vapid_keys_file: "/run/secrets/vapid.json" },
      },
      model: baseConfig.model,
      extractor: {
        semantic_assistance: {
          enabled: true,
          token_file: null,
        },
      },
      providers: {
        x_search_gateway: {
          enabled: true,
          token_file: null,
        },
      },
    },
  });
  assert.equal(collectorConfig.config_hash, webConfig.config_hash);

  await collectAndProject(store, collectorConfig, { now, collect: false, process: false });
  const reader = createPublishedReader(baseConfig.runtime.data_dir);
  const server = http.createServer(createRequestHandler({
    publishedReader: reader,
    config: webConfig,
    now: () => now,
  }));
  await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
  t.after(() => new Promise((resolve) => server.close(resolve)));
  const res = await fetch(`http://127.0.0.1:${server.address().port}/api/forecast/current`);
  assert.equal(res.status, 200);
});

// ---------------------------------------------------------------------------
// Item 2: forecaster-collector daemon stays alive and exits cleanly on SIGTERM
// ---------------------------------------------------------------------------
test("Item 2: forecaster-collector keeps event loop alive without immediate exit and shuts down cleanly on SIGTERM", async (t) => {
  const dir = await fs.mkdtemp(path.join(os.tmpdir(), "reset-rev-collector-daemon-"));
  t.after(() => fs.rm(dir, { recursive: true, force: true }));

  const child = spawn("node", [COLLECTOR_PATH], {
    cwd: projectRoot,
    env: {
      ...process.env,
      RESET_DATA_DIR: dir,
      RESET_RUN_ON_START: "false",
      RESET_SCHEDULER_ENABLED: "true",
    },
    stdio: ["ignore", "pipe", "pipe"],
  });
  t.after(() => {
    if (child.exitCode === null && !child.killed) {
      child.kill("SIGKILL");
    }
  });

  let stdout = "";
  let stderr = "";
  child.stdout.on("data", (chunk) => { stdout += chunk.toString(); });
  child.stderr.on("data", (chunk) => { stderr += chunk.toString(); });

  // Wait 900ms — previously collector exited immediately in ~60ms because timers were unref()'d!
  await new Promise((resolve) => setTimeout(resolve, 900));
  assert.equal(
    child.exitCode,
    null,
    `collector daemon exited prematurely (exitCode=${child.exitCode}, stderr=${stderr})`,
  );
  assert.match(stdout, /forecaster-collector started/);

  // Verify heartbeat file was written while alive
  const runtimeState = JSON.parse(
    await fs.readFile(path.join(dir, "state", "collector-runtime.json"), "utf8"),
  );
  assert.equal(runtimeState.pid, child.pid);
  assert.ok(runtimeState.heartbeat_at);

  // Send SIGTERM and verify graceful exit 0
  const exitPromise = new Promise((resolve) => {
    child.once("exit", (code, signal) => resolve({ code, signal }));
  });
  child.kill("SIGTERM");
  const { code } = await exitPromise;
  assert.equal(code, 0);
});

// ---------------------------------------------------------------------------
// Item 3: Web Push initializes with full config, subscribes, and dispatches
// ---------------------------------------------------------------------------
test("Item 3: Web Push initializes cleanly when passed full config (as web-server.mjs does), accepts subscription, and dispatches", async (t) => {
  const dir = await fs.mkdtemp(path.join(os.tmpdir(), "reset-rev-webpush-"));
  t.after(() => fs.rm(dir, { recursive: true, force: true }));

  const vapid = {
    publicKey: Buffer.concat([Buffer.from([0x04]), Buffer.alloc(64, 5)]).toString("base64url"),
    privateKey: Buffer.alloc(32, 9).toString("base64url"),
  };
  const vapidFile = path.join(dir, "vapid.json");
  await writeJson(
    vapidFile,
    {
      schema_version: "web-push-vapid-keys/1",
      subject: "mailto:ops@example.com",
      public_key: vapid.publicKey,
      private_key: vapid.privateKey,
    },
    0o600,
  );

  const config = await loadConfig({
    overrides: {
      runtime: {
        data_dir: dir,
        public_base_url: "https://codexreset.example",
        web_push: {
          enabled: true,
          vapid_keys_file: vapidFile,
          dispatch_interval_seconds: 60,
        },
      },
    },
  });

  const store = await new JsonlStore(dir).init();
  const deliveryStore = await new DeliveryStore(dir).init();
  const publishedReader = createPublishedReader(dir);

  const sent = [];
  const webPushService = await createWebPushRuntime({
    config,
    store: deliveryStore,
    publicationLedger: publishedReader.publicationLedger,
    forecastInputStream: publishedReader.forecastInputStream,
    sendNotification: async (subscription, payload) => {
      sent.push({ endpoint: subscription.endpoint, payload: JSON.parse(payload) });
      return { statusCode: 201 };
    },
    logger: { info() {}, warn() {}, error() {} },
  });
  t.after(() => webPushService.stop());

  const server = http.createServer(createRequestHandler({
    publishedReader,
    config,
    webPushService,
  }));
  await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
  t.after(() => new Promise((resolve) => server.close(resolve)));
  const base = `http://127.0.0.1:${server.address().port}`;

  const cfgRes = await fetch(`${base}/api/web-push/config`);
  assert.equal(cfgRes.status, 200);
  const cfgBody = await cfgRes.json();
  assert.equal(cfgBody.enabled, true);
  assert.equal(cfgBody.application_server_key, vapid.publicKey);

  const subRes = await fetch(`${base}/api/web-push/subscriptions`, {
    method: "POST",
    headers: {
      "content-type": "application/json",
      origin: "https://codexreset.example",
      "sec-fetch-site": "same-origin",
    },
    body: JSON.stringify({
      endpoint: "https://fcm.googleapis.com/fcm/send/test-sub-1",
      keys: {
        p256dh: Buffer.alloc(65, 4).toString("base64url"),
        auth: Buffer.alloc(16, 7).toString("base64url"),
      },
      topics: ["outcome"],
    }),
  });
  assert.equal(subRes.status, 201);

  // Append an outcome publication event and trigger dispatch
  const ledger = createPublicationLedger(store);
  const ev = {
    schema_version: "publication-event/1",
    event_id: `pub_${"2".repeat(64)}`,
    event_type: "outcome.reset_confirmed.v1",
    entity_key: "reset_outcome:out_push_1",
    topic: "outcome",
    experimental: false,
    emitted_at: new Date().toISOString(),
    expires_at: addHours(new Date(), 12).toISOString(),
    supersedes_event_id: null,
    policy: { version: "publication-policy/2", hash: `sha256:${"a".repeat(64)}` },
    source: {
      outcome_ref: { record_id: "out_push_1", revision: 1 },
      verification_ref: { record_id: "obs_push_1", revision: 1 },
    },
    report: { default_delivery: true, outcome: {} },
    title: "Codex 重置已确认",
    summary: "已确认重置",
    url: "https://codexreset.example/accuracy",
    notification: {
      title: "Codex 重置已确认",
      body: "已确认重置",
      url: "https://codexreset.example/accuracy",
      tag: "outcome-out_push_1",
    },
  };
  ev.delivery_key = publicationDeliveryKey(ev);
  await ledger.append(ev);

  await webPushService.dispatchNow();
  assert.equal(sent.length, 1);
  assert.equal(sent[0].endpoint, "https://fcm.googleapis.com/fcm/send/test-sub-1");
});

// ---------------------------------------------------------------------------
// Item 4: JsonlStore({ readOnly: true }) & read-only CLI commands on RO data_dir
// ---------------------------------------------------------------------------
test("Item 4: JsonlStore readOnly mode and read-only CLI commands never mutate disk and tolerate trailing half-lines in memory", async (t) => {
  const { dir, store, config, now, datasetDir } = await seedTrainedStore(t);
  const rawPath = store.recordPath("raw_observation");
  const originalRaw = await fs.readFile(rawPath, "utf8");
  const partialTail = '{"record_id":"obs_unflushed_half_line","broken":';
  await fs.appendFile(rawPath, partialTail, "utf8");

  // Lock down canonical/ & root read-only at OS level
  const restorePerms = async () => {
    await fs.chmod(dir, 0o755).catch(() => {});
    await fs.chmod(path.join(dir, "canonical"), 0o755).catch(() => {});
    await fs.chmod(rawPath, 0o644).catch(() => {});
  };
  await fs.chmod(rawPath, 0o444);
  await fs.chmod(path.join(dir, "canonical"), 0o555);
  try {
    const warnings = [];
    const roStore = await new JsonlStore(dir, {
      readOnly: true,
      logger: { warn: (msg) => warnings.push(msg), info() {}, error() {} },
    }).init();
    const obs = await roStore.all("raw_observation");
    assert.ok(obs.length > 0);
    assert.ok(warnings.some((m) => m.includes("incomplete trailing byte")));
    await assert.rejects(roStore.writeState("should-fail", {}), /read-only/);

    // Disk file must remain untouched (partial tail still present on disk!)
    assert.equal(await fs.readFile(rawPath, "utf8"), originalRaw + partialTail);

    // CLI `status`, `batch export-dataset`, `batch reprocess` (dry-run) all succeed on RO dir
    const cliExportOut = path.join(os.tmpdir(), `reset-ro-export-${process.pid}-${Date.now()}`);
    const cliTrainOut = path.join(os.tmpdir(), `reset-ro-train-${process.pid}-${Date.now()}`);
    const roConfigFile = path.join(os.tmpdir(), `reset-ro-config-${process.pid}-${Date.now()}.json`);
    t.after(async () => {
      await fs.rm(cliExportOut, { recursive: true, force: true });
      await fs.rm(cliTrainOut, { recursive: true, force: true });
      await fs.rm(roConfigFile, { force: true });
    });
    await writeJson(roConfigFile, {
      model: {
        outcome_coverage_providers: ["demo"],
      },
    });

    const roEnv = {
      ...process.env,
      RESET_CONFIG: roConfigFile,
      RESET_DATA_DIR: dir,
      RESET_SEMANTIC_ASSISTANCE_ENABLED: "true",
    };
    delete roEnv.RESET_SEMANTIC_ASSISTANCE_TOKEN_FILE;

    const { stdout: statusOut } = await execFileAsync("node", [CLI_PATH, "status"], {
      cwd: projectRoot,
      env: roEnv,
    });
    assert.ok(JSON.parse(statusOut).canonical_records.raw_observations > 0);

    const { stdout: exportOut } = await execFileAsync(
      "node",
      [
        CLI_PATH,
        "batch",
        "export-dataset",
        "--output",
        cliExportOut,
        "--now",
        now.toISOString(),
      ],
      { cwd: projectRoot, env: roEnv },
    );
    assert.equal(JSON.parse(exportOut).ok, true);
    assert.ok(
      JSON.parse(await fs.readFile(path.join(cliExportOut, "manifest.json"), "utf8"))
        .schema_version === "training-bundle/1",
    );

    const { stdout: reprocessOut } = await execFileAsync(
      "node",
      [CLI_PATH, "batch", "reprocess", "--now", now.toISOString()],
      { cwd: projectRoot, env: roEnv },
    );
    assert.equal(JSON.parse(reprocessOut).mode, "dry_run");

    // CLI `batch train` must NOT touch RESET_DATA_DIR at all (even when pointing to unwritable /nonexistent)
    const { stdout: trainOut } = await execFileAsync(
      "node",
      [
        CLI_PATH,
        "batch",
        "train",
        "--dataset",
        datasetDir,
        "--output",
        cliTrainOut,
        "--now",
        now.toISOString(),
      ],
      {
        cwd: projectRoot,
        env: {
          ...process.env,
          RESET_DATA_DIR: "/proc/nonexistent-unwritable-dir",
          RESET_SEMANTIC_ASSISTANCE_ENABLED: "true",
        },
      },
    );
    assert.equal(JSON.parse(trainOut).ok, true);
    assert.equal(await fs.readFile(rawPath, "utf8"), originalRaw + partialTail);
  } finally {
    await restorePerms();
  }
});

// ---------------------------------------------------------------------------
// Item 9: outcome_revision_gate still persists when forecast is ineligible
// ---------------------------------------------------------------------------
test("Item 9: collector updates and persists outcome_revision_gate even when current forecast cannot be published", async (t) => {
  const dir = await fs.mkdtemp(path.join(os.tmpdir(), "reset-rev-gate-"));
  t.after(() => fs.rm(dir, { recursive: true, force: true }));
  const now = new Date("2026-07-22T18:00:00.000Z");
  const config = await loadConfig({
    overrides: {
      runtime: { data_dir: dir, publication: { enabled: true } },
      model: { outcome_coverage_providers: ["demo"] },
    },
  });
  const store = await new JsonlStore(dir).init();

  // Seed canonical history (with confirmed outcomes), but DO NOT publish any active model!
  await new FixtureProvider({
    items: generateDemoHistory({ now, days: 21 }),
    name: "demo",
    now: () => now,
  }).collect(store);
  await processRecords(store, config, { now });

  const round = await collectAndProject(store, config, {
    now,
    collect: false,
    process: false,
    projectNotifications: true,
  });
  assert.equal(round.status, "no_active_model");
  assert.equal(round.forecast_input.inserted, false);
  assert.equal(round.forecast_input.reason, "forecast_not_eligible");

  // forecast-inputs-meta.json MUST still have the persisted outcome_revision_gate!
  const reader = createPublishedReader(dir);
  const tail = await reader.forecastInputStream.tail();
  assert.ok(tail.outcome_revision_gate.revision_token);
  assert.equal(tail.outcome_revision_gate.closes_episode, true);
  assert.ok(tail.outcome_revision_gate.current_outcomes.length >= 1);
});

// ---------------------------------------------------------------------------
// Item 10 (②): forecast-inputs tail consistency after crash-truncation
// ---------------------------------------------------------------------------
test("Item 10: forecast-inputs reader and writer recover cleanly when crash repair truncates the last JSONL line below meta.tail_sequence", async (t) => {
  const dir = await fs.mkdtemp(path.join(os.tmpdir(), "reset-rev-tail-"));
  t.after(() => fs.rm(dir, { recursive: true, force: true }));
  const config = await loadConfig({ overrides: { runtime: { data_dir: dir } } });
  const store = await new JsonlStore(dir).init();
  const stream = createForecastInputStream(store, { retainedInputs: 64 });

  const probs = Array.from({ length: 168 }, (_, i) => Math.min(0.99, (i + 1) / 200));
  const makeCandidate = (i) => {
    const issued = new Date(Date.UTC(2026, 6, 1, 0, i * 10)).toISOString();
    const expires = new Date(Date.UTC(2026, 6, 1, 1, i * 10)).toISOString();
    const hexId = i.toString(16).padStart(64, "0");
    return {
      schema_version: "notification-forecast-input/2",
      input_id: `forecast_input_${hexId}`,
      emitted_at: issued,
      expires_at: expires,
      prediction_ref: { record_id: `pred_tail_${i}`, revision: 1 },
      prediction_hash: `sha256:${hexId}`,
      issued_at: issued,
      knowledge_cutoff: issued,
      serving_stage: "validated",
      probabilities: probs,
      outcome_revision_gate: {
        revision_token: null,
        latest_known_at: null,
        closes_episode: false,
        current_outcomes: [],
      },
    };
  };

  for (let i = 1; i <= 11; i += 1) {
    await stream.append(makeCandidate(i));
  }

  // Simulate power loss corrupting line 11 so repairJsonlTail truncates line 11,
  // leaving JSONL with sequences 1..10 while meta still says next_sequence=12, tail_sequence=11!
  const jsonlPath = path.join(dir, "published", "forecast-inputs.jsonl");
  const lines = (await fs.readFile(jsonlPath, "utf8")).trim().split("\n");
  assert.equal(lines.length, 11);
  await fs.writeFile(
    jsonlPath,
    `${lines.slice(0, 10).join("\n")}\n{"sequence":11,"corrupt_tail":`,
    "utf8",
  );

  // Reopen writer (repaired by JsonlStore.init -> 10 lines remain, meta.next_sequence === 12)
  const store2 = await new JsonlStore(dir, {
    logger: { warn() {}, info() {}, error() {} },
  }).init();
  const stream2 = createForecastInputStream(store2, { retainedInputs: 64 });
  assert.equal(await stream2.getCursor(), 11);

  // Append next forecast -> receives monotonic sequence 12 without throwing!
  const nextRes = await stream2.append(makeCandidate(12));
  assert.equal(nextRes.inserted, true);
  assert.equal(nextRes.input.sequence, 12);

  // Verify forecaster-web + ForecasterClient handle the sparse gap [1..10, 12] cleanly!
  const reader = createPublishedReader(dir);
  const server = http.createServer(createRequestHandler({ publishedReader: reader, config }));
  await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
  t.after(() => new Promise((resolve) => server.close(resolve)));
  const client = new ForecasterClient({ apiBase: `http://127.0.0.1:${server.address().port}` });

  const pageFrom10 = await client.getForecastInputs(10, { horizonHours: [4] });
  assert.equal(pageFrom10.inputs.length, 1);
  assert.equal(pageFrom10.inputs[0].sequence, 12);
  assert.equal(pageFrom10.cursor, "12");
});

// ---------------------------------------------------------------------------
// Item 11: Authority announcement deduplication across signal re-extraction
// ---------------------------------------------------------------------------
test("Item 11: authority announcements deduplicate across signal_ref changes for same evidence root and substantive window while emitting real changes", async (t) => {
  const dir = await fs.mkdtemp(path.join(os.tmpdir(), "reset-rev-auth-dedup-"));
  t.after(() => fs.rm(dir, { recursive: true, force: true }));
  const config = await loadConfig({
    overrides: {
      runtime: {
        data_dir: dir,
        public_base_url: "https://codexreset.example",
        publication: { enabled: true },
      },
    },
  });
  const store = await new JsonlStore(dir).init();
  const ledger = createPublicationLedger(store);

  const range1 = halfOpenRange(
    "2026-08-10T02:00:00.000Z",
    "2026-08-10T06:00:00.000Z",
    "interval_observed",
    "test",
  );
  const sigOld = {
    record_id: "sig_extractor_v1",
    revision: 1,
    data: {
      claim: { phase: "scheduled", asserted_time_range: range1 },
      provenance: {
        independence_group_id: "ind_tibo_tweet_999",
        root_evidence_id: "x_post:999",
      },
    },
  };
  const sigNewSameWindow = {
    record_id: "sig_extractor_v2",
    revision: 1,
    data: {
      claim: { phase: "scheduled", asserted_time_range: range1 },
      provenance: {
        independence_group_id: "ind_tibo_tweet_999",
        root_evidence_id: "x_post:999",
      },
    },
  };
  const sigNewPhaseChanged = {
    record_id: "sig_extractor_v2_started",
    revision: 1,
    data: {
      claim: { phase: "started", asserted_time_range: range1 },
      provenance: {
        independence_group_id: "ind_tibo_tweet_999",
        root_evidence_id: "x_post:999",
      },
    },
  };
  const signalMap = new Map([
    ["sig_extractor_v1@1", sigOld],
    ["sig_extractor_v2@1", sigNewSameWindow],
    ["sig_extractor_v2_started@1", sigNewPhaseChanged],
  ]);

  const makeSnap = (predId, signalRef, phase) => {
    const start = new Date("2026-08-10T01:00:00.000Z");
    const pred = {
      record_id: predId,
      revision: 1,
      data: {
        issued_at: "2026-08-10T00:10:00.000Z",
        knowledge_cutoff: "2026-08-10T00:10:00.000Z",
        horizon: { start: start.toISOString(), end: addHours(start, 168).toISOString() },
        no_reset_probability: 0.4,
        slots: Array.from({ length: 168 }, (_, i) => ({
          start: addHours(start, i).toISOString(),
          end: addHours(start, i + 1).toISOString(),
          hazard: 0.01,
          rolling_4h_probability: 0.04,
          reset_by_end_probability: 1 - (1 - 0.01) ** (i + 1),
        })),
        authority_conditioning: {
          applied: true,
          phase,
          signal_ref: signalRef,
          asserted_time_range: range1,
        },
      },
    };
    return {
      prediction_ref: { record_id: pred.record_id, revision: pred.revision },
      prediction_hash: hashLabel(pred),
      prediction: pred,
      readiness: {
        serving_ready: true,
        synthetic_only: false,
        serving_stage: "validated",
        current_forecast: { status: "fresh" },
      },
    };
  };

  const projector = createPublicationProjector({
    store,
    config,
    ledger,
    loadOutcomes: async () => [],
    resolveSignal: (ref) => signalMap.get(`${ref.record_id}@${ref.revision}`) ?? null,
  });

  // Initialize baseline state without authority window
  await projector.project({
    snapshot: {
      ...makeSnap("pred_0", null, null),
      prediction: {
        ...makeSnap("pred_0", null, null).prediction,
        data: {
          ...makeSnap("pred_0", null, null).prediction.data,
          authority_conditioning: { applied: false, signal_ref: null, asserted_time_range: null },
        },
      },
    },
    emittedAt: "2026-08-10T00:11:00.000Z",
  });
  // Patch prediction_hash for baseline init cleanly via direct state write simulating v1 state
  await store.writeState("publication-projection", {
    schema_version: "publication-projection-state/1",
    initialized_at: "2026-08-10T00:00:00.000Z",
    updated_at: "2026-08-10T00:00:00.000Z",
    policy_hash: `sha256:${"a".repeat(64)}`,
    outcomes: {},
    seen_authority_signal_refs: [],
    active_authority_signal_ref: null,
    probability_watch: { active: false },
    last_prediction_ref: null,
  });

  // 1. Emit initial authority event with sig_extractor_v1@1
  const first = await projector.project({
    snapshot: makeSnap("pred_1", { record_id: "sig_extractor_v1", revision: 1 }, "scheduled"),
    emittedAt: "2026-08-10T00:15:00.000Z",
  });
  assert.equal(first.events.length, 1);
  assert.equal(first.events[0].event_type, "forecast.authority_window.opened.v1");
  assert.deepEqual(first.events[0].source.signal_ref, {
    record_id: "sig_extractor_v1",
    revision: 1,
  });
  assert.ok(first.events[0].entity_key.startsWith("authority_window:root:ind_tibo_tweet_999:"));

  // 2. Re-extracted signal ID (sig_extractor_v2@1) for same root + phase + window -> ZERO duplicate!
  const dupSameRoot = await projector.project({
    snapshot: makeSnap("pred_2", { record_id: "sig_extractor_v2", revision: 1 }, "scheduled"),
    emittedAt: "2026-08-10T00:25:00.000Z",
  });
  assert.deepEqual(dupSameRoot.events, []);

  // 3. Simulate migrated v1 state that only had seen_authority_signal_refs (no seen_authority_fingerprints)
  await store.writeState("publication-projection", {
    schema_version: "publication-projection-state/1",
    initialized_at: "2026-08-10T00:00:00.000Z",
    updated_at: "2026-08-10T00:15:00.000Z",
    policy_hash: `sha256:${"a".repeat(64)}`,
    outcomes: {},
    seen_authority_signal_refs: ["sig_extractor_v1@1"],
    active_authority_signal_ref: "sig_extractor_v1@1",
    probability_watch: { active: false },
    last_prediction_ref: "pred_1@1",
  });
  const dupFromMigratedV1 = await projector.project({
    snapshot: makeSnap("pred_3", { record_id: "sig_extractor_v2", revision: 1 }, "scheduled"),
    emittedAt: "2026-08-10T00:35:00.000Z",
  });
  assert.deepEqual(dupFromMigratedV1.events, []);

  // 4. Legitimate phase transition (scheduled -> started) emits a new event!
  const phaseChanged = await projector.project({
    snapshot: makeSnap(
      "pred_4",
      { record_id: "sig_extractor_v2_started", revision: 1 },
      "started",
    ),
    emittedAt: "2026-08-10T00:45:00.000Z",
  });
  assert.equal(phaseChanged.events.length, 1);
  assert.deepEqual(phaseChanged.events[0].source.signal_ref, {
    record_id: "sig_extractor_v2_started",
    revision: 1,
  });
});

// ---------------------------------------------------------------------------
// Item 12: visibilityKey includes raw_observation revision visibility
// ---------------------------------------------------------------------------
test("Item 12: feature visibilityKey changes when a raw_observation revision becomes visible at a later cutoff", async () => {
  const config = await loadConfig();
  const obsV1 = rawObservationFromItem({
    provider_item_id: "inc_1",
    canonical_url: "https://x.com/thsottiaux/status/9001",
    published_at: "2026-07-10T00:00:00.000Z",
    author: {
      provider_author_id: "tibo-1",
      identity_id: "person_tibo_sottiaux",
      display_handle: "@thsottiaux",
    },
    native_relations: [],
    content: { media_type: "text/plain", text: "Codex outage", language: "en" },
  }, {
    providerName: "x",
    providerVersion: "test",
    config: config.providers.x,
    firstSeenAt: "2026-07-10T00:05:00.000Z",
    fetchedAt: "2026-07-10T00:05:00.000Z",
  });
  const obsV2 = {
    ...structuredClone(obsV1),
    revision: 2,
    supersedes: recordRef(obsV1),
    created_at: "2026-07-12T00:00:00.000Z",
    data: {
      ...structuredClone(obsV1.data),
      published_at: "2026-07-11T23:00:00.000Z",
      fetched_at: "2026-07-12T00:00:00.000Z",
    },
  };
  const signal = createRecord({
    recordType: "normalized_signal",
    naturalKey: "sig_inc_1",
    createdAt: "2026-07-10T00:06:00.000Z",
    producer: producer("rule-claim-extractor", config.extractor.model_version),
    data: {
      observation_refs: [recordRef(obsV1)],
      available_at: "2026-07-10T00:06:00.000Z",
      taxonomy_version: config.taxonomy_version,
      claim: {
        event_type: "incident",
        phase: "started",
        stance: "supports",
        scope: config.target,
        asserted_time_range: null,
        author_certainty: "explicit",
      },
      provenance: {
        source_identity_id: "person_tibo_sottiaux",
        source_role: "product_lead",
        root_evidence_id: "x_post:9001",
        derivation: "primary_statement",
        independence_group_id: "ind_inc_1",
        feature_eligible: true,
        selection_bias: null,
      },
      extraction: {
        model: config.extractor.model,
        model_version: config.extractor.model_version,
        prompt_version: config.extractor.prompt_version,
        confidence: 0.9,
      },
    },
  });

  // Note: signal references obsV1; obsV2 becomes visible at 2026-07-12T00:00:00Z
  const shared = {
    config,
    signals: [signal],
    outcomes: [],
    observations: [obsV1, obsV2],
    confirmationIdentityIds: new Set(["person_tibo_sottiaux"]),
    expectedExtractor: null,
    targetScope: config.target,
  };
  const ctxBefore = prepareAsOfFeatureContext({
    ...shared,
    knowledgeCutoff: "2026-07-11T12:00:00.000Z",
  });
  const ctxAfter = prepareAsOfFeatureContext({
    ...shared,
    knowledgeCutoff: "2026-07-12T01:00:00.000Z",
  });
  assert.notEqual(
    ctxBefore.visibilityKey,
    ctxAfter.visibilityKey,
    "visibilityKey must include visible raw_observation revisions",
  );
});

// ---------------------------------------------------------------------------
// Item 13: Online vs offline authority allocation parity across 168h boundary
// ---------------------------------------------------------------------------
test("Item 13: online forecast matches offline full-window allocation bit-for-bit when authority window crosses 168h boundary", async (t) => {
  const { store, config, now, bundleDir } = await seedTrainedStore(t);
  await publishModelBundle(store, config, { bundleDir, now, forceProvisional: true });

  const cutoff = addHours(now, 1);
  const horizonStart = addHours(cutoff, 0); // already on hour boundary
  // Authority asserted window straddles hour 168: [horizonStart + 160h, horizonStart + 184h)
  const assertedStart = addHours(horizonStart, 160);
  const assertedEnd = addHours(horizonStart, 184);
  const authObs = rawObservationFromItem({
    provider_item_id: "auth_cross_168",
    canonical_url: "https://x.com/thsottiaux/status/777888",
    published_at: addHours(cutoff, -0.5).toISOString(),
    author: {
      provider_author_id: "tibo-1",
      identity_id: "person_tibo_sottiaux",
      display_handle: "@thsottiaux",
    },
    native_relations: [],
    content: {
      media_type: "text/plain",
      text: "We plan to reset Codex usage limits next week.",
      language: "en",
    },
  }, {
    providerName: "x",
    providerVersion: "test",
    config: config.providers.x,
    firstSeenAt: addHours(cutoff, -0.25).toISOString(),
    fetchedAt: addHours(cutoff, -0.25).toISOString(),
  });
  await store.append(authObs);
  const authSignal = createRecord({
    recordType: "normalized_signal",
    naturalKey: "auth_cross_168_sig",
    createdAt: addHours(cutoff, -0.2).toISOString(),
    producer: producer("rule-claim-extractor", config.extractor.model_version),
    data: {
      observation_refs: [recordRef(authObs)],
      available_at: addHours(cutoff, -0.2).toISOString(),
      taxonomy_version: config.taxonomy_version,
      claim: {
        event_type: "quota_reset",
        phase: "scheduled",
        stance: "supports",
        scope: config.target,
        asserted_time_range: halfOpenRange(
          assertedStart,
          assertedEnd,
          "interval_observed",
          "cross-168h authority window",
        ),
        author_certainty: "explicit",
      },
      provenance: {
        source_identity_id: "person_tibo_sottiaux",
        source_role: "product_lead",
        root_evidence_id: "x_post:777888",
        derivation: "primary_statement",
        independence_group_id: "ind_auth_cross_168",
        feature_eligible: true,
        selection_bias: null,
      },
      extraction: {
        model: config.extractor.model,
        model_version: config.extractor.model_version,
        prompt_version: config.extractor.prompt_version,
        semantic_policy_hash: (await import("../src/core/extractor-contract.mjs"))
          .extractorContract(config).semantic_policy_hash,
        confidence: 0.95,
      },
    },
  });
  await store.append(authSignal);

  const activeModel = await store.readActiveModel();
  const online = await generateInMemoryForecast(store, config, {
    model: activeModel,
    knowledgeCutoff: cutoff,
    horizonStart,
    clock: () => cutoff,
    enforceGuard: false,
  });
  assert.equal(online.prediction.data.authority_conditioning.applied, true);
  assert.equal(online.prediction.data.slots.length, 168);

  // Reference offline full-window allocation (184 slots total, output trimmed to 168)
  const fullBuilt = await buildInMemoryForecastFeatures(store, config, {
    knowledgeCutoff: cutoff,
    horizonStart,
    horizonHours: 184,
  });
  const allEntries = fullBuilt.slots.map((slot) => ({
    start: slot.target.start,
    end: slot.target.end,
    hazard: predictAnyModelHazard(activeModel, slot.row).probability,
    interval80: null,
  }));
  const offlineFullAlloc = applyAuthorityTimingMixture({
    hazardEntries: allEntries.slice(0, 168),
    allocationHazardEntries: allEntries,
    assertedTimeRange: authSignal.data.claim.asserted_time_range,
    phase: "scheduled",
    priorReliability: config.model.authority_timing.phase_reliability.scheduled,
    baselinePower: config.model.authority_timing.within_window_baseline_power,
    signalRef: recordRef(authSignal),
  }).hazardEntries;

  const naiveTruncatedAlloc = applyAuthorityTimingMixture({
    hazardEntries: allEntries.slice(0, 168),
    allocationHazardEntries: allEntries.slice(0, 168),
    assertedTimeRange: authSignal.data.claim.asserted_time_range,
    phase: "scheduled",
    priorReliability: config.model.authority_timing.phase_reliability.scheduled,
    baselinePower: config.model.authority_timing.within_window_baseline_power,
    signalRef: recordRef(authSignal),
  }).hazardEntries;

  // Online must match offline full-window allocation bit-for-bit across all 168 slots
  let maxDiffOffline = 0;
  let maxDiffNaive = 0;
  for (let i = 0; i < 168; i += 1) {
    maxDiffOffline = Math.max(
      maxDiffOffline,
      Math.abs(online.prediction.data.slots[i].hazard - offlineFullAlloc[i].hazard),
    );
    maxDiffNaive = Math.max(
      maxDiffNaive,
      Math.abs(online.prediction.data.slots[i].hazard - naiveTruncatedAlloc[i].hazard),
    );
  }
  assert.ok(
    maxDiffOffline < 1e-12,
    `online vs offline full-window allocation diverged by ${maxDiffOffline}`,
  );
  assert.ok(
    maxDiffNaive > 1e-6,
    `expected full-window tempered allocation to differ from naive 168h uniform fallback (diff=${maxDiffNaive})`,
  );
});

// ---------------------------------------------------------------------------
// Item 14: Deep validateModelBundle, publish gates, & zero-tearing atomic switch
// ---------------------------------------------------------------------------
test("Item 14: validateModelBundle deep checks, validated-model regression/downgrade gates, and atomic zero-tearing bundle activation", async (t) => {
  const { dir, store, config, now, bundleDir } = await seedTrainedStore(t, { days: 84 });

  // Helper to clone bundleDir and mutate files for validation/gate tests
  async function cloneBundle(suffix, mutate) {
    const dest = path.join(dir, `bundle-${suffix}`);
    await fs.cp(bundleDir, dest, { recursive: true });
    const manifest = JSON.parse(await fs.readFile(path.join(dest, "manifest.json"), "utf8"));
    const model = JSON.parse(await fs.readFile(path.join(dest, "model.json"), "utf8"));
    const evalSum = JSON.parse(await fs.readFile(path.join(dest, "evaluation-summary.json"), "utf8"));
    const cal = JSON.parse(await fs.readFile(path.join(dest, "calibration-profiles.json"), "utf8"));
    await mutate({ manifest, model, evalSum, cal });
    await writeJson(path.join(dest, "manifest.json"), manifest);
    await writeJson(path.join(dest, "model.json"), model);
    await writeJson(path.join(dest, "evaluation-summary.json"), evalSum);
    await writeJson(path.join(dest, "calibration-profiles.json"), cal);
    return dest;
  }

  // A. Deep validation rejections
  const noFamily = await cloneBundle("no-family", ({ manifest, model, evalSum, cal }) => {
    delete model.family;
    model.artifact_hash = computePortableModelHash(model);
    manifest.artifact_hash = model.artifact_hash;
    evalSum.model.artifact_hash = model.artifact_hash;
    cal.artifact_hash = model.artifact_hash;
  });
  await assert.rejects(validateModelBundle(noFamily, config), /family is required/);

  const wrongEvalContract = await cloneBundle("bad-eval-contract", ({ evalSum }) => {
    evalSum.provenance.evaluation_contract_hash = `sha256:${"0".repeat(64)}`;
  });
  await assert.rejects(
    validateModelBundle(wrongEvalContract, config),
    /evaluation_contract_hash/,
  );

  const fakeValidated = await cloneBundle("fake-validated", ({ manifest, model, evalSum, cal }) => {
    model.validation_status = "validated";
    model.artifact_hash = computePortableModelHash(model);
    manifest.validation_status = "validated";
    manifest.artifact_hash = model.artifact_hash;
    evalSum.validation_status = "validated";
    evalSum.model.artifact_hash = model.artifact_hash;
    evalSum.gate.passed = false;
    cal.artifact_hash = model.artifact_hash;
  });
  await assert.rejects(
    validateModelBundle(fakeValidated, config),
    /gate\.passed === true/,
  );

  const badCalHorizon = await cloneBundle("bad-cal", ({ cal }) => {
    cal.horizons["4"] = { schema_version: "broken" };
  });
  await assert.rejects(
    validateModelBundle(badCalHorizon, config),
    /horizon 4h/,
  );

  // B. Provisional minimum_outcomes gate
  const lowOutcomesConfig = await loadConfig({
    overrides: {
      runtime: {
        ...config.runtime,
        provisional_bootstrap: { enabled: true, minimum_outcomes: 999 },
      },
      model: config.model,
    },
  });
  const provBundle = await cloneBundle("prov-low", ({ manifest, model, evalSum, cal }) => {
    model.validation_status = "provisional";
    model.artifact_hash = computePortableModelHash(model);
    manifest.validation_status = "provisional";
    manifest.artifact_hash = model.artifact_hash;
    evalSum.validation_status = "provisional";
    evalSum.model.artifact_hash = model.artifact_hash;
    cal.artifact_hash = model.artifact_hash;
  });
  const blockedLow = await publishModelBundle(store, lowOutcomesConfig, {
    bundleDir: provBundle,
    now,
  });
  assert.equal(blockedLow.published, false);
  assert.equal(blockedLow.reason, "provisional_model_insufficient_outcomes");

  // C. Publish validated Bundle A (good Brier/ECE) -> then verify downgrade & regression protection + atomic switch to Bundle B
  const validatedA = await cloneBundle("val-a", ({ manifest, model, evalSum, cal }) => {
    model.validation_status = "validated";
    model.model_version = "reset-model/0.3.2-validatedA001";
    model.artifact_hash = computePortableModelHash(model);
    manifest.validation_status = "validated";
    manifest.model_version = model.model_version;
    manifest.artifact_hash = model.artifact_hash;
    evalSum.validation_status = "validated";
    evalSum.model.model_version = model.model_version;
    evalSum.model.artifact_hash = model.artifact_hash;
    evalSum.metrics.evaluated_windows = 500;
    evalSum.metrics.evaluated_events = 10;
    evalSum.metrics.brier_score = 0.05;
    evalSum.metrics.expected_calibration_error = 0.02;
    evalSum.gate.passed = true;
    cal.model_version = model.model_version;
    cal.artifact_hash = model.artifact_hash;
    cal.horizons["4"].sample_count = 111;
  });
  const pubA = await publishModelBundle(store, config, { bundleDir: validatedA, now });
  assert.equal(pubA.published, true);
  await collectAndProject(store, config, { now, collect: false, process: false });

  // Downgrade validated -> provisional rejected by default
  const downgradeBlocked = await publishModelBundle(store, config, {
    bundleDir: provBundle,
    now,
    forceProvisional: true,
  });
  assert.equal(downgradeBlocked.published, false);
  assert.equal(downgradeBlocked.reason, "cannot_replace_validated_model_with_provisional");

  // Worse Brier on same folds rejected by default
  const worseBrier = await cloneBundle("val-worse", ({ manifest, model, evalSum, cal }) => {
    model.validation_status = "validated";
    model.model_version = "reset-model/0.3.2-validatedWorse";
    model.artifact_hash = computePortableModelHash(model);
    manifest.validation_status = "validated";
    manifest.model_version = model.model_version;
    manifest.artifact_hash = model.artifact_hash;
    evalSum.validation_status = "validated";
    evalSum.model.model_version = model.model_version;
    evalSum.model.artifact_hash = model.artifact_hash;
    evalSum.metrics.evaluated_windows = 500;
    evalSum.metrics.evaluated_events = 10;
    evalSum.metrics.brier_score = 0.09; // worse than 0.05!
    evalSum.metrics.expected_calibration_error = 0.02;
    evalSum.gate.passed = true;
    cal.model_version = model.model_version;
    cal.artifact_hash = model.artifact_hash;
  });
  const regBlocked = await publishModelBundle(store, config, { bundleDir: worseBrier, now });
  assert.equal(regBlocked.published, false);
  assert.equal(regBlocked.reason, "challenger_regressed_brier");

  // Better validated Bundle B succeeds; BEFORE collector runs, web STILL serves Bundle A calibration (ZERO TEARING!)
  const validatedB = await cloneBundle("val-b", ({ manifest, model, evalSum, cal }) => {
    model.validation_status = "validated";
    model.model_version = "reset-model/0.3.2-validatedB002";
    model.artifact_hash = computePortableModelHash(model);
    manifest.validation_status = "validated";
    manifest.model_version = model.model_version;
    manifest.artifact_hash = model.artifact_hash;
    evalSum.validation_status = "validated";
    evalSum.model.model_version = model.model_version;
    evalSum.model.artifact_hash = model.artifact_hash;
    evalSum.metrics.evaluated_windows = 500;
    evalSum.metrics.evaluated_events = 10;
    evalSum.metrics.brier_score = 0.04; // better than 0.05!
    evalSum.metrics.expected_calibration_error = 0.015;
    evalSum.gate.passed = true;
    cal.model_version = model.model_version;
    cal.artifact_hash = model.artifact_hash;
    cal.horizons["4"].sample_count = 222;
  });
  const pubB = await publishModelBundle(store, config, { bundleDir: validatedB, now });
  assert.equal(pubB.published, true);

  const reader = createPublishedReader(dir);
  // Before collector tick, serving-snapshot still points to Bundle A -> calibration MUST still be Bundle A (111), NOT Bundle B (222)!
  const snapBefore = await reader.readServingSnapshot();
  assert.equal(snapBefore.active_model_artifact_hash, pubA.model.artifact_hash);
  const calBefore = await reader.calibrationProvider.get(4);
  assert.equal(calBefore.sample_count, 111);

  // After collector tick, serving-snapshot switches atomically to Bundle B -> forecast, evaluation, AND calibration are all Bundle B!
  await collectAndProject(store, config, {
    now: addHours(now, 0.2),
    collect: false,
    process: false,
  });
  const snapAfter = await reader.readServingSnapshot();
  assert.equal(snapAfter.active_model_artifact_hash, pubB.model.artifact_hash);
  assert.equal(snapAfter.evaluation_result.evaluation.model.artifact_hash, pubB.model.artifact_hash);
  const calAfter = await reader.calibrationProvider.get(4);
  assert.equal(calAfter.sample_count, 222);
});

// ---------------------------------------------------------------------------
// Item 15: Single coverage blob verification per collector round & train_external.py accuracy
// ---------------------------------------------------------------------------
test("Item 15: collector verifies coverage blobs once per round and train_external.py hashes actual training features and reports actual linear solver backend", async (t) => {
  const { dir, store, config, now, datasetDir, bundleDir } = await seedTrainedStore(t);
  await publishModelBundle(store, config, { bundleDir, now, forceProvisional: true });

  // Count readBlob calls per blob ref during a single collector round
  const blobReads = new Map();
  const originalReadBlob = store.readBlob.bind(store);
  store.readBlob = async (ref) => {
    blobReads.set(ref, (blobReads.get(ref) ?? 0) + 1);
    return originalReadBlob(ref);
  };
  await collectAndProject(store, config, {
    now,
    collect: false,
    process: false,
  });
  assert.ok(blobReads.size > 0, "expected coverage evidence blobs to be verified");
  for (const [ref, count] of blobReads.entries()) {
    assert.equal(
      count,
      1,
      `coverage blob ${ref} should be verified once per round, got ${count}`,
    );
  }

  // train_external.py: actual compute_backend & content-sensitive training_data_hash
  const dsCopy = path.join(dir, "dataset-mutated");
  await fs.cp(datasetDir, dsCopy, { recursive: true });
  const trainPath = path.join(dsCopy, "train_dataset.json");
  const trainDoc = JSON.parse(await fs.readFile(trainPath, "utf8"));
  // Change a single feature value without changing negative_count or event_count
  trainDoc.negative_examples[0].row[0] += 0.12345;
  await writeJson(trainPath, trainDoc);

  const outA = path.join(dir, "py-lin-a");
  const outB = path.join(dir, "py-lin-b");
  const [{ stdout: repA }, { stdout: repB }] = await Promise.all([
    execFileAsync("python3", [
      PYTHON_TRAINER,
      "--dataset",
      datasetDir,
      "--output",
      outA,
      "--arch",
      "linear",
      "--epochs",
      "50",
    ]),
    execFileAsync("python3", [
      PYTHON_TRAINER,
      "--dataset",
      dsCopy,
      "--output",
      outB,
      "--arch",
      "linear",
      "--epochs",
      "50",
    ]),
  ]);
  const parsedA = JSON.parse(repA);
  const parsedB = JSON.parse(repB);
  assert.ok(
    ["python-numpy-cpu", "python-stdlib-cpu"].includes(parsedA.compute_backend),
    `linear ridge solver must report actual CPU backend, got ${parsedA.compute_backend}`,
  );
  const modelA = JSON.parse(await fs.readFile(path.join(outA, "model.json"), "utf8"));
  const modelB = JSON.parse(await fs.readFile(path.join(outB, "model.json"), "utf8"));
  assert.equal(modelA.compute_backend, parsedA.compute_backend);
  assert.notEqual(
    modelA.training_data_hash,
    modelB.training_data_hash,
    "training_data_hash must hash actual training sample features/exposures, not only counts",
  );
});
