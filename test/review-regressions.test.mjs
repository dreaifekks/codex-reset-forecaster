import assert from "node:assert/strict";
import { execFile, spawn } from "node:child_process";
import fs from "node:fs/promises";
import http from "node:http";
import os from "node:os";
import path from "node:path";
import test, { after } from "node:test";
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
import { evaluationContractHash, modelContractHash } from "../src/model/contract.mjs";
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
import {
  collectAndProject,
  createActiveModelLoader,
} from "../src/pipeline/collect-and-project.mjs";
import { processRecords } from "../src/pipeline/run.mjs";
import { FixtureProvider } from "../src/providers/fixture-provider.mjs";
import { rawObservationFromItem } from "../src/providers/raw.mjs";
import { DeliveryStore } from "../src/store/delivery-store.mjs";
import { startScheduler } from "../src/runtime/scheduler.mjs";
import { repairJsonlTail } from "../src/store/jsonl-repair.mjs";
import { SqliteStore } from "../src/store/sqlite-store.mjs";
import { createPublishedReader } from "../src/store/published-reader.mjs";
import { ForecasterClient } from "../src/telegram/client.mjs";
import { createRequestHandler } from "../src/web/app.mjs";
import { createWebPushRuntime } from "../src/web-push/runtime.mjs";

const execFileAsync = promisify(execFile);
const CLI_PATH = path.join(projectRoot, "src", "cli.mjs");
const COLLECTOR_PATH = path.join(projectRoot, "src", "collector.mjs");

async function writeJson(filePath, value, mode = null) {
  await fs.mkdir(path.dirname(filePath), { recursive: true });
  await fs.writeFile(
    filePath,
    `${JSON.stringify(value, null, 2)}\n`,
    mode === null ? "utf8" : { encoding: "utf8", mode },
  );
  if (mode !== null) await fs.chmod(filePath, mode);
}

const seedTemplateCache = new Map();
const seedTemplateDirs = [];
after(async () => {
  await Promise.all(
    seedTemplateDirs.map((d) => fs.rm(d, { recursive: true, force: true })),
  );
});

function buildSeedConfig(dir, extraOverrides = {}) {
  return loadConfig({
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
}

async function seedTrainedStore(t, { days = 42, extraOverrides = {} } = {}) {
  const now = new Date("2026-07-22T18:00:00.000Z");
  const cacheKey = JSON.stringify({ days, extraOverrides });
  let templatePromise = seedTemplateCache.get(cacheKey);
  if (!templatePromise) {
    templatePromise = (async () => {
      const tplDir = await fs.mkdtemp(path.join(os.tmpdir(), "reset-rev-seed-tpl-"));
      seedTemplateDirs.push(tplDir);
      const tplConfig = await buildSeedConfig(tplDir, extraOverrides);
      const tplStore = await new SqliteStore(tplDir).init();
      try {
        await new FixtureProvider({
          items: generateDemoHistory({ now, days }),
          name: "demo",
          now: () => now,
        }).collect(tplStore);
        await processRecords(tplStore, tplConfig, { now });

        const tplDatasetDir = path.join(tplDir, "tmp-dataset");
        const tplBundleDir = path.join(tplDir, "tmp-bundle");
        await exportTrainingBundle(tplStore, tplConfig, { outputDir: tplDatasetDir, now });
        const tplTrained = await trainModelBundleFromDataset({
          datasetDir: tplDatasetDir,
          outputDir: tplBundleDir,
          now,
        });
        return { tplDir, tplTrained };
      } finally {
        tplStore.close();
      }
    })();
    seedTemplateCache.set(cacheKey, templatePromise);
  }

  const { tplDir, tplTrained } = await templatePromise;
  const dir = await fs.mkdtemp(path.join(os.tmpdir(), "reset-rev-seed-"));
  t.after(() => fs.rm(dir, { recursive: true, force: true }));
  await fs.cp(tplDir, dir, { recursive: true });
  const config = await buildSeedConfig(dir, extraOverrides);
  const store = await new SqliteStore(dir).init();
  t.after(() => store.close?.());
  const datasetDir = path.join(dir, "tmp-dataset");
  const bundleDir = path.join(dir, "tmp-bundle");
  const trained = structuredClone(tplTrained);
  if (trained && typeof trained === "object") {
    if ("output_dir" in trained) trained.output_dir = bundleDir;
    if ("bundle_dir" in trained) trained.bundle_dir = bundleDir;
    if ("dataset_dir" in trained) trained.dataset_dir = datasetDir;
  }
  return {
    dir,
    store,
    config,
    now,
    datasetDir,
    bundleDir,
    trained,
  };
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
    RESET_SEMANTIC_ASSISTANCE_ENABLED: "true",
    RESET_SEMANTIC_ASSISTANCE_BASE_URL: "https://tokenflux.dev/v1",
    RESET_SEMANTIC_ASSISTANCE_MODEL: "deepseek-flash",
    RESET_SEMANTIC_ASSISTANCE_TOKEN_FILE: "/run/secrets/semantic-assistance-token",
    RSSHUB_BASE_URL: "https://rss.dreaife.tokyo",
    HISTORICAL_MONITOR_ENABLED: "true",
    HISTORICAL_MONITOR_URL: "https://codex-resets.com/",
  };
  // Exact compose.yaml forecaster-web environment: NO provider secret files, NO LLM URLs
  const webEnv = {
    ...process.env,
    RESET_CONFIG: configPath,
    RESET_DATA_DIR: dir,
    RESET_PUBLIC_BASE_URL: "https://codexreset.dreaife.tokyo",
    RESET_PUBLICATION_ENABLED: "true",
    RESET_SEMANTIC_ASSISTANCE_ENABLED: "true",
    RESET_SEMANTIC_ASSISTANCE_MODEL: "deepseek-flash",
    HISTORICAL_MONITOR_ENABLED: "true",
    HISTORICAL_MONITOR_URL: "https://codex-resets.com/",
    RSSHUB_BASE_URL: "https://rss.dreaife.tokyo",
    WEB_PUSH_ENABLED: "false",
    WEB_PUSH_VAPID_KEYS_FILE: "/run/secrets/web-push-vapid.json",
  };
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

  // Wait for startup log (up to 2s) plus 250ms alive check (>4x the ~60ms premature-exit regression).
  await new Promise((resolve) => {
    if (/forecaster-collector started/.test(stdout)) {
      resolve();
      return;
    }
    const timer = setTimeout(resolve, 2000);
    const onData = () => {
      if (/forecaster-collector started/.test(stdout)) {
        clearTimeout(timer);
        child.stdout.off("data", onData);
        resolve();
      }
    };
    child.stdout.on("data", onData);
    child.once("exit", () => {
      clearTimeout(timer);
      child.stdout.off("data", onData);
      resolve();
    });
  });
  await new Promise((resolve) => setTimeout(resolve, 250));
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

  const store = await new SqliteStore(dir).init();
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
// Item 4: SqliteStore({ readOnly: true }) & read-only CLI commands on RO data_dir
// ---------------------------------------------------------------------------
test("Item 4: SqliteStore readOnly mode and read-only CLI commands never mutate disk on 0o555 canonical/", async (t) => {
  const { dir, store, config, now, datasetDir } = await seedTrainedStore(t);
  const dbPath = store.dbPath;
  store.close();
  const originalDbBytes = await fs.readFile(dbPath);

  // Lock down canonical/ & db file read-only at OS level
  const restorePerms = async () => {
    await fs.chmod(dir, 0o755).catch(() => {});
    await fs.chmod(path.join(dir, "canonical"), 0o755).catch(() => {});
    await fs.chmod(dbPath, 0o644).catch(() => {});
  };
  await fs.chmod(dbPath, 0o444);
  await fs.chmod(path.join(dir, "canonical"), 0o555);
  try {
    const roStore = await new SqliteStore(dir, {
      readOnly: true,
      logger: { warn() {}, info() {}, error() {} },
    }).init();
    try {
      const obs = await roStore.all("raw_observation");
      assert.ok(obs.length > 0);
      await assert.rejects(roStore.writeState("should-fail", {}), /read-only/);
    } finally {
      roStore.close();
    }

    // Disk database must remain completely untouched
    assert.deepEqual(await fs.readFile(dbPath), originalDbBytes);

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
    assert.deepEqual(await fs.readFile(dbPath), originalDbBytes);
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
  const store = await new SqliteStore(dir).init();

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
  const store = await new SqliteStore(dir).init();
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

  // Reopen writer (repaired by SqliteStore.init -> 10 lines remain, meta.next_sequence === 12)
  const store2 = await new SqliteStore(dir, {
    logger: { warn() {}, info() {}, error() {} },
  }).init();
  const stream2 = createForecastInputStream(store2, { retainedInputs: 64 });
  assert.equal(await stream2.getCursor(), 11);

  // Before seq 12 arrives (tail=11 missing), after=10 triggers 409 retention_gap with cursor=11
  await assert.rejects(
    stream2.listAfter(10),
    (err) => err.code === "forecast_input_cursor_reset_required" &&
      err.reason === "retention_gap" &&
      err.cursor === 11,
  );

  // Append next forecast -> receives monotonic sequence 12 without throwing!
  const nextRes = await stream2.append(makeCandidate(12));
  assert.equal(nextRes.inserted, true);
  assert.equal(nextRes.input.sequence, 12);

  // Verify forecaster-web + ForecasterClient return 409 retention_gap (cursor=12) across gap [1..10, 12]
  // so Telegram Bot / Web Push silently rebaseline instead of skipping seq 11!
  const reader = createPublishedReader(dir);
  const server = http.createServer(createRequestHandler({ publishedReader: reader, config }));
  await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
  t.after(() => new Promise((resolve) => server.close(resolve)));
  const client = new ForecasterClient({ apiBase: `http://127.0.0.1:${server.address().port}` });

  const gapFrom10 = await client.getForecastInputs(10, { horizonHours: [4] });
  assert.equal(gapFrom10.resetRequired, true);
  assert.equal(gapFrom10.resetReason, "retention_gap");
  assert.equal(gapFrom10.cursor, "12");

  const gapFrom9 = await client.getForecastInputs(9, { horizonHours: [4] });
  assert.equal(gapFrom9.resetRequired, true);
  assert.equal(gapFrom9.resetReason, "retention_gap");
  assert.equal(gapFrom9.cursor, "12");

  // Caught-up cursor 12 returns 200 [], and subsequent contiguous seq 13 streams normally
  const caughtUp12 = await client.getForecastInputs(12, { horizonHours: [4] });
  assert.equal(caughtUp12.resetRequired, false);
  assert.deepEqual(caughtUp12.inputs, []);
  assert.equal(caughtUp12.cursor, "12");

  const next13 = await stream2.append(makeCandidate(13));
  assert.equal(next13.input.sequence, 13);
  const pageFrom12 = await client.getForecastInputs(12, { horizonHours: [4] });
  assert.equal(pageFrom12.resetRequired, false);
  assert.equal(pageFrom12.inputs.length, 1);
  assert.equal(pageFrom12.inputs[0].sequence, 13);
  assert.equal(pageFrom12.cursor, "13");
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
  const store = await new SqliteStore(dir).init();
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
    providerName: "rsshub_x_timeline",
    providerVersion: "test",
    config: config.providers.rsshub_x_timeline,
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
    providerName: "rsshub_x_timeline",
    providerVersion: "test",
    config: config.providers.rsshub_x_timeline,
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

  // B. Minimum outcomes gate
  const provBundle = await cloneBundle("prov-low", ({ manifest, model, evalSum, cal }) => {
    model.validation_status = "provisional";
    model.event_count = 1;
    model.artifact_hash = computePortableModelHash(model);
    manifest.validation_status = "provisional";
    manifest.artifact_hash = model.artifact_hash;
    evalSum.validation_status = "provisional";
    evalSum.model.artifact_hash = model.artifact_hash;
    cal.artifact_hash = model.artifact_hash;
  });
  const blockedLow = await publishModelBundle(store, config, {
    bundleDir: provBundle,
    now,
  });
  assert.equal(blockedLow.published, false);
  assert.equal(blockedLow.reason, "model_insufficient_outcomes");

  const provValidCount = await cloneBundle("prov-ok-count", ({ manifest, model, evalSum, cal }) => {
    model.validation_status = "provisional";
    model.artifact_hash = computePortableModelHash(model);
    manifest.validation_status = "provisional";
    manifest.artifact_hash = model.artifact_hash;
    evalSum.validation_status = "provisional";
    evalSum.model.artifact_hash = model.artifact_hash;
    cal.artifact_hash = model.artifact_hash;
  });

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
    bundleDir: provValidCount,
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
// Item 15: Single coverage blob verification per collector round & content-sensitive training_data_hash
// ---------------------------------------------------------------------------
test("Item 15: collector verifies coverage blobs once per round and Node trainer hashes actual training features", async (t) => {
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

  // Node trainer: content-sensitive training_data_hash
  const dsCopy = path.join(dir, "dataset-mutated");
  await fs.cp(datasetDir, dsCopy, { recursive: true });
  const trainPath = path.join(dsCopy, "train_dataset.json");
  const trainDoc = JSON.parse(await fs.readFile(trainPath, "utf8"));
  trainDoc.negative_examples[0].row[0] += 0.12345;
  await writeJson(trainPath, trainDoc);

  const outA = path.join(dir, "node-lin-a");
  const outB = path.join(dir, "node-lin-b");
  const [resA, resB] = await Promise.all([
    trainModelBundleFromDataset({ datasetDir, outputDir: outA, now }),
    trainModelBundleFromDataset({ datasetDir: dsCopy, outputDir: outB, now }),
  ]);
  assert.equal(resA.model.compute_backend, "node-cpu");
  assert.notEqual(
    resA.model.training_data_hash,
    resB.model.training_data_hash,
    "training_data_hash must hash actual training sample features/exposures, not only counts",
  );
});

// ---------------------------------------------------------------------------
// Round-2 Item 2: Strict '\n' commit boundary across read-only scan and writer repair
// ---------------------------------------------------------------------------
test("Round-2 Item 2: valid JSON without trailing newline is ignored by published-reader identically to repairJsonlTail", async (t) => {
  const dir = await fs.mkdtemp(path.join(os.tmpdir(), "reset-r2-nl-"));
  t.after(() => fs.rm(dir, { recursive: true, force: true }));

  // published-reader treats '\n' as the commit boundary on published/*.jsonl
  const pubEventsPath = path.join(dir, "published", "publication-events.jsonl");
  await fs.mkdir(path.dirname(pubEventsPath), { recursive: true });
  await fs.writeFile(
    pubEventsPath,
    `${JSON.stringify({ sequence: 1, event_id: "pub_1" })}\n${JSON.stringify({ sequence: 2, event_id: "pub_2" })}`,
    "utf8",
  );
  const pubReader = createPublishedReader(dir);
  const pubEvents = await pubReader.publicationLedger.all();
  assert.deepEqual(pubEvents.map((e) => e.sequence), [1]);

  // Writer tail repair truncates the exact same uncommitted line
  const repairResult = await repairJsonlTail(pubEventsPath, {
    backupDir: path.join(dir, "corrupt-tails"),
    logger: { warn() {}, info() {}, error() {} },
  });
  assert.equal(repairResult.repaired, true);
  const repairedEvents = await createPublishedReader(dir).publicationLedger.all();
  assert.deepEqual(repairedEvents.map((e) => e.sequence), [1]);
});

// ---------------------------------------------------------------------------
// Round-2 Item 4: Single-pointer collector bundle load & strict snapshot-bound calibration fallback
// ---------------------------------------------------------------------------
test("Round-2 Item 4: collector pins one active-bundle pointer per load and published-reader rejects mismatched fallback calibration with 503", async (t) => {
  const { dir, store, config, now, bundleDir } = await seedTrainedStore(t, { days: 42 });

  const makeBundle = async (suffix, versionTag, sampleCount) => {
    const dest = path.join(dir, `r2-bundle-${suffix}`);
    await fs.cp(bundleDir, dest, { recursive: true });
    const manifest = JSON.parse(await fs.readFile(path.join(dest, "manifest.json"), "utf8"));
    const model = JSON.parse(await fs.readFile(path.join(dest, "model.json"), "utf8"));
    const evalSum = JSON.parse(await fs.readFile(path.join(dest, "evaluation-summary.json"), "utf8"));
    const cal = JSON.parse(await fs.readFile(path.join(dest, "calibration-profiles.json"), "utf8"));
    model.model_version = `reset-model/0.3.2-${versionTag}`;
    model.artifact_hash = computePortableModelHash(model);
    manifest.model_version = model.model_version;
    manifest.artifact_hash = model.artifact_hash;
    evalSum.model.model_version = model.model_version;
    evalSum.model.artifact_hash = model.artifact_hash;
    cal.model_version = model.model_version;
    cal.artifact_hash = model.artifact_hash;
    cal.horizons["4"].sample_count = sampleCount;
    await writeJson(path.join(dest, "manifest.json"), manifest);
    await writeJson(path.join(dest, "model.json"), model);
    await writeJson(path.join(dest, "evaluation-summary.json"), evalSum);
    await writeJson(path.join(dest, "calibration-profiles.json"), cal);
    return { dest, hash: model.artifact_hash };
  };

  const bundleA = await makeBundle("a", "bundleA000001", 101);
  const bundleB = await makeBundle("b", "bundleB000002", 202);
  const pubA = await publishModelBundle(store, config, { bundleDir: bundleA.dest, now, forceProvisional: true });
  assert.equal(pubA.published, true);
  await collectAndProject(store, config, { now, collect: false, process: false });

  // Publish Bundle B without running collector yet (serving-snapshot still points to Bundle A)
  const pubB = await publishModelBundle(store, config, { bundleDir: bundleB.dest, now, forceProvisional: true });
  assert.equal(pubB.published, true);

  // 4a. Wrap store.readActiveBundlePointer so a 2nd read would flip A -> B; verify collector reads pointer ONCE!
  let pointerReads = 0;
  const wrappedStore = Object.create(store);
  wrappedStore.readActiveBundlePointer = async () => {
    pointerReads += 1;
    return {
      schema_version: "active-model-bundle/1",
      artifact_hash: pointerReads === 1 ? bundleA.hash : bundleB.hash,
    };
  };
  const loader = createActiveModelLoader(wrappedStore);
  const loaded = await loader.load();
  assert.equal(pointerReads, 1);
  assert.equal(loaded.fromBundle, true);
  assert.equal(loaded.model.artifact_hash, bundleA.hash);
  assert.equal(loaded.evaluationSummary.model.artifact_hash, bundleA.hash);

  // 4b. Delete Bundle A's versioned calibration file so published-reader falls back to published/calibration-profiles.json (which holds Bundle B!).
  // Snapshot still points to Bundle A -> published-reader MUST reject mismatched Bundle B calibration and return 503!
  await fs.rm(path.join(dir, "models", "bundles", bundleA.hash, "calibration-profiles.json"));
  const reader = createPublishedReader(dir);
  const server = http.createServer(createRequestHandler({
    publishedReader: reader,
    config,
    now: () => now,
  }));
  await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
  t.after(() => new Promise((resolve) => server.close(resolve)));
  const res = await fetch(
    `http://127.0.0.1:${server.address().port}/api/notification-preferences/calibration?horizon_hours=4`,
  );
  assert.equal(res.status, 503);
  const body = await res.json();
  assert.equal(body.error, "notification_calibration_unavailable");
});

// ---------------------------------------------------------------------------
// Round-2 Item 7: Shared-fold paired comparison across rolling weeks (4 folds vs 5 folds & disjoint)
// ---------------------------------------------------------------------------
test("Round-2 Item 7: replacing a validated model compares Brier/ECE on shared overlapping folds across weeks and rejects disjoint folds without --force", async (t) => {
  const { dir, store, config, now, bundleDir } = await seedTrainedStore(t, { days: 84 });

  const makeFold = (weekIndex, brier, ece) => {
    const start = new Date(Date.UTC(2026, 4, 1 + weekIndex * 7, 0, 0, 0));
    const end = addHours(start, 168);
    // Build a 10-bucket calibration matching the target ECE cleanly (all 168 windows in bucket 1)
    const calibration = Array.from({ length: 10 }, (_, idx) => ({
      lower: idx / 10,
      upper: (idx + 1) / 10,
      count: idx === 1 ? 168 : 0,
      mean_prediction: idx === 1 ? 0.15 : null,
      observed_rate: idx === 1 ? 0.15 - ece : null,
    }));
    return {
      origin: start.toISOString(),
      end: end.toISOString(),
      training_event_count: 5,
      training_exposure_hours: 500,
      evaluated_windows: 168,
      event_count: 1,
      top_window_count: 36,
      selected_alert_count: 36,
      required_anchor_count: 168,
      covered_anchor_count: 168,
      coverage_fraction: 1,
      brier_score: brier,
      expected_calibration_error: ece,
      calibration,
      label_fingerprint: `sha256:${String(weekIndex).padStart(64, "a")}`,
      evaluated_window_hash: `sha256:${String(weekIndex).padStart(64, "0")}`,
    };
  };

  async function buildValidatedWithFolds(suffix, versionTag, folds, overallBrier, overallEce) {
    const dest = path.join(dir, `r2-folds-${suffix}`);
    await fs.cp(bundleDir, dest, { recursive: true });
    const manifest = JSON.parse(await fs.readFile(path.join(dest, "manifest.json"), "utf8"));
    const model = JSON.parse(await fs.readFile(path.join(dest, "model.json"), "utf8"));
    const evalSum = JSON.parse(await fs.readFile(path.join(dest, "evaluation-summary.json"), "utf8"));
    const cal = JSON.parse(await fs.readFile(path.join(dest, "calibration-profiles.json"), "utf8"));
    model.validation_status = "validated";
    model.model_version = `reset-model/0.3.2-${versionTag}`;
    model.artifact_hash = computePortableModelHash(model);
    manifest.validation_status = "validated";
    manifest.model_version = model.model_version;
    manifest.artifact_hash = model.artifact_hash;
    evalSum.validation_status = "validated";
    evalSum.model.model_version = model.model_version;
    evalSum.model.artifact_hash = model.artifact_hash;
    evalSum.folds = folds;
    evalSum.metrics.evaluated_windows = folds.reduce((s, f) => s + f.evaluated_windows, 0);
    evalSum.metrics.evaluated_events = Math.max(2, folds.length);
    evalSum.metrics.brier_score = overallBrier;
    evalSum.metrics.expected_calibration_error = overallEce;
    evalSum.gate.passed = true;
    cal.model_version = model.model_version;
    cal.artifact_hash = model.artifact_hash;
    await writeJson(path.join(dest, "manifest.json"), manifest);
    await writeJson(path.join(dest, "model.json"), model);
    await writeJson(path.join(dest, "evaluation-summary.json"), evalSum);
    await writeJson(path.join(dest, "calibration-profiles.json"), cal);
    return dest;
  }

  // Publish baseline 4-fold validated model (weeks 0..3, Brier=0.06, ECE=0.03)
  const baseline4 = await buildValidatedWithFolds(
    "base4",
    "foldsBase0001",
    [0, 1, 2, 3].map((w) => makeFold(w, 0.06, 0.03)),
    0.06,
    0.03,
  );
  assert.equal((await publishModelBundle(store, config, { bundleDir: baseline4, now })).published, true);

  // Candidate with 5 folds (weeks 0..4) whose OVERALL 5-fold Brier is lower (0.055) ONLY because of week 4 (0.005),
  // while SHARED weeks 0..3 regressed from 0.06 -> 0.07 -> MUST BE REJECTED!
  const regressedBrier5 = await buildValidatedWithFolds(
    "reg-brier-5",
    "foldsRegB0002",
    [...[0, 1, 2, 3].map((w) => makeFold(w, 0.07, 0.025)), makeFold(4, 0.005, 0.01)],
    0.055,
    0.022,
  );
  const resRegBrier = await publishModelBundle(store, config, { bundleDir: regressedBrier5, now });
  assert.equal(resRegBrier.published, false);
  assert.equal(resRegBrier.reason, "challenger_regressed_brier");
  assert.equal(resRegBrier.shared_fold_count, 4);

  // Candidate with 5 folds whose SHARED weeks 0..3 regressed on ECE (0.03 -> 0.045) -> MUST BE REJECTED!
  const regressedEce5 = await buildValidatedWithFolds(
    "reg-ece-5",
    "foldsRegE0003",
    [...[0, 1, 2, 3].map((w) => makeFold(w, 0.055, 0.045)), makeFold(4, 0.01, 0.005)],
    0.046,
    0.037,
  );
  const resRegEce = await publishModelBundle(store, config, { bundleDir: regressedEce5, now });
  assert.equal(resRegEce.published, false);
  assert.equal(resRegEce.reason, "challenger_regressed_calibration");
  assert.equal(resRegEce.shared_fold_count, 4);

  // Candidate with completely disjoint folds (weeks 10..11, 0 shared folds) -> REJECTED without --force
  const disjoint = await buildValidatedWithFolds(
    "disjoint",
    "foldsDisj0004",
    [10, 11].map((w) => makeFold(w, 0.02, 0.01)),
    0.02,
    0.01,
  );
  const resDisjoint = await publishModelBundle(store, config, { bundleDir: disjoint, now });
  assert.equal(resDisjoint.published, false);
  assert.equal(resDisjoint.reason, "no_shared_walk_forward_folds_for_validated_comparison");

  // Candidate with 5 folds (weeks 0..4) improving BOTH Brier & ECE on shared weeks 0..3 -> ACCEPTED!
  const improved5 = await buildValidatedWithFolds(
    "improved-5",
    "foldsGood0005",
    [...[0, 1, 2, 3].map((w) => makeFold(w, 0.05, 0.02)), makeFold(4, 0.055, 0.025)],
    0.051,
    0.021,
  );
  const resImproved = await publishModelBundle(store, config, { bundleDir: improved5, now });
  assert.equal(resImproved.published, true);

  // Disjoint folds succeed only when --force is explicitly set
  const resForcedDisjoint = await publishModelBundle(store, config, {
    bundleDir: disjoint,
    now,
    force: true,
  });
  assert.equal(resForcedDisjoint.published, true);
});

// ---------------------------------------------------------------------------
// Cross-environment tzdata stability & RESET_HOST/RESET_PORT
// ---------------------------------------------------------------------------
test("tzdata cross-environment stability: default/system resolves to utc and RESET_HOST/RESET_PORT work", async () => {
  const defaultCfg = await loadConfig();
  const legacySystemCfg = await loadConfig({
    overrides: { timezone_database_version: "system" },
  });
  const customTzCfg = await loadConfig({
    overrides: { timezone_database_version: "tzdata-custom-test" },
  });
  assert.equal(defaultCfg.timezone_database_version, "utc");
  assert.equal(legacySystemCfg.timezone_database_version, "utc");
  assert.equal(defaultCfg.config_hash, legacySystemCfg.config_hash);
  assert.equal(modelContractHash(defaultCfg), modelContractHash(legacySystemCfg));
  assert.equal(customTzCfg.timezone_database_version, "tzdata-custom-test");
  assert.notEqual(defaultCfg.config_hash, customTzCfg.config_hash);
  assert.notEqual(modelContractHash(defaultCfg), modelContractHash(customTzCfg));

  // Verify RESET_HOST & RESET_PORT fallbacks and HOST/PORT precedence
  const inspectBind = `
    import { loadConfig } from "./src/core/config.mjs";
    const c = await loadConfig();
    console.log(JSON.stringify({ host: c.runtime.host, port: c.runtime.port }));
  `;
  const runBind = async (envOverrides) => {
    const env = { ...process.env, ...envOverrides };
    for (const [k, v] of Object.entries(envOverrides)) {
      if (v === undefined) delete env[k];
    }
    const { stdout } = await execFileAsync(
      "node",
      ["--input-type=module", "-e", inspectBind],
      { cwd: projectRoot, env },
    );
    return JSON.parse(stdout);
  };
  const viaResetEnv = await runBind({
    HOST: undefined,
    PORT: undefined,
    RESET_HOST: "127.0.0.1",
    RESET_PORT: "9876",
  });
  assert.deepEqual(viaResetEnv, { host: "127.0.0.1", port: 9876 });

  const viaPrimaryEnv = await runBind({
    HOST: "0.0.0.0",
    PORT: "8788",
    RESET_HOST: "127.0.0.1",
    RESET_PORT: "9876",
  });
  assert.deepEqual(viaPrimaryEnv, { host: "0.0.0.0", port: 8788 });
});

// ---------------------------------------------------------------------------
// Walk-forward fold label_fingerprint & label-revision publishing
// ---------------------------------------------------------------------------
test("walk-forward fold label_fingerprint matches exported folds and handles same-week label revisions cleanly", async (t) => {
  const dir = await fs.mkdtemp(path.join(os.tmpdir(), "reset-fold-label-fp-"));
  t.after(() => fs.rm(dir, { recursive: true, force: true }));
  const now = new Date("2026-07-22T18:00:00.000Z");
  const config = await loadConfig({
    overrides: {
      runtime: {
        data_dir: dir,
        provisional_bootstrap: { enabled: true, minimum_outcomes: 3 },
      },
      model: {
        max_iterations: 450,
        minimum_outcomes: 3,
        minimum_live_evaluation_windows: 168,
        minimum_live_evaluation_events: 1,
        outcome_coverage_providers: ["demo"],
      },
    },
  });
  const store = await new SqliteStore(dir).init();
  await new FixtureProvider({
    items: generateDemoHistory({ now, days: 42 }),
    name: "demo",
    now: () => now,
  }).collect(store);
  await processRecords(store, config, { now });

  const dsDir = path.join(dir, "ds");
  const nodeOut = path.join(dir, "node-bundle");
  await exportTrainingBundle(store, config, { outputDir: dsDir, now });
  await trainModelBundleFromDataset({ datasetDir: dsDir, outputDir: nodeOut, now });

  const wfDoc = JSON.parse(await fs.readFile(path.join(dsDir, "walk_forward_folds.json"), "utf8"));
  const nodeEval = JSON.parse(await fs.readFile(path.join(nodeOut, "evaluation-summary.json"), "utf8"));
  assert.ok(nodeEval.folds.length >= 2);
  for (let i = 0; i < nodeEval.folds.length; i += 1) {
    assert.match(nodeEval.folds[i].label_fingerprint, /^sha256:[a-f0-9]{64}$/);
    assert.equal(nodeEval.folds[i].label_fingerprint, wfDoc.folds[i].label_fingerprint);
  }

  const baseManifest = JSON.parse(await fs.readFile(path.join(nodeOut, "manifest.json"), "utf8"));
  const baseModel = JSON.parse(await fs.readFile(path.join(nodeOut, "model.json"), "utf8"));
  const baseEval = JSON.parse(await fs.readFile(path.join(nodeOut, "evaluation-summary.json"), "utf8"));
  const baseCal = JSON.parse(await fs.readFile(path.join(nodeOut, "calibration-profiles.json"), "utf8"));

  function makeFoldWithFp(weekIdx, brier, ece, fpSuffix = "v1") {
    const startMs = Date.parse("2026-06-01T00:00:00.000Z") + weekIdx * 168 * 3_600_000;
    const endMs = startMs + 168 * 3_600_000;
    const buckets = Array.from({ length: 10 }, (_, idx) => ({
      lower: idx / 10,
      upper: (idx + 1) / 10,
      count: idx === 0 ? 168 : 0,
      mean_prediction: idx === 0 ? ece : null,
      observed_rate: idx === 0 ? 0 : null,
    }));
    return {
      origin: new Date(startMs).toISOString(),
      end: new Date(endMs).toISOString(),
      label_fingerprint: hashLabel({ weekIdx, fpSuffix }),
      evaluated_windows: 168,
      event_count: 1,
      brier_score: brier,
      expected_calibration_error: ece,
      calibration: buckets,
    };
  }

  async function buildValidated(tag, versionSuffix, folds, overallBrier, overallEce, outcomeRefsOverride = null) {
    const dest = path.join(dir, `bundle-${tag}`);
    await fs.mkdir(dest, { recursive: true });
    const model = structuredClone(baseModel);
    const manifest = structuredClone(baseManifest);
    const evalSum = structuredClone(baseEval);
    const cal = structuredClone(baseCal);
    model.model_version = `reset-model/0.3.2-${versionSuffix}`;
    model.validation_status = "validated";
    if (outcomeRefsOverride !== null) {
      model.training_outcome_snapshot_refs = outcomeRefsOverride;
      model.training_outcome_snapshot_hash = hashLabel(outcomeRefsOverride);
    }
    model.artifact_hash = computePortableModelHash(model);
    manifest.model_version = model.model_version;
    manifest.artifact_hash = model.artifact_hash;
    manifest.validation_status = "validated";
    evalSum.validation_status = "validated";
    evalSum.model.model_version = model.model_version;
    evalSum.model.artifact_hash = model.artifact_hash;
    evalSum.folds = folds;
    evalSum.metrics.evaluated_windows = folds.length * 168;
    evalSum.metrics.evaluated_events = folds.length;
    evalSum.metrics.brier_score = overallBrier;
    evalSum.metrics.expected_calibration_error = overallEce;
    evalSum.gate.passed = true;
    if (outcomeRefsOverride !== null) {
      evalSum.provenance.outcome_refs = outcomeRefsOverride;
      const byId = new Map(outcomeRefsOverride.map((ref) => [ref.record_id, ref]));
      for (const ev of evalSum.events ?? []) {
        if (ev?.outcome_ref && byId.has(ev.outcome_ref.record_id)) {
          ev.outcome_ref = { ...byId.get(ev.outcome_ref.record_id) };
        }
      }
    }
    cal.model_version = model.model_version;
    cal.artifact_hash = model.artifact_hash;
    await writeJson(path.join(dest, "manifest.json"), manifest);
    await writeJson(path.join(dest, "model.json"), model);
    await writeJson(path.join(dest, "evaluation-summary.json"), evalSum);
    await writeJson(path.join(dest, "calibration-profiles.json"), cal);
    return dest;
  }

  // First-time promotion from provisional (even with legacy folds missing label_fingerprint) -> validated
  // MUST succeed without --force!
  const provLegacy = await buildValidated(
    "prov-legacy",
    "fpProv0000",
    [0, 1].map((w) => {
      const f = makeFoldWithFp(w, 0.12, 0.05, "prov");
      delete f.label_fingerprint;
      return f;
    }),
    0.12,
    0.05,
  );
  // Demote provLegacy to provisional before publishing it as the initial active model
  {
    const provManifest = JSON.parse(await fs.readFile(path.join(provLegacy, "manifest.json"), "utf8"));
    const provModel = JSON.parse(await fs.readFile(path.join(provLegacy, "model.json"), "utf8"));
    const provEval = JSON.parse(await fs.readFile(path.join(provLegacy, "evaluation-summary.json"), "utf8"));
    provModel.validation_status = "provisional";
    provModel.artifact_hash = computePortableModelHash(provModel);
    provManifest.validation_status = "provisional";
    provManifest.artifact_hash = provModel.artifact_hash;
    provEval.validation_status = "provisional";
    provEval.model.artifact_hash = provModel.artifact_hash;
    const provCal = JSON.parse(await fs.readFile(path.join(provLegacy, "calibration-profiles.json"), "utf8"));
    provCal.artifact_hash = provModel.artifact_hash;
    await writeJson(path.join(provLegacy, "manifest.json"), provManifest);
    await writeJson(path.join(provLegacy, "model.json"), provModel);
    await writeJson(path.join(provLegacy, "evaluation-summary.json"), provEval);
    await writeJson(path.join(provLegacy, "calibration-profiles.json"), provCal);
  }
  assert.equal(
    (await publishModelBundle(store, config, { bundleDir: provLegacy, now, forceProvisional: true })).published,
    true,
  );

  // Upgrading provisional -> validated works without --force even though provisional lacked label_fingerprint
  const activeBundle = await buildValidated(
    "active",
    "fpBase0001",
    [0, 1, 2, 3].map((w) => makeFoldWithFp(w, 0.06, 0.03, "v1")),
    0.06,
    0.03,
  );
  assert.equal((await publishModelBundle(store, config, { bundleDir: activeBundle, now })).published, true);

  // Case A: Week 2 has a revised label_fingerprint (and higher Brier 0.25 on that revised week),
  // while unchanged weeks 0, 1, 3 improve (0.055 / 0.025) -> MUST BE ACCEPTED!
  const partialRevised = await buildValidated(
    "partial-rev",
    "fpPart0002",
    [
      makeFoldWithFp(0, 0.055, 0.025, "v1"),
      makeFoldWithFp(1, 0.055, 0.025, "v1"),
      makeFoldWithFp(2, 0.25, 0.08, "v2-revised-outcome"),
      makeFoldWithFp(3, 0.055, 0.025, "v1"),
    ],
    0.10375,
    0.03875,
  );
  const resPartial = await publishModelBundle(store, config, { bundleDir: partialRevised, now });
  assert.equal(resPartial.published, true);

  // Case B: Week 2 revised again, but unchanged weeks 0, 1, 3 REGRESS (0.055 -> 0.08) -> MUST BE REJECTED!
  const regressedUnchanged = await buildValidated(
    "reg-unchanged",
    "fpReg00003",
    [
      makeFoldWithFp(0, 0.08, 0.02, "v1"),
      makeFoldWithFp(1, 0.08, 0.02, "v1"),
      makeFoldWithFp(2, 0.01, 0.005, "v3-revised"),
      makeFoldWithFp(3, 0.08, 0.02, "v1"),
    ],
    0.0625,
    0.01625,
  );
  const resRegUnchanged = await publishModelBundle(store, config, {
    bundleDir: regressedUnchanged,
    now,
  });
  assert.equal(resRegUnchanged.published, false);
  assert.equal(resRegUnchanged.reason, "challenger_regressed_brier");
  assert.equal(resRegUnchanged.shared_fold_count, 3);

  // Case C: Candidate validated model MISSING label_fingerprint -> shared_fold_count === 0 -> REJECTED with --force hint!
  const missingFpCandidate = await buildValidated(
    "missing-fp-candidate",
    "fpNoFp0004",
    [0, 1, 2, 3].map((w) => {
      const f = makeFoldWithFp(w, 0.04, 0.01, "v1");
      delete f.label_fingerprint;
      return f;
    }),
    0.04,
    0.01,
  );
  const resMissingFp = await publishModelBundle(store, config, {
    bundleDir: missingFpCandidate,
    now,
  });
  assert.equal(resMissingFp.published, false);
  assert.equal(resMissingFp.reason, "no_shared_walk_forward_folds_for_validated_comparison");
  assert.equal(resMissingFp.shared_fold_count, 0);
  assert.match(resMissingFp.message, /--force/);

  // Case D: After a real canonical reset_outcome revision, ALL overlapping weeks have revised label_fingerprint
  // (shared_fold_count === 0) -> REJECTED by default with --force hint, ACCEPTED only with --force!
  const currentOutcomes = await store.all("reset_outcome");
  const targetOutcome = currentOutcomes[0];
  const revisedOutcome = {
    ...structuredClone(targetOutcome),
    revision: targetOutcome.revision + 1,
    supersedes: { record_id: targetOutcome.record_id, revision: targetOutcome.revision },
    data: {
      ...structuredClone(targetOutcome.data),
      known_at: addHours(new Date(targetOutcome.data.known_at), 0.1).toISOString(),
    },
  };
  await store.append(revisedOutcome);
  const updatedOutcomeRefs = (await store.all("reset_outcome")).map((o) => ({
    record_id: o.record_id,
    revision: o.revision,
    data_hash: hashLabel(o.data),
  }));
  const allRevisedAfterOutcome = await buildValidated(
    "all-rev-after-outcome",
    "fpOutRev05",
    [0, 1, 2, 3].map((w) => makeFoldWithFp(w, 0.07, 0.035, "after-outcome-rev2")),
    0.07,
    0.035,
    updatedOutcomeRefs,
  );
  const resAllRevisedBlocked = await publishModelBundle(store, config, {
    bundleDir: allRevisedAfterOutcome,
    now,
  });
  assert.equal(resAllRevisedBlocked.published, false);
  assert.equal(resAllRevisedBlocked.reason, "no_shared_walk_forward_folds_for_validated_comparison");
  assert.equal(resAllRevisedBlocked.shared_fold_count, 0);
  assert.match(resAllRevisedBlocked.message, /--force/);

  // Explicit --force overrides when zero shared label-identical folds exist
  const resAllRevisedForced = await publishModelBundle(store, config, {
    bundleDir: allRevisedAfterOutcome,
    now,
    force: true,
  });
  assert.equal(resAllRevisedForced.published, true);

  // Case E: Active validated model missing label_fingerprint (legacy) vs modern candidate ->
  // MUST NOT treat legacy missing fingerprint as label-equal (rejected without --force, allowed with --force)!
  const legacyActive = await buildValidated(
    "legacy-active",
    "fpLegAct06",
    [0, 1, 2, 3].map((w) => {
      const f = makeFoldWithFp(w, 0.07, 0.03, "legacy");
      delete f.label_fingerprint;
      return f;
    }),
    0.07,
    0.03,
    updatedOutcomeRefs,
  );
  assert.equal(
    (await publishModelBundle(store, config, { bundleDir: legacyActive, now, force: true })).published,
    true,
  );
  const resVsLegacy = await publishModelBundle(store, config, {
    bundleDir: allRevisedAfterOutcome,
    now,
  });
  assert.equal(resVsLegacy.published, false);
  assert.equal(resVsLegacy.reason, "no_shared_walk_forward_folds_for_validated_comparison");
  assert.equal(resVsLegacy.shared_fold_count, 0);
  assert.match(resVsLegacy.message, /--force/);
});

test("concurrent atomic state writes never collide on temp file names and scheduler recovers from corrupt collector-runtime.json", async (t) => {
  const dir = await fs.mkdtemp(path.join(os.tmpdir(), "reset-concurrent-state-"));
  t.after(() => fs.rm(dir, { recursive: true, force: true }));

  const store = await new SqliteStore(dir).init();
  t.after(() => store.close());
  const delivery = await new DeliveryStore(dir).init();

  // 1) 40 concurrent same-tick writes of varying lengths must never collide or leave trailing bytes
  await Promise.all(
    Array.from({ length: 40 }, (_, i) =>
      store.writeState("collector-runtime", {
        seq: i,
        pad: i % 2 === 0 ? "x".repeat(4096) : "y",
      }),
    ),
  );
  await Promise.all(
    Array.from({ length: 20 }, (_, i) =>
      delivery.writeState("web-push", {
        seq: i,
        pad: i % 2 === 0 ? "a".repeat(2048) : "b",
      }),
    ),
  );
  const parsedRuntime = await store.readState("collector-runtime");
  assert.equal(typeof parsedRuntime.seq, "number");
  const parsedDelivery = await delivery.readState("web-push");
  assert.equal(typeof parsedDelivery.seq, "number");

  // 2) Corrupt collector-runtime.json with trailing garbage: both collectAndProject and scheduler error path self-heal
  const runtimePath = path.join(dir, "state", "collector-runtime.json");
  await fs.writeFile(runtimePath, '{"ok":true}\n905Z",\n}\n', "utf8");

  const baseConfig = await loadConfig();
  const config = structuredClone(baseConfig);
  config.runtime.data_dir = dir;
  config.runtime.run_on_start = false;
  config.providers = [];

  let capturedState = null;
  const scheduler = startScheduler({
    store,
    config,
    keepAlive: false,
    heartbeatIntervalMs: 0,
    run: async () => {
      throw new Error("simulated transient provider failure");
    },
    afterState: async (ctx) => {
      capturedState = ctx;
    },
  });
  t.after(() => scheduler.stop());

  // Error path must not crash with SyntaxError when collector-runtime.json is corrupt
  await scheduler.runNow();
  assert.equal(capturedState?.status, "failure");

  // Normal collectAndProject self-heals corrupt collector-runtime.json
  const round = await collectAndProject(store, config, {
    collect: false,
    process: false,
    projectNotifications: false,
    s3Sync: false,
    logger: { info() {}, warn() {}, error() {} },
  });
  assert.ok(round.runtime_state);
  const healed = await store.readState("collector-runtime");
  assert.equal(healed.last_error, null);
});
