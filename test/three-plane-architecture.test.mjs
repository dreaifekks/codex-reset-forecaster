import assert from "node:assert/strict";
import fs from "node:fs/promises";
import http from "node:http";
import os from "node:os";
import path from "node:path";
import test from "node:test";
import { loadConfig, projectRoot } from "../src/core/config.mjs";
import { addHours } from "../src/core/time.mjs";
import { generateDemoHistory } from "../src/demo/history.mjs";
import { checkCollectorHealth } from "../src/collector-healthcheck.mjs";
import { exportTrainingBundle } from "../src/model/dataset-export.mjs";
import { trainModelBundleFromDataset } from "../src/model/batch-train.mjs";
import { publishModelBundle } from "../src/model/batch-publish.mjs";
import {
  MLP_ARCHITECTURE,
  PORTABLE_MODEL_SCHEMA_VERSION,
  computePortableModelHash,
} from "../src/model/portable-model.mjs";
import {
  createForecastInputStream,
} from "../src/notifications/forecast-input.mjs";
import {
  createPublicationLedger,
  publicationDeliveryKey,
} from "../src/notifications/ledger.mjs";
import {
  collectAndProject,
  createActiveModelLoader,
} from "../src/pipeline/collect-and-project.mjs";
import { processRecords } from "../src/pipeline/run.mjs";
import { createOperationsRuntime } from "../src/operations/runtime.mjs";
import { FixtureProvider } from "../src/providers/fixture-provider.mjs";
import { DeliveryStore } from "../src/store/delivery-store.mjs";
import { SqliteStore } from "../src/store/sqlite-store.mjs";
import { createPublishedReader } from "../src/store/published-reader.mjs";
import { createRequestHandler } from "../src/web/app.mjs";

const FORBIDDEN_PLANE1_IMPORTS = [
  "node:sqlite",
  "src/store/node-sqlite.mjs",
  "src/store/sqlite-store.mjs",
  "src/store/jsonl-store.mjs",
  "src/providers/",
  "src/pipeline/",
  "src/model/training.mjs",
  "src/model/evaluation.mjs",
  "src/model/dataset-export.mjs",
  "src/model/batch-train.mjs",
  "src/model/batch-publish.mjs",
  "src/runtime/readiness.mjs",
  "src/runtime/scheduler.mjs",
  "src/storage/",
  "node:worker_threads",
];

async function collectTransitiveImports(entryFiles) {
  const visited = new Set();
  const builtins = new Set();
  const queue = entryFiles.map((file) => path.resolve(projectRoot, file));

  const importPattern =
    /(?:^|\n)\s*(?:import|export)\s+(?:[^"']*?\s+from\s+)?["']([^"']+)["']|import\(\s*["']([^"']+)["']\s*\)/g;

  while (queue.length > 0) {
    const current = queue.shift();
    if (visited.has(current)) continue;
    visited.add(current);
    const source = await fs.readFile(current, "utf8");
    for (const match of source.matchAll(importPattern)) {
      const specifier = match[1] ?? match[2];
      if (!specifier) continue;
      if (specifier.startsWith("node:")) {
        builtins.add(specifier);
        continue;
      }
      if (!specifier.startsWith(".")) continue;
      const resolved = path.resolve(path.dirname(current), specifier);
      queue.push(resolved);
    }
  }
  return {
    files: [...visited].map((abs) => path.relative(projectRoot, abs).replaceAll("\\", "/")),
    builtins: [...builtins],
  };
}

test("Plane 1 (forecaster-web) has zero static or transitive imports of store/providers/pipeline/training/worker_threads", async () => {
  const graph = await collectTransitiveImports([
    "src/web-server.mjs",
    "src/web/app.mjs",
  ]);
  assert.ok(graph.files.includes("src/web-server.mjs"));
  assert.ok(graph.files.includes("src/web/app.mjs"));
  assert.ok(graph.files.includes("src/store/published-reader.mjs"));
  assert.ok(graph.files.includes("src/store/delivery-store.mjs"));

  for (const forbidden of FORBIDDEN_PLANE1_IMPORTS) {
    if (forbidden.startsWith("node:")) {
      assert.equal(
        graph.builtins.includes(forbidden),
        false,
        `Plane 1 must not import ${forbidden}`,
      );
      continue;
    }
    const offenders = graph.files.filter((file) =>
      forbidden.endsWith("/") ? file.startsWith(forbidden) : file === forbidden
    );
    assert.deepEqual(
      offenders,
      [],
      `Plane 1 must never import ${forbidden} (found: ${offenders.join(", ")})`,
    );
  }
});

test("Plane 1 serves all public routes with canonical/ and published/ read-only and writes telemetry only under delivery/", async (t) => {
  const dir = await fs.mkdtemp(path.join(os.tmpdir(), "reset-plane1-ro-"));
  t.after(async () => {
    await fs.chmod(path.join(dir, "canonical"), 0o755).catch(() => {});
    await fs.chmod(path.join(dir, "published"), 0o755).catch(() => {});
    await fs.rm(dir, { recursive: true, force: true });
  });
  const config = await loadConfig({
    overrides: {
      runtime: {
        data_dir: dir,
        provisional_bootstrap: { enabled: true, minimum_outcomes: 3 },
      },
      model: {
        max_iterations: 450,
        minimum_outcomes: 3,
        outcome_coverage_providers: ["demo"],
      },
    },
  });
  const store = await new SqliteStore(dir).init();
  t.after(() => store.close());
  const now = new Date("2026-07-22T18:00:00.000Z");
  await new FixtureProvider({
    items: generateDemoHistory({ now, days: 42 }),
    name: "demo",
    now: () => now,
  }).collect(store);
  await processRecords(store, config, { now });

  const datasetDir = path.join(dir, "tmp-dataset");
  const bundleDir = path.join(dir, "tmp-bundle");
  await exportTrainingBundle(store, config, { outputDir: datasetDir, now });
  await trainModelBundleFromDataset({ datasetDir, outputDir: bundleDir, now });
  const pub = await publishModelBundle(store, config, {
    bundleDir,
    now,
    forceProvisional: true,
  });
  assert.equal(pub.published, true);
  await collectAndProject(store, config, { now, collect: false, process: false });
  store.close();

  // Enforce OS-level read-only permissions on canonical/ and published/
  await fs.chmod(path.join(dir, "canonical"), 0o555);
  await fs.chmod(path.join(dir, "published"), 0o555);

  const deliveryStore = await new DeliveryStore(dir).init();
  const operationsRuntime = await createOperationsRuntime({
    store: deliveryStore,
    now: () => now,
  });
  const trafficMonitor = operationsRuntime.monitor;
  t.after(() => operationsRuntime.stop());
  const publishedReader = createPublishedReader(dir);
  const server = http.createServer(createRequestHandler({
    publishedReader,
    config,
    trafficMonitor,
    now: () => now,
  }));
  await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
  t.after(() => new Promise((resolve) => server.close(resolve)));
  const base = `http://127.0.0.1:${server.address().port}`;

  const [
    healthRes,
    currentRes,
    evidenceRes,
    historyRes,
    calFullRes,
    calCompactRes,
    eventsRes,
    inputsRes,
    atomRes,
  ] = await Promise.all([
    fetch(`${base}/api/health`),
    fetch(`${base}/api/forecast/current`),
    fetch(`${base}/api/evidence/recent`),
    fetch(`${base}/api/history/results`),
    fetch(`${base}/api/notification-preferences/calibration?horizon_hours=4`),
    fetch(`${base}/api/notification-preferences/calibration?horizon_hours=4&view=compact`),
    fetch(`${base}/api/notifications/events`),
    fetch(`${base}/api/notifications/forecast-inputs`),
    fetch(`${base}/feed.xml`),
  ]);

  assert.equal(healthRes.status, 200);
  const health = await healthRes.json();
  assert.ok(health.current_prediction_ref?.snapshot_url);
  assert.equal(currentRes.status, 200);
  const evidence = await evidenceRes.json();
  assert.equal("community" in evidence, false);
  assert.equal(historyRes.status, 200);

  assert.equal(calFullRes.status, 200);
  assert.equal(
    calFullRes.headers.get("cache-control"),
    "public, max-age=600, stale-while-revalidate=3600",
  );
  const calEtag = calFullRes.headers.get("etag");
  assert.match(calEtag, /^"[a-f0-9]{64}"$/);
  const calNotMod = await fetch(
    `${base}/api/notification-preferences/calibration?horizon_hours=4`,
    { headers: { "if-none-match": calEtag } },
  );
  assert.equal(calNotMod.status, 304);

  assert.equal(calCompactRes.status, 200);
  const compactPayload = await calCompactRes.json();
  assert.equal(compactPayload.horizon_hours, 4);
  assert.equal(compactPayload.threshold_curve, undefined);
  assert.ok(Array.isArray(compactPayload.points));

  assert.equal(eventsRes.status, 200);
  assert.equal(inputsRes.status, 200);
  assert.equal(atomRes.status, 200);

  // Flush traffic monitor and confirm it writes strictly under delivery/
  await operationsRuntime.stop();
  const deliveryFiles = await fs.readdir(path.join(dir, "delivery"));
  assert.ok(deliveryFiles.includes("traffic-monitor.json"));
});

test("bounded published/forecast-inputs.jsonl trims old entries and enforces 409 cursor reset", async (t) => {
  const dir = await fs.mkdtemp(path.join(os.tmpdir(), "reset-bounded-inputs-"));
  t.after(() => fs.rm(dir, { recursive: true, force: true }));
  const store = await new SqliteStore(dir).init();
  t.after(() => store.close());
  const config = await loadConfig({ overrides: { runtime: { data_dir: dir } } });
  const stream = createForecastInputStream(store, { retainedInputs: 32 });

  const probs = Array.from({ length: 168 }, (_, i) => Math.min(0.99, (i + 1) / 200));
  for (let i = 0; i < 40; i += 1) {
    const issued = new Date(Date.UTC(2026, 6, 1, 0, i * 10)).toISOString();
    const expires = new Date(Date.UTC(2026, 6, 1, 1, i * 10)).toISOString();
    const hexId = i.toString(16).padStart(64, "0");
    const res = await stream.append({
      schema_version: "notification-forecast-input/2",
      input_id: `forecast_input_${hexId}`,
      emitted_at: issued,
      expires_at: expires,
      prediction_ref: { record_id: `pred_${String(i).padStart(4, "0")}`, revision: 1 },
      prediction_hash: `sha256:${hexId}`,
      issued_at: issued,
      knowledge_cutoff: issued,
      horizon: { start: "2026-07-01T01:00:00.000Z", end: "2026-07-08T01:00:00.000Z" },
      serving_stage: "validated",
      probabilities: probs,
      outcome_revision_gate: {
        revision_token: null,
        latest_known_at: null,
        closes_episode: false,
        current_outcomes: [],
      },
    });
    assert.equal(res.inserted, true);
    assert.equal(res.input.sequence, i + 1);
  }

  const jsonlPath = path.join(dir, "published", "forecast-inputs.jsonl");
  const lines = (await fs.readFile(jsonlPath, "utf8")).trim().split("\n");
  assert.equal(lines.length, 32, "JSONL file must be trimmed to retainedInputs");

  const meta = JSON.parse(
    await fs.readFile(path.join(dir, "published", "forecast-inputs-meta.json"), "utf8"),
  );
  assert.equal(meta.next_sequence, 41);
  assert.equal(meta.floor_sequence, 9);
  assert.equal(meta.tail_sequence, 40);
  assert.equal(meta.retained_count, 32);

  // Verify HTTP 409 retention_gap and ahead_of_tail via forecaster-web
  const publishedReader = createPublishedReader(dir);
  const server = http.createServer(createRequestHandler({
    publishedReader,
    config,
  }));
  await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
  t.after(() => new Promise((resolve) => server.close(resolve)));
  const base = `http://127.0.0.1:${server.address().port}`;

  const gapRes = await fetch(`${base}/api/notifications/forecast-inputs?after=0`);
  assert.equal(gapRes.status, 409);
  const gapBody = await gapRes.json();
  assert.equal(gapBody.error, "forecast_input_cursor_reset_required");
  assert.equal(gapBody.reason, "retention_gap");
  assert.equal(gapBody.cursor, 8);
  assert.equal(gapBody.next_cursor, "8");

  const aheadRes = await fetch(`${base}/api/notifications/forecast-inputs?after=99`);
  assert.equal(aheadRes.status, 409);
  const aheadBody = await aheadRes.json();
  assert.equal(aheadBody.error, "forecast_input_cursor_reset_required");
  assert.equal(aheadBody.reason, "ahead_of_tail");
  assert.equal(aheadBody.cursor, 40);
  assert.equal(aheadBody.next_cursor, "40");

  const validRes = await fetch(`${base}/api/notifications/forecast-inputs?after=38&limit=10`);
  assert.equal(validRes.status, 200);
  const validBody = await validRes.json();
  assert.deepEqual(validBody.inputs.map((entry) => entry.sequence), [39, 40]);
  assert.equal(validBody.cursor, 40);

  // Partial-tail crash on published/forecast-inputs.jsonl self-heals on restart
  await fs.appendFile(jsonlPath, '{"sequence":41,"truncated":true', "utf8");
  const restartedStore = await new SqliteStore(dir, {
    logger: { warn() {}, error() {}, info() {} },
  }).init();
  t.after(() => restartedStore.close());
  const reopenedStream = createForecastInputStream(restartedStore, { retainedInputs: 32 });
  const cursorAfterHeal = await reopenedStream.getCursor();
  assert.equal(cursorAfterHeal, 40);
  const backups = await fs.readdir(path.join(dir, "state", "corrupt-tails"));
  assert.ok(backups.some((name) => name.startsWith("forecast-inputs.jsonl.")));
});

test("published/publication-events.jsonl self-heals truncated tail on reopen", async (t) => {
  const dir = await fs.mkdtemp(path.join(os.tmpdir(), "reset-ledger-heal-"));
  t.after(() => fs.rm(dir, { recursive: true, force: true }));
  const store = await new SqliteStore(dir).init();
  t.after(() => store.close());
  const ledger = createPublicationLedger(store);
  const event = {
    schema_version: "publication-event/1",
    event_id: `pub_${"1".repeat(64)}`,
    event_type: "forecast.reset_watch.opened.v1",
    entity_key: "watch:1",
    topic: "experimental_probability",
    experimental: true,
    emitted_at: "2026-07-22T18:00:00.000Z",
    expires_at: "2026-07-22T18:45:00.000Z",
    supersedes_event_id: null,
    policy: {
      version: "publication-policy/2",
      hash: `sha256:${"a".repeat(64)}`,
    },
    source: {
      prediction_ref: { record_id: "pred_1", revision: 1 },
      signal_ref: null,
      outcome_ref: null,
      verification_ref: null,
    },
    report: {
      default_delivery: false,
      serving_stage: "validated",
      summary: "Watch opened",
    },
    title: "Codex reset watch",
    summary: "4h probability rose above 50%",
    url: "https://codexreset.example/",
    notification: {
      title: "Codex reset watch",
      body: "4h probability rose above 50%",
      url: "https://codexreset.example/",
      tag: "watch-1",
    },
  };
  event.delivery_key = publicationDeliveryKey(event);
  await ledger.append(event);
  const ledgerPath = path.join(dir, "published", "publication-events.jsonl");
  await fs.appendFile(ledgerPath, '{"sequence":2,"half_written":', "utf8");

  // Reopen with fresh store instance -> triggers repairJsonlTail
  const store2 = await new SqliteStore(dir, { logger: { warn() {}, error() {}, info() {} } }).init();
  t.after(() => store2.close());
  const ledger2 = createPublicationLedger(store2);
  assert.equal(await ledger2.getCursor(), 1);
  assert.equal((await ledger2.all()).length, 1);
  const backups = await fs.readdir(path.join(dir, "state", "corrupt-tails"));
  assert.ok(backups.some((name) => name.startsWith("publication-events.jsonl.")));
});

test("Plane 2 collector hot-reloads active-model.json (ridge -> MLP) without restart and exposes heartbeat healthcheck", async (t) => {
  const dir = await fs.mkdtemp(path.join(os.tmpdir(), "reset-hot-reload-"));
  t.after(() => fs.rm(dir, { recursive: true, force: true }));
  const config = await loadConfig({
    overrides: {
      runtime: {
        data_dir: dir,
        scheduler_interval_minutes: 10,
        provisional_bootstrap: { enabled: true, minimum_outcomes: 3 },
      },
      model: {
        max_iterations: 450,
        minimum_outcomes: 3,
        outcome_coverage_providers: ["demo"],
      },
    },
  });
  const store = await new SqliteStore(dir).init();
  t.after(() => store.close());
  const now = new Date("2026-07-22T18:00:00.000Z");
  await new FixtureProvider({
    items: generateDemoHistory({ now, days: 42 }),
    name: "demo",
    now: () => now,
  }).collect(store);
  await processRecords(store, config, { now });

  // Before any collector run, healthcheck fails closed
  const missingHealth = await checkCollectorHealth({ dataDir: dir, intervalMinutes: 10, now });
  assert.equal(missingHealth.healthy, false);
  assert.equal(missingHealth.reason, "collector_runtime_missing");

  const datasetDir = path.join(dir, "tmp-dataset");
  const bundleDir = path.join(dir, "tmp-bundle");
  await exportTrainingBundle(store, config, { outputDir: datasetDir, now });
  await trainModelBundleFromDataset({ datasetDir, outputDir: bundleDir, now });
  await publishModelBundle(store, config, { bundleDir, now, forceProvisional: true });

  const modelLoader = createActiveModelLoader(store);
  const round1 = await collectAndProject(store, config, {
    now,
    collect: false,
    process: false,
    modelLoader,
  });
  assert.equal(round1.model_reloaded, true);
  assert.equal(round1.forecast.prediction.data.model.architecture, "ridge_logistic_hazard/1");

  // Second tick with unchanged active-model.json does not reload
  const round2 = await collectAndProject(store, config, {
    now: addHours(now, 0.2),
    collect: false,
    process: false,
    modelLoader,
  });
  assert.equal(round2.model_reloaded, false);

  // Swap models/active-model.json to a valid MLP model without recreating modelLoader
  const activeRidge = await store.readActiveModel();
  const featureCount = activeRidge.feature_names.length;
  const mlpModel = {
    schema_version: PORTABLE_MODEL_SCHEMA_VERSION,
    artifact_version: activeRidge.artifact_version,
    architecture: MLP_ARCHITECTURE,
    family: "mlp_tabular_discrete_time_hazard",
    compute_backend: "python-pytorch-cuda",
    model_version: "reset-model/0.8.0-mlp-hotreload",
    validation_status: "provisional",
    trained_at: addHours(now, 0.3).toISOString(),
    training_cutoff: activeRidge.training_cutoff,
    training_data_hash: activeRidge.training_data_hash,
    event_count: activeRidge.event_count,
    example_count: activeRidge.example_count,
    feature_schema_version: activeRidge.feature_schema_version,
    model_contract_hash: activeRidge.model_contract_hash,
    feature_names: activeRidge.feature_names,
    feature_transform: activeRidge.feature_transform,
    parameters: {
      layers: [
        {
          weights: Array.from({ length: 4 }, () => Array(featureCount).fill(0)),
          bias: [0, 0, 0, 0],
          activation: "gelu",
        },
        {
          weights: [[0, 0, 0, 0]],
          bias: [-4.5],
          activation: "linear",
        },
      ],
      ensemble: null,
    },
    uncertainty: { status: "unavailable", reason: "single_mlp_member" },
    calibrator_version: "identity-hourly-hazard/1",
    calibrator: { method: "identity" },
    converged: true,
    stop_reason: "epochs_completed",
  };
  mlpModel.artifact_hash = computePortableModelHash(mlpModel);
  await store.writeActiveModel(mlpModel);

  const round3 = await collectAndProject(store, config, {
    now: addHours(now, 0.4),
    collect: false,
    process: false,
    modelLoader,
  });
  assert.equal(round3.model_reloaded, true);
  assert.equal(round3.forecast.prediction.data.model.architecture, MLP_ARCHITECTURE);
  assert.equal(round3.forecast.prediction.data.model.compute_backend, "python-pytorch-cuda");

  // Healthcheck is healthy at +5 minutes and stale at +60 minutes
  const freshCheck = await checkCollectorHealth({
    dataDir: dir,
    intervalMinutes: 10,
    now: addHours(now, 0.45),
  });
  assert.equal(freshCheck.healthy, true);
  const staleCheck = await checkCollectorHealth({
    dataDir: dir,
    intervalMinutes: 10,
    now: addHours(now, 2),
  });
  assert.equal(staleCheck.healthy, false);
  assert.equal(staleCheck.reason, "collector_heartbeat_stale");
});
