import assert from "node:assert/strict";
import fs from "node:fs/promises";
import http from "node:http";
import os from "node:os";
import path from "node:path";
import test from "node:test";
import { loadConfig } from "../src/core/config.mjs";
import {
  CALIBRATION_PROFILES_SCHEMA_VERSION,
  UI_NOTIFICATION_HORIZON_HOURS,
} from "../src/core/calibration-contract.mjs";
import { hashLabel } from "../src/core/hash.mjs";
import { addHours } from "../src/core/time.mjs";
import { generateDemoHistory } from "../src/demo/history.mjs";
import {
  PORTABLE_MODEL_SCHEMA_VERSION,
  RIDGE_ARCHITECTURE,
  assertPortableModel,
} from "../src/model/portable-model.mjs";
import { trainChallenger } from "../src/model/training.mjs";
import { migrateV1ToV2 } from "../src/operators/migrate-v1.mjs";
import { collectAndProject } from "../src/pipeline/collect-and-project.mjs";
import { processRecords } from "../src/pipeline/run.mjs";
import { FixtureProvider } from "../src/providers/fixture-provider.mjs";
import { JsonlStore } from "../src/store/jsonl-store.mjs";
import { createPublishedReader } from "../src/store/published-reader.mjs";
import { publicationDeliveryKey } from "../src/notifications/ledger.mjs";
import { ForecasterClient } from "../src/telegram/client.mjs";
import { createRequestHandler } from "../src/web/app.mjs";

async function writeJson(filePath, value) {
  await fs.mkdir(path.dirname(filePath), { recursive: true });
  await fs.writeFile(filePath, `${JSON.stringify(value, null, 2)}\n`, "utf8");
}

function makePublicationEvent(sequence, emittedAt) {
  const event = {
    schema_version: "publication-event/1",
    sequence,
    revision: 1,
    supersedes: null,
    event_id: `pub_${String(sequence).padStart(64, "0")}`,
    event_type: "forecast.reset_watch.opened.v1",
    entity_key: `watch:${sequence}`,
    topic: "experimental_probability",
    experimental: true,
    emitted_at: emittedAt,
    expires_at: addHours(new Date(emittedAt), 1).toISOString(),
    supersedes_event_id: null,
    policy: {
      version: "publication-policy/2",
      hash: `sha256:${"a".repeat(64)}`,
    },
    source: {
      prediction_ref: { record_id: `pred_v1_${sequence}`, revision: 1 },
      signal_ref: null,
      outcome_ref: null,
      verification_ref: null,
    },
    report: {
      default_delivery: false,
      serving_stage: "validated",
      summary: `Event ${sequence}`,
    },
    title: `Codex reset watch ${sequence}`,
    summary: `Watch #${sequence}`,
    url: "https://codexreset.example/",
    notification: {
      title: `Codex reset watch ${sequence}`,
      body: `Watch #${sequence}`,
      url: "https://codexreset.example/",
      tag: `watch-${sequence}`,
    },
  };
  event.delivery_key = publicationDeliveryKey(event);
  return event;
}

function makeForecastInput(sequence, emittedAt) {
  const hexId = sequence.toString(16).padStart(64, "0");
  return {
    schema_version: "notification-forecast-input/2",
    input_id: `forecast_input_${hexId}`,
    sequence,
    emitted_at: emittedAt,
    expires_at: addHours(new Date(emittedAt), 1).toISOString(),
    prediction_ref: { record_id: `pred_v1_inp_${sequence}`, revision: 1 },
    prediction_hash: hashLabel({ sequence, emittedAt }),
    issued_at: emittedAt,
    knowledge_cutoff: emittedAt,
    horizon: {
      start: addHours(new Date(emittedAt), 1).toISOString(),
      end: addHours(new Date(emittedAt), 169).toISOString(),
    },
    serving_stage: "validated",
    probabilities: Array.from({ length: 168 }, (_, i) =>
      Math.min(0.99, (i + 1) / 300)
    ),
    outcome_revision_gate: {
      revision_token: "rev-gate-1",
      latest_known_at: "2026-07-20T00:00:00.000Z",
      closes_episode: false,
      current_outcomes: [],
    },
  };
}

test("migrate-v1 losslessly migrates canonical facts, strips v1 bloat, preserves exact cursors for zero-duplicate Telegram cutover, and leaves source untouched", async (t) => {
  const workDir = await fs.mkdtemp(path.join(os.tmpdir(), "reset-migrate-v1-"));
  t.after(() => fs.rm(workDir, { recursive: true, force: true }));

  const seedDir = path.join(workDir, "seed-v2");
  const v1Dir = path.join(workDir, "v1-source");
  const v2Dir = path.join(workDir, "v2-target");

  const now = new Date("2026-07-22T18:00:00.000Z");
  const config = await loadConfig({
    overrides: {
      providers: {
        x: { enabled: true },
        rsshub_x_timeline: { enabled: false },
      },
      runtime: {
        data_dir: v2Dir,
        provisional_bootstrap: { enabled: true, minimum_outcomes: 3 },
      },
      model: {
        max_iterations: 450,
        minimum_outcomes: 3,
        outcome_coverage_providers: ["x"],
      },
    },
  });

  // Generate authentic canonical facts + legacy ridge model in seedDir, then lay them out in v1 directory structure
  const seedStore = await new JsonlStore(seedDir).init();
  await new FixtureProvider({
    items: generateDemoHistory({ now, days: 42 }),
    name: "x",
    now: () => now,
  }).collect(seedStore);
  await processRecords(seedStore, config, { now });
  const legacyTrained = await trainChallenger(seedStore, config, {
    trainingCutoff: now,
  });

  await fs.mkdir(path.join(v1Dir, "audit"), { recursive: true });
  await fs.mkdir(path.join(v1Dir, "blobs"), { recursive: true });
  await fs.mkdir(path.join(v1Dir, "state"), { recursive: true });
  await fs.mkdir(path.join(v1Dir, "models", "artifacts"), { recursive: true });
  await fs.mkdir(path.join(v1Dir, "indexes"), { recursive: true });

  // Copy canonical jsonls into v1 root (with an intentional truncated tail on raw_observation.jsonl!)
  for (const type of [
    "raw_observation",
    "normalized_signal",
    "event_candidate",
    "impact_episode",
    "reset_outcome",
  ]) {
    try {
      let content = await fs.readFile(seedStore.recordPath(type), "utf8");
      if (type === "raw_observation") {
        content += '{"record_id":"obs_power_loss_half_line","broken":true';
      }
      await fs.writeFile(path.join(v1Dir, `${type}.jsonl`), content, "utf8");
    } catch (error) {
      if (error.code !== "ENOENT") throw error;
    }
  }
  await fs.copyFile(
    seedStore.auditPath("coverage_assertion"),
    path.join(v1Dir, "audit", "coverage_assertion.jsonl"),
  );
  // Copy referenced blobs into v1 blobs/
  await fs.cp(seedStore.blobsDir, path.join(v1Dir, "blobs"), { recursive: true });

  // Add heavy v1 bloat that must be dropped
  await fs.writeFile(
    path.join(v1Dir, "feature_snapshot.jsonl"),
    `${"x".repeat(200_000)}\n`,
    "utf8",
  );
  await fs.writeFile(
    path.join(v1Dir, "indexes", "feature_snapshot.exact.jsonl"),
    `${"i".repeat(50_000)}\n`,
    "utf8",
  );
  await fs.mkdir(path.join(v1Dir, "blobs", "issued-evaluation"), { recursive: true });
  await fs.writeFile(
    path.join(v1Dir, "blobs", "issued-evaluation", "giant.json"),
    `${JSON.stringify({ pad: "z".repeat(300_000) })}\n`,
    "utf8",
  );
  await fs.writeFile(
    path.join(v1Dir, "prediction.jsonl"),
    `${"p".repeat(100_000)}\n`,
    "utf8",
  );
  await fs.writeFile(
    path.join(v1Dir, "prediction_settlement.jsonl"),
    `${"s".repeat(20_000)}\n`,
    "utf8",
  );

  // Add v1 models/champion.json + provider state + traffic monitor + web-push
  await writeJson(path.join(v1Dir, "models", "champion.json"), {
    ...legacyTrained.model,
    promoted_at: now.toISOString(),
  });
  await writeJson(path.join(v1Dir, "state", "x-provider.json"), {
    last_success_at: now.toISOString(),
    last_error: null,
  });
  await writeJson(path.join(v1Dir, "state", "rsshub-x-timeline-provider.json"), {
    last_success_at: now.toISOString(),
    last_error: null,
    cursor_status_id: "2075657265508647008",
  });
  await writeJson(path.join(v1Dir, "state", "traffic-monitor.json"), {
    schema_version: "traffic-monitor/1",
    next_alert_sequence: 4,
    alerts: [],
    buckets: [],
  });
  await writeJson(path.join(v1Dir, "state", "web-push-subscriptions.json"), {
    schema_version: "web-push-subscriptions/1",
    subscriptions: [],
  });

  // Add v1 publication-event.jsonl (3 events -> cursor = 3) + publication-projection.json
  const v1Events = [
    makePublicationEvent(1, "2026-07-22T15:00:00.000Z"),
    makePublicationEvent(2, "2026-07-22T16:00:00.000Z"),
    makePublicationEvent(3, "2026-07-22T17:00:00.000Z"),
  ];
  await fs.writeFile(
    path.join(v1Dir, "audit", "publication-event.jsonl"),
    `${v1Events.map((e) => JSON.stringify(e)).join("\n")}\n`,
    "utf8",
  );
  await writeJson(path.join(v1Dir, "state", "publication-projection.json"), {
    schema_version: "publication-projection/2",
    initialized_at: "2026-07-20T00:00:00.000Z",
    outcomes: {},
    authority_signal_ids: [],
    probability_watch: { active: false },
  });

  // Add v1 notification-forecast-inputs.json (14 inputs -> next_sequence = 15)
  const v1Inputs = Array.from({ length: 14 }, (_, idx) =>
    makeForecastInput(
      idx + 1,
      new Date(Date.UTC(2026, 6, 22, 10, idx * 10)).toISOString(),
    )
  );
  await writeJson(path.join(v1Dir, "state", "notification-forecast-inputs.json"), {
    schema_version: "notification-forecast-input-state/1",
    next_sequence: 15,
    outcome_revision_gate: v1Inputs.at(-1).outcome_revision_gate,
    inputs: v1Inputs,
  });

  // Add v1 state/probability-profile-snapshot.json covering all 28 UI horizons
  await writeJson(path.join(v1Dir, "state", "probability-profile-snapshot.json"), {
    schema_version: "probability-profile-snapshot/1",
    generated_at: now.toISOString(),
    profiles: UI_NOTIFICATION_HORIZON_HOURS.map((horizonHours) => ({
      horizon_hours: horizonHours,
      context_generation_hash: `sha256:${"e".repeat(64)}`,
      cached_at: now.toISOString(),
      expires_at: addHours(now, 1).toISOString(),
      profile: {
        schema_version: "notification-threshold-calibration/1",
        status: "available",
        horizon_hours: horizonHours,
        evaluation_cutoff: now.toISOString(),
        sample_count: 100,
        event_count: 4,
        points: [{ probability: 0.5, sample_count_above: 20, confidence_above: 0.2 }],
      },
    })),
  });

  // Snapshot source raw_observation.jsonl (with truncated tail) to verify source is NEVER mutated
  const sourceRawBefore = await fs.readFile(path.join(v1Dir, "raw_observation.jsonl"), "utf8");

  // Run migration!
  const report = await migrateV1ToV2({
    sourceDir: v1Dir,
    targetDir: v2Dir,
    config,
    now,
  });

  // 1. Source directory strictly untouched
  assert.equal(
    await fs.readFile(path.join(v1Dir, "raw_observation.jsonl"), "utf8"),
    sourceRawBefore,
    "migrate-v1 must never modify sourceDir",
  );
  assert.ok(report.canonical.raw_observation.dropped_trailing_bytes > 0);
  assert.ok(
    report.target_bytes < report.source_bytes,
    `v2 (${report.target_bytes}B) must be significantly smaller than bloated v1 (${report.source_bytes}B)`,
  );

  // 2. Bloat files absent in v2
  for (const forbidden of [
    "feature_snapshot.jsonl",
    "prediction.jsonl",
    "prediction_settlement.jsonl",
    "indexes",
    "canonical/blobs/issued-evaluation",
  ]) {
    await assert.rejects(fs.stat(path.join(v2Dir, forbidden)));
  }

  // 3. Portable active model & 28-horizon calibration profiles & delivery state present
  const v2Store = await new JsonlStore(v2Dir).init();
  const activeModel = await v2Store.readActiveModel();
  assert.equal(activeModel.schema_version, PORTABLE_MODEL_SCHEMA_VERSION);
  assert.equal(activeModel.architecture, RIDGE_ARCHITECTURE);
  assertPortableModel(activeModel, {
    featureNames: legacyTrained.model.feature_names,
    featureSchemaVersion: config.feature_schema_version,
  });
  const calProfiles = await v2Store.readPublishedJson("calibration-profiles");
  assert.equal(calProfiles.schema_version, CALIBRATION_PROFILES_SCHEMA_VERSION);
  assert.equal(Object.keys(calProfiles.horizons).length, 28);
  const deliveryTraffic = JSON.parse(
    await fs.readFile(path.join(v2Dir, "delivery", "traffic-monitor.json"), "utf8"),
  );
  assert.equal(deliveryTraffic.next_alert_sequence, 4);

  // 4. forecaster-web serves 200 immediately AND Telegram ForecasterClient resumes with ZERO duplicates!
  const publishedReader = createPublishedReader(v2Dir);
  const server = http.createServer(createRequestHandler({
    publishedReader,
    config,
    now: () => now,
  }));
  await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
  t.after(() => new Promise((resolve) => server.close(resolve)));
  const baseUrl = `http://127.0.0.1:${server.address().port}`;

  const client = new ForecasterClient({ apiBase: baseUrl });
  const health = await client.getHealth();
  assert.equal(health.http_status, 200);
  assert.equal(health.display_available, true);
  assert.equal(health.forecast.status, "fresh");
  assert.ok(health.current_prediction_ref?.snapshot_url);

  // Pre-migration Telegram cursors: events after=3, forecast-inputs after=14
  const eventsPage = await client.getNotificationEvents(3);
  assert.deepEqual(eventsPage.events, []);
  assert.equal(eventsPage.cursor, "3");

  const inputsPage = await client.getForecastInputs(14, { horizons: [4, 24] });
  assert.deepEqual(inputsPage.inputs, []);
  assert.equal(inputsPage.cursor, "14");

  // Run one fresh collector tick on v2 -> forecast-inputs advances seamlessly to sequence 15 (no 409!)
  const nextTick = addHours(now, 0.5);
  await v2Store.writeState("x-provider", {
    last_success_at: nextTick.toISOString(),
    last_error: null,
  });
  await collectAndProject(v2Store, config, {
    now: nextTick,
    collect: false,
    process: false,
  });
  const nextInputsPage = await client.getForecastInputs(14, { horizons: [4, 24] });
  assert.equal(nextInputsPage.inputs.length, 1);
  assert.equal(nextInputsPage.inputs[0].sequence, 15);
  assert.equal(nextInputsPage.cursor, "15");
});
