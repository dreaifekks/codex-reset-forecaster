#!/usr/bin/env node

import fs from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import process from "node:process";
import { loadConfig } from "./core/config.mjs";
import { recordRef } from "./core/records.mjs";
import { SqliteStore } from "./store/sqlite-store.mjs";
import { FixtureProvider } from "./providers/fixture-provider.mjs";
import { XProvider } from "./providers/x-provider.mjs";
import { XSearchGatewayProvider } from "./providers/x-search-gateway-provider.mjs";
import { HistoricalMonitorProvider } from "./providers/historical-monitor-provider.mjs";
import { TimelineJsonlProvider } from "./providers/timeline-jsonl-provider.mjs";
import { RsshubXProvider } from "./providers/rsshub-x-provider.mjs";
import { DEMO_CONFIG_OVERRIDES } from "./demo/config.mjs";
import { generateDemoHistory } from "./demo/history.mjs";
import { processRecords } from "./pipeline/run.mjs";
import { collectAndProject } from "./pipeline/collect-and-project.mjs";
import { exportTrainingBundle } from "./model/dataset-export.mjs";
import { trainModelBundleFromDataset } from "./model/batch-train.mjs";
import {
  publishModelBundle,
  reprocessCanonical,
} from "./model/batch-publish.mjs";
import { getReadiness } from "./runtime/readiness.mjs";
import { confirmManualPlatformReset } from "./operators/manual-reset.mjs";
import { migrateV1ToV2 } from "./operators/migrate-v1.mjs";
import { migrateV2ToSqlite } from "./operators/migrate-v2.mjs";
import {
  backupSnapshotToS3,
  pullAndPublishModelFromS3,
  pullDatasetFromS3,
  pushDatasetToS3,
  pushModelBundleToS3,
  restoreSnapshotFromS3,
} from "./storage/s3-sync.mjs";

function argument(name, fallback = null) {
  const index = process.argv.indexOf(name);
  return index === -1 ? fallback : process.argv[index + 1];
}

function output(value) {
  process.stdout.write(`${JSON.stringify(value, null, 2)}\n`);
}

function printHelp() {
  process.stdout.write(`Codex Reset Forecaster CLI (v0.8.0 — Three-Plane Architecture)

Commands:
  demo-seed [--now ISO]
      Seed synthetic demo history, run offline batch export + train + publish,
      and materialize published/serving-snapshot.json so forecaster-web serves 200.

  batch export-dataset --output DIR [--now ISO] [--min-training-days N]
      Export a self-contained training-bundle/1 directory from canonical/ (read-only).

  batch train --dataset DIR --output DIR [--now ISO]
      Train a portable model-bundle/1 from a training-bundle/1 directory (Node CPU).

  batch publish-model --bundle DIR [--force] [--force-provisional] [--skip-live-guard] [--now ISO]
      Validate and atomically deploy model-bundle/1 into models/ and published/.

  batch optimize [--publish] [--force] [--force-provisional] [--keep-artifacts DIR] [--now ISO]
      Run export-dataset -> Node CPU train -> optional publish-model in one command.

  batch reprocess [--apply] [--baseline-notifications] [--no-full-history] [--now ISO]
      Re-run canonical extraction/adjudication rules (read-only dry-run by default; full-history reset review enabled).

  batch s3-push-dataset [--now ISO] [--min-training-days N]
      Export training-bundle/1 (read-only) and upload <prefix>datasets/latest.tar.gz.

  batch s3-pull-dataset --output DIR
      Download and extract <prefix>datasets/latest.tar.gz into DIR (no local store needed).

  batch s3-push-model --bundle DIR
      Verify local model-bundle/1 manifest/hashes and upload <prefix>models/latest.tar.gz.

  batch s3-pull-model [--force] [--force-provisional] [--skip-live-guard] [--now ISO]
      Download <prefix>models/latest.tar.gz and activate locally via publishModelBundle.

  batch s3-backup [--bot-zh-dir DIR] [--bot-en-dir DIR] [--now ISO]
      Pack current data directory (and optional Bot state dirs) read-only and upload <prefix>snapshots/state-latest.tar.gz.

  batch s3-restore [--target DIR] [--bot-zh-dir DIR] [--bot-en-dir DIR] [--force] [--now ISO]
      Restore <prefix>snapshots/state-latest.tar.gz safely into DIR (and optional Bot dirs) with exact cursor continuity.

  migrate-v1 --source DIR --target DIR [--now ISO]
      Losslessly migrate a v1 data directory into slim SQLite v2 layout (strictly read-only on source).

  migrate-v2 --source DIR --target DIR [--now ISO]
      Slim and migrate a v0.8.0 JSONL v2 data directory into canonical/canonical.sqlite (strictly read-only on source).

  collector-once [--no-collect] [--now ISO]
      Run a single Plane 2 collect -> process -> inference -> project round.

  confirm-reset --offline --attest-platform --source-status STATUS --actor ID (--effective-at ISO | --ago-hours HOURS) [--note TEXT] [--now ISO]
      Record an authenticated operator silver-grade confirmation into canonical/.

  ingest-x | ingest-gateway [--query NAME] | ingest-rsshub | ingest-archive | ingest-timeline --file PATH
  process [--now ISO]
  status
`);
}

const command = process.argv[2] ?? "help";
const subcommand = command === "batch" ? (process.argv[3] ?? "help") : null;
const isHelpCommand = ["help", "--help", "-h"].includes(command) ||
  (command === "batch" && ["help", "--help", "-h"].includes(subcommand));
const knownCommands = new Set([
  "demo-seed",
  "batch",
  "migrate-v1",
  "migrate-v2",
  "collector-once",
  "ingest-x",
  "ingest-gateway",
  "ingest-rsshub",
  "ingest-archive",
  "ingest-timeline",
  "confirm-reset",
  "process",
  "status",
]);
const knownBatchSubcommands = new Set([
  "export-dataset",
  "train",
  "publish-model",
  "optimize",
  "reprocess",
  "s3-push-dataset",
  "s3-pull-dataset",
  "s3-push-model",
  "s3-pull-model",
  "s3-backup",
  "s3-restore",
]);

if (
  isHelpCommand ||
  !knownCommands.has(command) ||
  (command === "batch" && !knownBatchSubcommands.has(subcommand))
) {
  printHelp();
  process.exit(0);
}

const nowArgument = argument("--now");
const now = new Date(nowArgument ?? new Date().toISOString());
if (Number.isNaN(now.getTime())) {
  process.stderr.write(`Invalid --now timestamp: ${nowArgument}\n`);
  process.exit(1);
}

const needsConfig = !(command === "batch" && subcommand === "train");
const config = needsConfig
  ? await loadConfig({
      overrides: command === "demo-seed" ? DEMO_CONFIG_OVERRIDES : {},
    })
  : null;

const storelessBatchSubcommands = new Set([
  "train",
  "s3-pull-dataset",
  "s3-push-model",
  "s3-restore",
]);

const needsStore = command !== "migrate-v1" &&
  command !== "migrate-v2" &&
  !(command === "batch" && storelessBatchSubcommands.has(subcommand));

const readOnlyStore = command === "status" ||
  (command === "batch" && (
    subcommand === "export-dataset" ||
    subcommand === "s3-push-dataset" ||
    subcommand === "s3-backup"
  )) ||
  (command === "batch" && subcommand === "reprocess" && !process.argv.includes("--apply")) ||
  (command === "batch" && subcommand === "optimize" && !process.argv.includes("--publish"));

const store = needsStore
  ? await new SqliteStore(config.runtime.data_dir, { readOnly: readOnlyStore }).init()
  : null;

try {
  if (command === "demo-seed") {
    const fixture = generateDemoHistory({ now });
    const collection = await new FixtureProvider({
      items: fixture,
      name: "demo",
      now: () => now,
    }).collect(store);
    const processing = await processRecords(store, config, { now });
    const workDir = await fs.mkdtemp(path.join(os.tmpdir(), "reset-demo-seed-"));
    try {
      const datasetDir = path.join(workDir, "dataset");
      const bundleDir = path.join(workDir, "model-bundle");
      const exported = await exportTrainingBundle(store, config, {
        outputDir: datasetDir,
        now,
      });
      const trained = await trainModelBundleFromDataset({
        datasetDir,
        outputDir: bundleDir,
        now,
      });
      const published = await publishModelBundle(store, config, {
        bundleDir,
        forceProvisional: true,
        skipLiveGuard: true,
        now,
      });
      if (!published.published) {
        throw new Error(`Demo model publish failed: ${published.reason}`);
      }
      const projected = await collectAndProject(store, config, {
        now,
        collect: false,
        process: false,
        projectNotifications: true,
        s3Sync: false,
      });
      output({
        demo_data: fixture.metadata,
        collection,
        processing: {
          normalized: processing.normalized.normalized,
          linked: processing.linked.linked,
          adjudicated: processing.outcomes.adjudicated,
        },
        dataset_counts: exported.manifest.counts,
        model_version: trained.model.model_version,
        validation_status: trained.model.validation_status,
        evaluation: trained.evaluation_summary.metrics,
        gate: trained.evaluation_summary.gate,
        prediction_id: projected.forecast?.prediction?.record_id ?? null,
      });
    } finally {
      await fs.rm(workDir, { recursive: true, force: true });
    }
  } else if (command === "batch") {
    if (subcommand === "export-dataset") {
      const outputDir = argument("--output");
      if (!outputDir) throw new TypeError("batch export-dataset requires --output DIR");
      const minDaysRaw = argument("--min-training-days");
      const exported = await exportTrainingBundle(store, config, {
        outputDir,
        now,
        ...(minDaysRaw ? { minimumTrainingDays: Number(minDaysRaw) } : {}),
      });
      output({
        ok: true,
        output_dir: exported.output_dir,
        schema_version: exported.manifest.schema_version,
        knowledge_cutoff: exported.manifest.knowledge_cutoff,
        counts: exported.manifest.counts,
        row_pool_size: exported.row_pool_size,
      });
    } else if (subcommand === "train") {
      const datasetDir = argument("--dataset");
      const outputDir = argument("--output");
      if (!datasetDir || !outputDir) {
        throw new TypeError("batch train requires --dataset DIR --output DIR");
      }
      const trained = await trainModelBundleFromDataset({
        datasetDir,
        outputDir,
        now,
      });
      output({
        ok: true,
        output_dir: trained.output_dir,
        manifest: trained.manifest,
        metrics: trained.evaluation_summary.metrics,
        gate: trained.evaluation_summary.gate,
      });
    } else if (subcommand === "publish-model") {
      const bundleDir = argument("--bundle");
      if (!bundleDir) throw new TypeError("batch publish-model requires --bundle DIR");
      const result = await publishModelBundle(store, config, {
        bundleDir,
        force: process.argv.includes("--force"),
        forceProvisional: process.argv.includes("--force-provisional"),
        skipLiveGuard: process.argv.includes("--skip-live-guard"),
        now,
      });
      if (!result.published) {
        output(result);
        process.exitCode = 1;
      } else {
        output({
          ok: true,
          published: true,
          reason: result.reason,
          model_version: result.model.model_version,
          artifact_hash: result.model.artifact_hash,
          architecture: result.model.architecture,
          compute_backend: result.model.compute_backend,
          validation_status: result.model.validation_status,
        });
      }
    } else if (subcommand === "optimize") {
      const keepDir = argument("--keep-artifacts");
      const workDir = keepDir
        ? path.resolve(keepDir)
        : await fs.mkdtemp(path.join(os.tmpdir(), "reset-batch-optimize-"));
      try {
        const datasetDir = path.join(workDir, "training-bundle");
        const bundleDir = path.join(workDir, "model-bundle");
        const exported = await exportTrainingBundle(store, config, {
          outputDir: datasetDir,
          now,
        });
        const trained = await trainModelBundleFromDataset({
          datasetDir,
          outputDir: bundleDir,
          now,
        });
        let publishResult = null;
        if (process.argv.includes("--publish")) {
          publishResult = await publishModelBundle(store, config, {
            bundleDir,
            force: process.argv.includes("--force"),
            forceProvisional: process.argv.includes("--force-provisional"),
            skipLiveGuard: process.argv.includes("--skip-live-guard"),
            now,
          });
          if (!publishResult.published) {
            process.exitCode = 1;
          }
        }
        output({
          ok: !publishResult || publishResult.published,
          dataset_counts: exported.manifest.counts,
          model_version: trained.model.model_version,
          artifact_hash: trained.model.artifact_hash,
          validation_status: trained.model.validation_status,
          metrics: trained.evaluation_summary.metrics,
          gate: trained.evaluation_summary.gate,
          published: publishResult
            ? { published: publishResult.published, reason: publishResult.reason }
            : null,
          ...(keepDir ? { artifacts_dir: workDir } : {}),
        });
      } finally {
        if (!keepDir) {
          await fs.rm(workDir, { recursive: true, force: true });
        }
      }
    } else if (subcommand === "reprocess") {
      const apply = process.argv.includes("--apply");
      const baselineNotifications = process.argv.includes("--baseline-notifications");
      if (baselineNotifications && !apply) {
        throw new TypeError("batch reprocess --baseline-notifications requires --apply");
      }
      output(await reprocessCanonical(store, config, {
        apply,
        fullHistory: !process.argv.includes("--no-full-history"),
        baselineNotifications,
        now,
      }));
    } else if (subcommand === "s3-push-dataset") {
      const minDaysRaw = argument("--min-training-days");
      output(await pushDatasetToS3(store, config, {
        now,
        ...(minDaysRaw ? { minimumTrainingDays: Number(minDaysRaw) } : {}),
      }));
    } else if (subcommand === "s3-pull-dataset") {
      const outputDir = argument("--output");
      if (!outputDir) {
        throw new TypeError("batch s3-pull-dataset requires --output DIR");
      }
      output(await pullDatasetFromS3(config, { outputDir }));
    } else if (subcommand === "s3-push-model") {
      const bundleDir = argument("--bundle");
      if (!bundleDir) {
        throw new TypeError("batch s3-push-model requires --bundle DIR");
      }
      output(await pushModelBundleToS3(config, { bundleDir }));
    } else if (subcommand === "s3-pull-model") {
      const result = await pullAndPublishModelFromS3(store, config, {
        force: process.argv.includes("--force"),
        forceProvisional: process.argv.includes("--force-provisional"),
        skipLiveGuard: process.argv.includes("--skip-live-guard"),
        now,
      });
      if (!result.published) {
        output(result);
        process.exitCode = 1;
      } else {
        output({
          ok: true,
          published: true,
          key: result.key,
          etag: result.etag,
          reason: result.reason,
          model_version: result.model.model_version,
          artifact_hash: result.model.artifact_hash,
          architecture: result.model.architecture,
          compute_backend: result.model.compute_backend,
          validation_status: result.model.validation_status,
        });
      }
    } else if (subcommand === "s3-backup") {
      const botZhDir = argument("--bot-zh-dir") ?? config.runtime.s3_sync.bot_zh_data_dir;
      const botEnDir = argument("--bot-en-dir") ?? config.runtime.s3_sync.bot_en_data_dir;
      output(await backupSnapshotToS3(config.runtime.data_dir, config, {
        now,
        botZhDir,
        botEnDir,
      }));
    } else if (subcommand === "s3-restore") {
      const botZhDir = argument("--bot-zh-dir") ?? config.runtime.s3_sync.bot_zh_data_dir;
      const botEnDir = argument("--bot-en-dir") ?? config.runtime.s3_sync.bot_en_data_dir;
      output(await restoreSnapshotFromS3(config, {
        targetDir: argument("--target") ?? config.runtime.data_dir,
        botZhDir,
        botEnDir,
        force: process.argv.includes("--force"),
        now,
      }));
    } else {
      printHelp();
    }
  } else if (command === "migrate-v1") {
    const sourceDir = argument("--source");
    const targetDir = argument("--target");
    if (!sourceDir || !targetDir) {
      throw new TypeError("migrate-v1 requires --source DIR --target DIR");
    }
    output(await migrateV1ToV2({ sourceDir, targetDir, config, now }));
  } else if (command === "migrate-v2") {
    const sourceDir = argument("--source");
    const targetDir = argument("--target");
    if (!sourceDir || !targetDir) {
      throw new TypeError("migrate-v2 requires --source DIR --target DIR");
    }
    output(await migrateV2ToSqlite({ sourceDir, targetDir, config, now }));
  } else if (command === "collector-once") {
    const result = await collectAndProject(store, config, {
      ...(nowArgument ? { now } : {}),
      collect: !process.argv.includes("--no-collect"),
      process: true,
      projectNotifications: true,
    });
    output({
      status: result.status,
      prediction_id: result.forecast?.prediction?.record_id ?? null,
      model_version: result.runtime_state?.last_model_version ?? null,
      duration_ms: result.runtime_state?.last_run_duration_ms ?? null,
      collection: result.collection,
      s3_sync: result.s3_sync ?? null,
    });
  } else if (command === "ingest-x") {
    output(await new XProvider({
      config: config.providers.x,
      target: config.target,
    }).collect(store));
  } else if (command === "ingest-gateway") {
    const gatewayConfig = structuredClone(config.providers.x_search_gateway);
    const queryName = argument("--query");
    if (queryName) {
      gatewayConfig.queries = gatewayConfig.queries.filter(
        (query) => query.name === queryName,
      );
      if (gatewayConfig.queries.length === 0) {
        throw new Error(`Unknown X Search Gateway query: ${queryName}`);
      }
    }
    output(await new XSearchGatewayProvider({ config: gatewayConfig }).collect(store));
  } else if (command === "ingest-rsshub") {
    output(await new RsshubXProvider({
      config: config.providers.rsshub_x_timeline,
    }).collect(store));
  } else if (command === "ingest-archive") {
    output(await new HistoricalMonitorProvider({
      config: config.providers.historical_monitor,
      target: config.target,
      outcomeDefinition: config.outcome_definition,
      evidencePolicy: config.live_evidence_policy,
    }).collect(store, { force: true }));
  } else if (command === "ingest-timeline") {
    const filePath = argument("--file");
    if (!filePath) throw new TypeError("ingest-timeline requires --file PATH");
    output(await new TimelineJsonlProvider({ filePath, config }).collect(store));
  } else if (command === "confirm-reset") {
    if (!process.argv.includes("--offline")) {
      throw new Error(
        "confirm-reset requires --offline after the live collector has been stopped",
      );
    }
    if (!process.argv.includes("--attest-platform")) {
      throw new Error(
        "confirm-reset requires --attest-platform to distinguish a platform outcome from personal quota state",
      );
    }
    const sourceStatus = argument("--source-status");
    const actor = argument("--actor");
    const effectiveAtArgument = argument("--effective-at");
    const agoHoursArgument = argument("--ago-hours");
    if (!sourceStatus || !actor) {
      throw new TypeError(
        "confirm-reset requires --source-status STATUS and --actor ID",
      );
    }
    if (Boolean(effectiveAtArgument) === Boolean(agoHoursArgument)) {
      throw new TypeError(
        "confirm-reset requires exactly one of --effective-at ISO or --ago-hours HOURS",
      );
    }
    let effectiveAt = effectiveAtArgument;
    if (agoHoursArgument) {
      const agoHours = Number(agoHoursArgument);
      if (!Number.isFinite(agoHours) || agoHours <= 0 || agoHours > 168) {
        throw new RangeError("--ago-hours must be greater than 0 and at most 168");
      }
      effectiveAt = new Date(now.getTime() - agoHours * 3_600_000);
    }
    const result = await confirmManualPlatformReset(store, config, {
      sourceStatus,
      effectiveAt,
      actor,
      note: argument("--note", ""),
      knownAt: now,
    });
    output({
      inserted: result.inserted,
      unchanged: result.unchanged,
      reason: result.reason,
      outcome_ref: recordRef(result.outcome),
      observation_ref: recordRef(result.observation),
      candidate_ref: recordRef(result.candidate),
      status: result.outcome.data.status,
      label_grade: result.outcome.data.label_grade,
      occurred_time_range: result.outcome.data.occurred_time_range,
      known_at: result.outcome.data.known_at,
    });
  } else if (command === "process") {
    output(await processRecords(store, config, { now }));
  } else if (command === "status") {
    output(await getReadiness(store, config, { now }));
  } else {
    printHelp();
  }
} catch (error) {
  process.stderr.write(`${error.stack ?? error.message}\n`);
  process.exitCode = 1;
} finally {
  store?.close?.();
}
