import fs from "node:fs/promises";
import path from "node:path";
import {
  CALIBRATION_PROFILES_SCHEMA_VERSION,
  NOTIFICATION_THRESHOLD_CALIBRATION_VERSION,
} from "../core/calibration-contract.mjs";
import { JsonlStore } from "../store/jsonl-store.mjs";
import { DeliveryStore } from "../store/delivery-store.mjs";
import {
  assertPortableModel,
  buildPortableRidgeModel,
  isPortableModel,
  OFFLINE_EVALUATION_SUMMARY_SCHEMA_VERSION,
} from "../model/portable-model.mjs";
import {
  MODEL_VERSION_PREFIX,
  modelReleaseFromVersion,
} from "../model/model-version.mjs";
import { modelContractHash } from "../model/contract.mjs";
import { FEATURE_NAMES } from "../model/features.mjs";
import {
  FORECAST_INPUT_META_SCHEMA_VERSION,
  DEFAULT_FORECAST_INPUT_RETENTION,
} from "../notifications/forecast-input.mjs";
import { PUBLICATION_META_SCHEMA_VERSION } from "../notifications/ledger.mjs";
import { collectAndProject } from "../pipeline/collect-and-project.mjs";

const CANONICAL_FILES = [
  "raw_observation",
  "normalized_signal",
  "event_candidate",
  "impact_episode",
  "reset_outcome",
];
const IGNORED_BLOB_NAMESPACES = new Set([
  "issued-evaluation",
  "walk-forward-evaluation",
]);

async function readJsonIfExists(filePath) {
  try {
    return JSON.parse(await fs.readFile(filePath, "utf8"));
  } catch (error) {
    if (error.code === "ENOENT") return null;
    throw error;
  }
}

async function writeTextAtomic(filePath, text) {
  await fs.mkdir(path.dirname(filePath), { recursive: true });
  const tempPath = `${filePath}.tmp.${process.pid}.${Date.now()}`;
  await fs.writeFile(tempPath, text, "utf8");
  await fs.rename(tempPath, filePath);
}

async function writeJsonAtomic(filePath, value) {
  await writeTextAtomic(filePath, `${JSON.stringify(value, null, 2)}\n`);
}

/**
 * Reads a v1 JSONL file strictly read-only, dropping any trailing incomplete
 * line caused by an unclean shutdown without touching the source file.
 */
async function readCompleteJsonlLines(filePath) {
  let content;
  try {
    content = await fs.readFile(filePath, "utf8");
  } catch (error) {
    if (error.code === "ENOENT") {
      return { exists: false, records: [], rawLines: [], droppedTrailingBytes: 0 };
    }
    throw error;
  }
  const hasTrailingNewline = content.endsWith("\n");
  const lines = content.split("\n");
  let droppedTrailingBytes = 0;
  if (!hasTrailingNewline && lines.length > 0) {
    const tail = lines.pop();
    if (tail && tail.trim().length > 0) {
      try {
        JSON.parse(tail);
        lines.push(tail);
      } catch {
        droppedTrailingBytes = Buffer.byteLength(tail, "utf8");
      }
    }
  }
  const records = [];
  const rawLines = [];
  for (const line of lines) {
    const trimmed = line.trim();
    if (!trimmed) continue;
    try {
      const parsed = JSON.parse(trimmed);
      records.push(parsed);
      rawLines.push(trimmed);
    } catch {
      droppedTrailingBytes += Buffer.byteLength(trimmed, "utf8");
    }
  }
  return { exists: true, records, rawLines, droppedTrailingBytes };
}

function collectBlobRefs(value, out) {
  if (typeof value === "string") {
    if (/^blobs\/[a-zA-Z0-9_-]+\/[a-f0-9]{16,64}\.json$/.test(value)) {
      const ns = value.split("/")[1];
      if (!IGNORED_BLOB_NAMESPACES.has(ns)) out.add(value);
    }
    return;
  }
  if (Array.isArray(value)) {
    for (const item of value) collectBlobRefs(item, out);
    return;
  }
  if (value && typeof value === "object") {
    for (const v of Object.values(value)) collectBlobRefs(v, out);
  }
}

async function copyFileIfExists(src, dst) {
  try {
    await fs.mkdir(path.dirname(dst), { recursive: true });
    await fs.copyFile(src, dst);
    return true;
  } catch (error) {
    if (error.code === "ENOENT") return false;
    throw error;
  }
}

async function directorySizeBytes(rootDir) {
  let total = 0;
  async function walk(dir) {
    let entries;
    try {
      entries = await fs.readdir(dir, { withFileTypes: true });
    } catch (error) {
      if (error.code === "ENOENT") return;
      throw error;
    }
    for (const entry of entries) {
      const full = path.join(dir, entry.name);
      if (entry.isDirectory()) {
        await walk(full);
      } else if (entry.isFile()) {
        const stats = await fs.stat(full).catch(() => null);
        if (stats) total += stats.size;
      }
    }
  }
  await walk(rootDir);
  return total;
}

function convertV1EvaluationSummary(v1Eval, activeModel, config, nowIso) {
  if (!v1Eval || typeof v1Eval !== "object") return null;
  if (v1Eval.schema_version === OFFLINE_EVALUATION_SUMMARY_SCHEMA_VERSION) {
    return v1Eval;
  }
  if (!v1Eval.metrics || !v1Eval.gate) return null;
  return {
    schema_version: OFFLINE_EVALUATION_SUMMARY_SCHEMA_VERSION,
    evaluation_version: v1Eval.evaluation_version ?? "reset-evaluation/0.4.0",
    mode: "walk_forward",
    evidence_mode: v1Eval.evidence_mode ?? "historical_walk_forward",
    generated_at: v1Eval.generated_at ?? nowIso,
    evaluation_cutoff: v1Eval.evaluation_cutoff ?? nowIso,
    compute_backend: "migrated-v1",
    validation_status: activeModel?.validation_status ??
      (v1Eval.gate?.passed ? "validated" : "provisional"),
    outcome_coverage_providers:
      v1Eval.outcome_coverage_providers ??
      [...(config.model?.outcome_coverage_providers ?? [])],
    model: {
      model_version: activeModel?.model_version ??
        v1Eval.candidate?.model_version ?? "migrated-v1",
      artifact_hash: activeModel?.artifact_hash ??
        v1Eval.candidate?.artifact_hash ?? "0".repeat(64),
      architecture: activeModel?.architecture ?? "ridge_logistic_hazard/1",
      compute_backend: activeModel?.compute_backend ?? "migrated-v1",
      feature_schema_version:
        activeModel?.feature_schema_version ?? config.feature_schema_version,
      model_contract_hash:
        activeModel?.model_contract_hash ?? modelContractHash(config),
      training_cutoff: activeModel?.training_cutoff ??
        v1Eval.evaluation_cutoff ?? nowIso,
    },
    alert_policy: v1Eval.alert_policy ?? {
      type: "fixed_top_n_per_fold",
      budget: config.model?.promotion?.top_window_hours_per_week ?? 36,
      tie_breaker: "earlier_anchor",
    },
    folds: Array.isArray(v1Eval.folds) ? v1Eval.folds : [],
    rejected_folds: Array.isArray(v1Eval.rejected_folds)
      ? v1Eval.rejected_folds
      : [],
    fold_dispositions: Array.isArray(v1Eval.fold_dispositions)
      ? v1Eval.fold_dispositions
      : [],
    provenance: {
      ...(v1Eval.provenance ?? {}),
      migrated_from_v1: true,
    },
    metrics: v1Eval.metrics,
    calibration: Array.isArray(v1Eval.calibration) ? v1Eval.calibration : [],
    events: Array.isArray(v1Eval.events) ? v1Eval.events : [],
    gate: v1Eval.gate,
  };
}

function convertV1CalibrationSnapshot(v1Snapshot, activeModel, nowIso) {
  if (!v1Snapshot || typeof v1Snapshot !== "object") return null;
  if (v1Snapshot.schema_version === CALIBRATION_PROFILES_SCHEMA_VERSION) {
    return v1Snapshot;
  }
  if (!Array.isArray(v1Snapshot.profiles) || v1Snapshot.profiles.length === 0) {
    return null;
  }
  const horizons = {};
  let evaluationCutoff = v1Snapshot.generated_at ?? nowIso;
  let modelRelease = activeModel?.model_version
    ? (modelReleaseFromVersion(activeModel.model_version) ?? MODEL_VERSION_PREFIX)
    : MODEL_VERSION_PREFIX;
  for (const entry of v1Snapshot.profiles) {
    const h = Number(entry?.horizon_hours ?? entry?.profile?.horizon_hours);
    const profile = entry?.profile;
    if (
      !Number.isInteger(h) ||
      h < 1 ||
      h > 168 ||
      !profile ||
      profile.schema_version !== NOTIFICATION_THRESHOLD_CALIBRATION_VERSION
    ) {
      continue;
    }
    horizons[String(h)] = profile;
    if (profile.evaluation_cutoff) evaluationCutoff = profile.evaluation_cutoff;
    if (profile.model_release) modelRelease = profile.model_release;
  }
  if (Object.keys(horizons).length === 0) return null;
  return {
    schema_version: CALIBRATION_PROFILES_SCHEMA_VERSION,
    generated_at: v1Snapshot.generated_at ?? nowIso,
    evaluation_cutoff: evaluationCutoff,
    model_version: activeModel?.model_version ?? `${modelRelease}-migrated`,
    artifact_hash: activeModel?.artifact_hash ?? "0".repeat(64),
    model_release: modelRelease,
    compute_backend: activeModel?.compute_backend ?? "migrated-v1",
    source_mode: "migrated_v1_as_issued",
    horizons,
  };
}

/**
 * Lossless one-shot v1 -> v2 data migration tool.
 *
 * Strictly READ-ONLY on `sourceDir` (never writes or mutates any source file).
 * Skips v1 bloat (`feature_snapshot.jsonl`, `indexes/`, `blobs/issued-evaluation/`,
 * `prediction.jsonl`, `prediction_settlement.jsonl`).
 * Preserves canonical facts, referenced blobs, provider cursors, active model,
 * calibration profiles, notification cursors (zero duplicate resend!), traffic
 * monitor alerts, and web-push subscriptions, then performs an offline
 * projection so `forecaster-web` starts immediately at 200/fresh.
 */
export async function migrateV1ToV2({
  sourceDir,
  targetDir,
  config,
  now = new Date(),
  retainedInputs = null,
} = {}) {
  if (!sourceDir || !targetDir) {
    throw new TypeError("migrateV1ToV2 requires sourceDir and targetDir");
  }
  const absSource = path.resolve(sourceDir);
  const absTarget = path.resolve(targetDir);
  if (absSource === absTarget) {
    throw new Error("migrateV1ToV2 targetDir must differ from sourceDir");
  }
  const migrationTime = new Date(now);
  if (Number.isNaN(migrationTime.getTime())) {
    throw new TypeError("Invalid migration timestamp");
  }
  const nowIso = migrationTime.toISOString();
  const retentionLimit = Number.isInteger(retainedInputs) && retainedInputs >= 32
    ? retainedInputs
    : (config?.runtime?.publication?.forecast_input_retention ??
      DEFAULT_FORECAST_INPUT_RETENTION);

  const sourceBytes = await directorySizeBytes(absSource);

  const targetStore = new JsonlStore(absTarget);
  await targetStore.init();
  const deliveryStore = new DeliveryStore(absTarget);
  await deliveryStore.init();

  const report = {
    schema_version: "migration-v1-to-v2-report/1",
    migrated_at: nowIso,
    source_dir: absSource,
    target_dir: absTarget,
    source_bytes: sourceBytes,
    target_bytes: 0,
    canonical: {},
    blobs_copied: 0,
    blobs_missing: 0,
    provider_states_copied: [],
    other_states_copied: [],
    active_model: null,
    evaluation_summary_migrated: false,
    calibration_profiles_migrated: false,
    publication_events: { count: 0, cursor: 0 },
    forecast_inputs: { count: 0, next_sequence: 1, trimmed: 0 },
    delivery_migrated: [],
    offline_projection: null,
  };

  // 1. Copy canonical fact JSONL files + collect referenced evidence blobs
  const referencedBlobs = new Set();
  for (const type of CANONICAL_FILES) {
    const srcPath = path.join(absSource, `${type}.jsonl`);
    const parsed = await readCompleteJsonlLines(srcPath);
    if (parsed.rawLines.length > 0) {
      await writeTextAtomic(
        targetStore.recordPath(type),
        `${parsed.rawLines.join("\n")}\n`,
      );
      for (const rec of parsed.records) collectBlobRefs(rec, referencedBlobs);
    }
    report.canonical[type] = {
      records: parsed.records.length,
      dropped_trailing_bytes: parsed.droppedTrailingBytes,
    };
  }

  // 2. Copy canonical/audit/coverage_assertion.jsonl + collect its referenced blobs
  const covSrc = path.join(absSource, "audit", "coverage_assertion.jsonl");
  const covParsed = await readCompleteJsonlLines(covSrc);
  if (covParsed.rawLines.length > 0) {
    await writeTextAtomic(
      targetStore.auditPath("coverage_assertion"),
      `${covParsed.rawLines.join("\n")}\n`,
    );
    for (const rec of covParsed.records) collectBlobRefs(rec, referencedBlobs);
  }
  report.canonical.coverage_assertion = {
    records: covParsed.records.length,
    dropped_trailing_bytes: covParsed.droppedTrailingBytes,
  };

  // 3. Copy ONLY referenced evidence/coverage blobs (never blobs/issued-evaluation/)
  for (const relBlob of referencedBlobs) {
    const srcBlob = path.join(absSource, relBlob);
    // relBlob starts with "blobs/<ns>/<file>.json" -> store under canonical/blobs/<ns>/<file>.json
    const dstBlob = path.join(targetStore.canonicalDir, relBlob);
    const copied = await copyFileIfExists(srcBlob, dstBlob);
    if (copied) report.blobs_copied += 1;
    else report.blobs_missing += 1;
  }

  // 4. Copy provider cursors, normalization, reset-review, and publication-projection state
  const srcStateDir = path.join(absSource, "state");
  let stateEntries = [];
  try {
    stateEntries = await fs.readdir(srcStateDir, { withFileTypes: true });
  } catch (error) {
    if (error.code !== "ENOENT") throw error;
  }
  const keepExactStates = new Set([
    "normalization.json",
    "reset-review.json",
    "publication-projection.json",
  ]);
  for (const entry of stateEntries) {
    if (!entry.isFile() || !entry.name.endsWith(".json")) continue;
    const isProviderState = entry.name.endsWith("-provider.json");
    if (!isProviderState && !keepExactStates.has(entry.name)) continue;
    const copied = await copyFileIfExists(
      path.join(srcStateDir, entry.name),
      path.join(targetStore.stateDir, entry.name),
    );
    if (copied) {
      if (isProviderState) report.provider_states_copied.push(entry.name);
      else report.other_states_copied.push(entry.name);
    }
  }

  // 5. Migrate active model (champion.json preferred, else challenger.json) -> portable-model/1
  const srcModelsDir = path.join(absSource, "models");
  const championV1 = await readJsonIfExists(path.join(srcModelsDir, "champion.json"));
  const challengerV1 = championV1
    ? null
    : await readJsonIfExists(path.join(srcModelsDir, "challenger.json"));
  const activeV1 = championV1 ?? challengerV1;
  let activeModel = null;
  if (activeV1) {
    const validationStatus = championV1 ? "validated" : "provisional";
    activeModel = isPortableModel(activeV1)
      ? activeV1
      : buildPortableRidgeModel(activeV1, {
          validationStatus,
          computeBackend: "migrated-v1",
          modelContractHash: activeV1.model_contract_hash ?? modelContractHash(config),
          featureSchemaVersion:
            activeV1.feature_schema_version ?? config.feature_schema_version,
        });
    assertPortableModel(activeModel, {
      featureNames: FEATURE_NAMES,
      featureSchemaVersion: config.feature_schema_version,
      requireConverged: false,
    });
    await targetStore.writeModelArtifact(activeModel.artifact_hash, activeModel);
    await targetStore.writeActiveModel(activeModel);
    report.active_model = {
      source: championV1 ? "champion.json" : "challenger.json",
      model_version: activeModel.model_version,
      artifact_hash: activeModel.artifact_hash,
      validation_status: activeModel.validation_status,
      architecture: activeModel.architecture,
    };
  }

  // 6. Migrate evaluation summary (champion-evaluation.json or walk-forward-summary.json)
  const v1Eval =
    (await readJsonIfExists(path.join(srcStateDir, "champion-evaluation.json"))) ??
    (await readJsonIfExists(path.join(srcStateDir, "walk-forward-summary.json")));
  const convertedEval = convertV1EvaluationSummary(
    v1Eval,
    activeModel,
    config,
    nowIso,
  );
  if (convertedEval) {
    await targetStore.writePublishedJson("evaluation-summary", convertedEval);
    report.evaluation_summary_migrated = true;
  }

  // 7. Migrate calibration profiles (probability-profile-snapshot.json -> calibration-profiles.json)
  const v1Cal = await readJsonIfExists(
    path.join(srcStateDir, "probability-profile-snapshot.json"),
  );
  const convertedCal = convertV1CalibrationSnapshot(v1Cal, activeModel, nowIso);
  if (convertedCal) {
    await targetStore.writePublishedJson("calibration-profiles", convertedCal);
    report.calibration_profiles_migrated = true;
  }

  // 8. Migrate publication-event ledger with EXACT sequence continuity
  const pubSrc = path.join(absSource, "audit", "publication-event.jsonl");
  const pubParsed = await readCompleteJsonlLines(pubSrc);
  const pubEvents = [...pubParsed.records].sort(
    (left, right) => left.sequence - right.sequence,
  );
  if (pubEvents.length > 0) {
    await writeTextAtomic(
      path.join(targetStore.publishedDir, "publication-events.jsonl"),
      `${pubEvents.map((ev) => JSON.stringify(ev)).join("\n")}\n`,
    );
  }
  const pubCursor = pubEvents.at(-1)?.sequence ?? 0;
  await writeJsonAtomic(
    path.join(targetStore.publishedDir, "publication-events-meta.json"),
    {
      schema_version: PUBLICATION_META_SCHEMA_VERSION,
      cursor: pubCursor,
      count: pubEvents.length,
      updated_at: nowIso,
    },
  );
  report.publication_events = { count: pubEvents.length, cursor: pubCursor };

  // 9. Migrate notification-forecast-inputs with EXACT next_sequence & outcome_revision_gate
  const v1ForecastInputs = await readJsonIfExists(
    path.join(srcStateDir, "notification-forecast-inputs.json"),
  );
  if (v1ForecastInputs && Array.isArray(v1ForecastInputs.inputs)) {
    const sortedInputs = [...v1ForecastInputs.inputs].sort(
      (left, right) => left.sequence - right.sequence,
    );
    const trimmedCount = Math.max(0, sortedInputs.length - retentionLimit);
    const keptInputs = sortedInputs.slice(trimmedCount);
    const lastInput = keptInputs.at(-1) ?? null;
    const nextSequence = Number.isSafeInteger(v1ForecastInputs.next_sequence)
      ? Math.max(v1ForecastInputs.next_sequence, (lastInput?.sequence ?? 0) + 1)
      : (lastInput?.sequence ?? 0) + 1;
    if (keptInputs.length > 0) {
      await writeTextAtomic(
        path.join(targetStore.publishedDir, "forecast-inputs.jsonl"),
        `${keptInputs.map((entry) => JSON.stringify(entry)).join("\n")}\n`,
      );
    }
    await writeJsonAtomic(
      path.join(targetStore.publishedDir, "forecast-inputs-meta.json"),
      {
        schema_version: FORECAST_INPUT_META_SCHEMA_VERSION,
        next_sequence: nextSequence,
        tail_sequence: nextSequence - 1,
        floor_sequence: keptInputs[0]?.sequence ?? nextSequence,
        retained_count: keptInputs.length,
        retained_limit: retentionLimit,
        last_input_id: lastInput?.input_id ?? v1ForecastInputs.last_input_id ?? null,
        outcome_revision_gate: v1ForecastInputs.outcome_revision_gate ?? {
          revision_token: null,
          latest_known_at: null,
          closes_episode: false,
          current_outcomes: [],
        },
        updated_at: nowIso,
      },
    );
    report.forecast_inputs = {
      count: keptInputs.length,
      next_sequence: nextSequence,
      tail_sequence: nextSequence - 1,
      trimmed: trimmedCount,
    };
  }

  // 10. Migrate delivery state (traffic-monitor.json & web-push.json)
  for (const name of ["traffic-monitor.json", "web-push.json"]) {
    const copied = await copyFileIfExists(
      path.join(srcStateDir, name),
      path.join(deliveryStore.deliveryDir, name),
    );
    if (copied) report.delivery_migrated.push(name);
  }

  // 11. Run offline projectOnly so published/serving-snapshot.json is immediately
  // ready at 200/fresh without contacting the network or advancing notification cursors!
  const projection = await collectAndProject(targetStore, config, {
    now: migrationTime,
    collect: false,
    process: false,
    projectNotifications: false,
  });
  report.offline_projection = {
    status: projection.status,
    prediction_id: projection.forecast?.prediction?.record_id ?? null,
    serving_ready: projection.snapshot?.readiness?.serving_ready ?? false,
    forecast_status: projection.snapshot?.readiness?.current_forecast?.status ?? null,
  };

  report.target_bytes = await directorySizeBytes(absTarget);
  return report;
}
