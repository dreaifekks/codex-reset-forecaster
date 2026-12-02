import fs from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { hashLabel } from "../core/hash.mjs";
import { isServingSnapshotUsable } from "../core/serving-snapshot-contract.mjs";
import { exportTrainingBundle } from "../model/dataset-export.mjs";
import { publishModelBundle } from "../model/batch-publish.mjs";
import {
  assertPortableModel,
  MODEL_BUNDLE_SCHEMA_VERSION,
} from "../model/portable-model.mjs";
import { JsonlStore } from "../store/jsonl-store.mjs";
import { createS3Client, S3Error } from "./s3-client.mjs";
import {
  extractTarGzToDirectory,
  packDirectoryToTarGz,
  sanitizeArchiveEntryPath,
} from "./tar-archive.mjs";

export const S3_SYNC_STATE_NAME = "s3-sync";
export const S3_SYNC_STATE_SCHEMA_VERSION = "s3-sync-state/1";

export const SNAPSHOT_ROOT_DIRS = Object.freeze([
  "canonical",
  "blobs",
  "models",
  "published",
  "delivery",
  "state",
]);

const SNAPSHOT_ROOT_SET = new Set(SNAPSHOT_ROOT_DIRS);
const SNAPSHOT_REQUIRED_ANY_DIRS = ["canonical", "published", "state"];

export function normalizeS3Prefix(prefix) {
  if (typeof prefix !== "string") return "";
  const cleaned = prefix.trim().replace(/^\/+/, "").replace(/\/+$/, "");
  return cleaned ? `${cleaned}/` : "";
}

export function s3ObjectKeys(prefix = "") {
  const normalized = normalizeS3Prefix(prefix);
  return {
    dataset: `${normalized}datasets/latest.tar.gz`,
    model: `${normalized}models/latest.tar.gz`,
    snapshot: `${normalized}snapshots/state-latest.tar.gz`,
  };
}

export function isTempFileName(name) {
  return (
    name.startsWith(".tmp") ||
    name.includes(".tmp.") ||
    name.endsWith(".tmp") ||
    name.startsWith(".s3-restore-")
  );
}

export function createS3ClientFromConfig(
  config,
  {
    fetchFn = fetch,
    env = process.env,
    now = () => new Date(),
    credentials = null,
  } = {},
) {
  const s3Config = config?.runtime?.s3_sync ?? {};
  if (!s3Config.endpoint || !s3Config.bucket) {
    throw new S3Error(
      "S3 sync requires runtime.s3_sync.endpoint (S3_ENDPOINT) and runtime.s3_sync.bucket (S3_BUCKET)",
      { code: "S3_NOT_CONFIGURED" },
    );
  }
  return createS3Client({
    endpoint: s3Config.endpoint,
    region: s3Config.region ?? "auto",
    bucket: s3Config.bucket,
    forcePathStyle: s3Config.force_path_style !== false,
    credentialsFile: s3Config.credentials_file ?? null,
    credentials,
    requestTimeoutMs: s3Config.request_timeout_ms ?? 60_000,
    fetchFn,
    env,
    now,
  });
}

function defaultSyncState() {
  return {
    schema_version: S3_SYNC_STATE_SCHEMA_VERSION,
    updated_at: null,
    last_processed_model_etag: null,
    last_model_check_at: null,
    last_model_pull_at: null,
    last_model_pull_status: null,
    last_model_pull_reason: null,
    last_published_model_version: null,
    last_published_artifact_hash: null,
    last_dataset_push_at: null,
    last_dataset_etag: null,
    last_dataset_outcome_fingerprint: null,
    last_snapshot_push_at: null,
    last_snapshot_etag: null,
    last_error: null,
  };
}

async function readSyncState(store) {
  const existing = await store.readState(S3_SYNC_STATE_NAME, null).catch(() => null);
  if (!existing || typeof existing !== "object" || Array.isArray(existing)) {
    return defaultSyncState();
  }
  return { ...defaultSyncState(), ...existing, schema_version: S3_SYNC_STATE_SCHEMA_VERSION };
}

async function writeSyncState(store, state, nowIso) {
  if (store.readOnly) return;
  await store.writeState(S3_SYNC_STATE_NAME, {
    ...defaultSyncState(),
    ...state,
    schema_version: S3_SYNC_STATE_SCHEMA_VERSION,
    updated_at: nowIso,
  });
}

function errorSummary(stage, error, nowIso) {
  return {
    at: nowIso,
    stage,
    code: error?.code ?? error?.name ?? "ERROR",
    status: error?.status ?? null,
    message: error?.message ?? String(error),
  };
}

export function computeConfirmedOutcomeFingerprint(outcomes = []) {
  const latestById = new Map();
  for (const outcome of outcomes) {
    if (!outcome?.record_id) continue;
    const prev = latestById.get(outcome.record_id);
    if (!prev || Number(outcome.revision ?? 0) > Number(prev.revision ?? 0)) {
      latestById.set(outcome.record_id, outcome);
    }
  }
  const confirmed = [...latestById.values()]
    .filter((outcome) => outcome?.data?.status === "confirmed")
    .map((outcome) => ({
      record_id: outcome.record_id,
      revision: outcome.revision,
      data_hash: hashLabel(outcome.data),
    }))
    .sort(
      (left, right) =>
        left.record_id.localeCompare(right.record_id) ||
        left.revision - right.revision,
    );
  return hashLabel(confirmed);
}

function snapshotFilter(relPath, entry) {
  if (isTempFileName(entry.name)) return false;
  const topSegment = relPath.split("/")[0];
  return SNAPSHOT_ROOT_SET.has(topSegment);
}

export async function validateLocalModelBundleBasic(bundleDir) {
  if (!bundleDir || typeof bundleDir !== "string") {
    throw new TypeError("validateLocalModelBundleBasic requires bundleDir");
  }
  const absDir = path.resolve(bundleDir);
  const manifestPath = path.join(absDir, "manifest.json");
  let manifest;
  try {
    manifest = JSON.parse(await fs.readFile(manifestPath, "utf8"));
  } catch (error) {
    throw new Error(`Failed to read model bundle manifest.json: ${error.message}`);
  }
  if (
    !manifest ||
    typeof manifest !== "object" ||
    Array.isArray(manifest) ||
    manifest.schema_version !== MODEL_BUNDLE_SCHEMA_VERSION
  ) {
    throw new Error(
      `Unsupported or invalid model bundle manifest schema_version: ${manifest?.schema_version}`,
    );
  }
  const files = manifest.files;
  if (!files || typeof files !== "object" || Array.isArray(files)) {
    throw new Error("Model bundle manifest is missing files map");
  }
  const requiredFiles = {};
  for (const key of ["model", "evaluation_summary", "calibration_profiles"]) {
    const rawRel = files[key];
    if (typeof rawRel !== "string" || rawRel.trim().length === 0) {
      throw new Error(`Model bundle manifest missing files.${key}`);
    }
    const safeRel = sanitizeArchiveEntryPath(rawRel);
    if (!safeRel) {
      throw new Error(`Model bundle manifest has invalid files.${key}: ${rawRel}`);
    }
    requiredFiles[key] = path.join(absDir, safeRel);
  }

  let model;
  let evaluationSummary;
  let calibrationProfiles;
  try {
    [model, evaluationSummary, calibrationProfiles] = await Promise.all([
      fs.readFile(requiredFiles.model, "utf8").then((t) => JSON.parse(t)),
      fs.readFile(requiredFiles.evaluation_summary, "utf8").then((t) => JSON.parse(t)),
      fs.readFile(requiredFiles.calibration_profiles, "utf8").then((t) => JSON.parse(t)),
    ]);
  } catch (error) {
    throw new Error(`Failed to read model bundle JSON payload: ${error.message}`);
  }

  assertPortableModel(model, { requireConverged: true });

  if (
    manifest.artifact_hash !== model.artifact_hash ||
    manifest.model_version !== model.model_version ||
    manifest.architecture !== model.architecture
  ) {
    throw new Error("Model bundle manifest metadata does not match model.json");
  }
  if (evaluationSummary?.model?.artifact_hash !== model.artifact_hash) {
    throw new Error(
      "Model bundle evaluation-summary.json artifact_hash does not match model.json",
    );
  }
  if (calibrationProfiles?.artifact_hash !== model.artifact_hash) {
    throw new Error(
      "Model bundle calibration-profiles.json artifact_hash does not match model.json",
    );
  }

  return {
    bundleDir: absDir,
    manifest,
    model,
    evaluationSummary,
    calibrationProfiles,
  };
}

export async function pushDatasetToS3(
  store,
  config,
  {
    now = new Date(),
    minimumTrainingDays = undefined,
    client = null,
    clientOptions = {},
  } = {},
) {
  const pushTime = new Date(now);
  if (Number.isNaN(pushTime.getTime())) {
    throw new TypeError("Invalid dataset push timestamp");
  }
  const s3 = client ?? createS3ClientFromConfig(config, clientOptions);
  const keys = s3ObjectKeys(config?.runtime?.s3_sync?.prefix ?? "");
  const workDir = await fs.mkdtemp(path.join(os.tmpdir(), "reset-s3-dataset-push-"));
  try {
    const exported = await exportTrainingBundle(store, config, {
      outputDir: workDir,
      now: pushTime,
      ...(minimumTrainingDays !== undefined ? { minimumTrainingDays } : {}),
    });
    const archive = await packDirectoryToTarGz(workDir, {
      filter: (_rel, entry) => !isTempFileName(entry.name),
    });
    const putResult = await s3.putObject(keys.dataset, archive, {
      contentType: "application/gzip",
      metadata: {
        "schema-version": exported.manifest.schema_version,
        "knowledge-cutoff": exported.manifest.knowledge_cutoff,
      },
    });
    const outcomes = await store.all("reset_outcome");
    const outcomeFingerprint = computeConfirmedOutcomeFingerprint(outcomes);
    return {
      ok: true,
      key: keys.dataset,
      etag: putResult.etag,
      size: putResult.size,
      exported_at: exported.manifest.exported_at,
      knowledge_cutoff: exported.manifest.knowledge_cutoff,
      counts: exported.manifest.counts,
      outcome_fingerprint: outcomeFingerprint,
    };
  } finally {
    await fs.rm(workDir, { recursive: true, force: true });
  }
}

export async function pullDatasetFromS3(
  config,
  {
    outputDir,
    client = null,
    clientOptions = {},
  } = {},
) {
  if (!outputDir || typeof outputDir !== "string") {
    throw new TypeError("pullDatasetFromS3 requires outputDir");
  }
  const s3 = client ?? createS3ClientFromConfig(config, clientOptions);
  const keys = s3ObjectKeys(config?.runtime?.s3_sync?.prefix ?? "");
  const absOutput = path.resolve(outputDir);
  const downloaded = await s3.getObject(keys.dataset);

  const stagingDir = await fs.mkdtemp(path.join(os.tmpdir(), "reset-s3-dataset-pull-"));
  try {
    const extracted = await extractTarGzToDirectory(downloaded.body, stagingDir);
    const manifestPath = path.join(stagingDir, "manifest.json");
    let manifest;
    try {
      manifest = JSON.parse(await fs.readFile(manifestPath, "utf8"));
    } catch (error) {
      throw new Error(
        `Downloaded dataset archive is missing valid manifest.json: ${error.message}`,
      );
    }
    if (manifest?.schema_version !== "training-bundle/1") {
      throw new Error(
        `Downloaded dataset archive has unsupported schema_version: ${manifest?.schema_version}`,
      );
    }
    await fs.mkdir(absOutput, { recursive: true });
    await copyDirectoryContents(stagingDir, absOutput);
    return {
      ok: true,
      key: keys.dataset,
      etag: downloaded.etag,
      size: downloaded.body.length,
      output_dir: absOutput,
      extracted_files: extracted.files,
      manifest: {
        schema_version: manifest.schema_version,
        exported_at: manifest.exported_at ?? null,
        knowledge_cutoff: manifest.knowledge_cutoff ?? null,
        counts: manifest.counts ?? null,
      },
    };
  } finally {
    await fs.rm(stagingDir, { recursive: true, force: true });
  }
}

export async function pushModelBundleToS3(
  config,
  {
    bundleDir,
    client = null,
    clientOptions = {},
  } = {},
) {
  const validated = await validateLocalModelBundleBasic(bundleDir);
  const s3 = client ?? createS3ClientFromConfig(config, clientOptions);
  const keys = s3ObjectKeys(config?.runtime?.s3_sync?.prefix ?? "");
  const archive = await packDirectoryToTarGz(validated.bundleDir, {
    filter: (_rel, entry) => !isTempFileName(entry.name),
  });
  const putResult = await s3.putObject(keys.model, archive, {
    contentType: "application/gzip",
    metadata: {
      "schema-version": validated.manifest.schema_version,
      "model-version": validated.model.model_version,
      "artifact-hash": validated.model.artifact_hash,
      architecture: validated.model.architecture,
    },
  });
  return {
    ok: true,
    key: keys.model,
    etag: putResult.etag,
    size: putResult.size,
    model_version: validated.model.model_version,
    artifact_hash: validated.model.artifact_hash,
    architecture: validated.model.architecture,
    compute_backend: validated.model.compute_backend,
    validation_status: validated.model.validation_status,
  };
}

export async function pullAndPublishModelFromS3(
  store,
  config,
  {
    force = false,
    forceProvisional = false,
    skipLiveGuard = false,
    respectProvisionalSetting = false,
    now = new Date(),
    client = null,
    clientOptions = {},
  } = {},
) {
  const pullTime = new Date(now);
  if (Number.isNaN(pullTime.getTime())) {
    throw new TypeError("Invalid model pull timestamp");
  }
  const s3 = client ?? createS3ClientFromConfig(config, clientOptions);
  const keys = s3ObjectKeys(config?.runtime?.s3_sync?.prefix ?? "");
  const downloaded = await s3.getObject(keys.model);
  const result = await extractAndPublishDownloadedModel(store, config, downloaded, {
    key: keys.model,
    force,
    forceProvisional,
    skipLiveGuard,
    respectProvisionalSetting,
    now: pullTime,
  });
  if (result.published && downloaded.etag && !store.readOnly) {
    const nowIso = pullTime.toISOString();
    const state = await readSyncState(store);
    state.last_model_check_at = nowIso;
    state.last_model_pull_at = nowIso;
    state.last_processed_model_etag = downloaded.etag;
    state.last_model_pull_status = "published";
    state.last_model_pull_reason = result.reason ?? "published";
    state.last_published_model_version = result.model?.model_version ?? null;
    state.last_published_artifact_hash = result.model?.artifact_hash ?? null;
    if (state.last_error?.stage === "model_pull") {
      state.last_error = null;
    }
    await writeSyncState(store, state, nowIso).catch(() => {});
  }
  return result;
}

async function extractAndPublishDownloadedModel(
  store,
  config,
  downloaded,
  {
    key,
    force = false,
    forceProvisional = false,
    skipLiveGuard = false,
    respectProvisionalSetting = false,
    now = new Date(),
  },
) {
  const workDir = await fs.mkdtemp(path.join(os.tmpdir(), "reset-s3-model-pull-"));
  try {
    await extractTarGzToDirectory(downloaded.body, workDir);
    let effectiveConfig = config;
    let effectiveForceProvisional = forceProvisional;
    if (respectProvisionalSetting) {
      const allowProvisional =
        config?.runtime?.s3_sync?.allow_provisional_promotion === true;
      if (allowProvisional) {
        effectiveForceProvisional = true;
      } else {
        effectiveForceProvisional = false;
        effectiveConfig = {
          ...config,
          runtime: {
            ...config.runtime,
            provisional_bootstrap: {
              ...(config.runtime?.provisional_bootstrap ?? {}),
              enabled: false,
            },
          },
        };
      }
    }
    const publishResult = await publishModelBundle(store, effectiveConfig, {
      bundleDir: workDir,
      force,
      forceProvisional: effectiveForceProvisional,
      skipLiveGuard,
      now,
    });
    return {
      key,
      etag: downloaded.etag,
      size: downloaded.body.length,
      ...publishResult,
    };
  } finally {
    await fs.rm(workDir, { recursive: true, force: true });
  }
}

export async function backupSnapshotToS3(
  dataDir,
  config,
  {
    now = new Date(),
    client = null,
    clientOptions = {},
  } = {},
) {
  const backupTime = new Date(now);
  if (Number.isNaN(backupTime.getTime())) {
    throw new TypeError("Invalid backup timestamp");
  }
  const absDataDir = path.resolve(dataDir);
  const s3 = client ?? createS3ClientFromConfig(config, clientOptions);
  const keys = s3ObjectKeys(config?.runtime?.s3_sync?.prefix ?? "");
  const archive = await packDirectoryToTarGz(absDataDir, {
    filter: snapshotFilter,
  });
  const putResult = await s3.putObject(keys.snapshot, archive, {
    contentType: "application/gzip",
    metadata: {
      "backed-up-at": backupTime.toISOString(),
    },
  });
  return {
    ok: true,
    key: keys.snapshot,
    etag: putResult.etag,
    size: putResult.size,
    data_dir: absDataDir,
    backed_up_at: backupTime.toISOString(),
  };
}

async function copyDirectoryContents(srcDir, dstDir) {
  const entries = await fs.readdir(srcDir, { withFileTypes: true });
  await fs.mkdir(dstDir, { recursive: true });
  for (const entry of entries) {
    const srcPath = path.join(srcDir, entry.name);
    const dstPath = path.join(dstDir, entry.name);
    if (entry.isDirectory()) {
      await copyDirectoryContents(srcPath, dstPath);
    } else if (entry.isFile()) {
      const stats = await fs.stat(srcPath);
      await fs.copyFile(srcPath, dstPath);
      await fs.chmod(dstPath, (stats.mode & 0o666) | 0o600).catch(() => {});
    }
  }
}

async function createSameFsStagingDir(absTarget) {
  const parentDir = path.dirname(absTarget);
  try {
    await fs.mkdir(parentDir, { recursive: true });
    const dir = await fs.mkdtemp(path.join(parentDir, ".s3-restore-staging-"));
    return { stagingDir: dir, insideTarget: false };
  } catch (error) {
    if (!["EACCES", "EROFS", "EPERM"].includes(error.code)) {
      throw error;
    }
    await fs.mkdir(absTarget, { recursive: true });
    const dir = await fs.mkdtemp(path.join(absTarget, ".s3-restore-staging-"));
    return { stagingDir: dir, insideTarget: true };
  }
}

async function moveStagedIntoTarget({
  stagingDir,
  insideTarget,
  absTarget,
  targetExisted,
  targetWasEmpty,
}) {
  if (!targetExisted && !insideTarget) {
    await fs.rename(stagingDir, absTarget);
    return { renamedRoot: true };
  }
  if (targetExisted && targetWasEmpty && !insideTarget) {
    try {
      await fs.rmdir(absTarget);
      await fs.rename(stagingDir, absTarget);
      return { renamedRoot: true };
    } catch {
      // Mountpoint or non-removable empty dir; fall through to entry-level swap.
    }
  }

  await fs.mkdir(absTarget, { recursive: true });
  const rollbackDir = await fs.mkdtemp(
    path.join(insideTarget ? absTarget : path.dirname(absTarget), ".s3-restore-rollback-"),
  );
  const stagingBase = path.basename(stagingDir);
  const rollbackBase = path.basename(rollbackDir);
  const movedExisting = [];
  const movedStaged = [];
  try {
    const existingEntries = await fs.readdir(absTarget);
    for (const name of existingEntries) {
      if (name === stagingBase || name === rollbackBase) continue;
      await fs.rename(path.join(absTarget, name), path.join(rollbackDir, name));
      movedExisting.push(name);
    }
    const stagedEntries = await fs.readdir(stagingDir);
    for (const name of stagedEntries) {
      await fs.rename(path.join(stagingDir, name), path.join(absTarget, name));
      movedStaged.push(name);
    }
    await fs.rm(rollbackDir, { recursive: true, force: true });
    return { renamedRoot: false };
  } catch (error) {
    // Roll back partially moved files so the target directory is never left half-written.
    for (const name of movedStaged) {
      await fs.rm(path.join(absTarget, name), { recursive: true, force: true }).catch(() => {});
    }
    for (const name of movedExisting) {
      await fs.rename(path.join(rollbackDir, name), path.join(absTarget, name)).catch(() => {});
    }
    await fs.rm(rollbackDir, { recursive: true, force: true }).catch(() => {});
    throw error;
  }
}

async function readJsonSafe(filePath, fallback = null) {
  try {
    return JSON.parse(await fs.readFile(filePath, "utf8"));
  } catch {
    return fallback;
  }
}

export async function restoreSnapshotFromS3(
  config,
  {
    targetDir = null,
    force = false,
    now = new Date(),
    client = null,
    clientOptions = {},
    logger = console,
  } = {},
) {
  const restoreTime = new Date(now);
  if (Number.isNaN(restoreTime.getTime())) {
    throw new TypeError("Invalid restore timestamp");
  }
  const absTarget = path.resolve(targetDir ?? config.runtime.data_dir);

  let targetExisted = false;
  let targetWasEmpty = true;
  try {
    const stats = await fs.stat(absTarget);
    if (!stats.isDirectory()) {
      throw new Error(`Restore target exists and is not a directory: ${absTarget}`);
    }
    targetExisted = true;
    const entries = await fs.readdir(absTarget);
    targetWasEmpty = entries.length === 0;
    if (!targetWasEmpty && !force) {
      throw new Error(
        `Restore target directory is not empty: ${absTarget}. Pass --force to overwrite.`,
      );
    }
  } catch (error) {
    if (error.code !== "ENOENT") throw error;
  }

  const s3 = client ?? createS3ClientFromConfig(config, clientOptions);
  const keys = s3ObjectKeys(config?.runtime?.s3_sync?.prefix ?? "");
  const downloaded = await s3.getObject(keys.snapshot);

  const { stagingDir: createdStaging, insideTarget } =
    await createSameFsStagingDir(absTarget);
  let stagingDir = createdStaging;
  try {
    const extracted = await extractTarGzToDirectory(downloaded.body, stagingDir);
    const topEntries = await fs.readdir(stagingDir, { withFileTypes: true });
    const presentDirs = new Set(
      topEntries.filter((entry) => entry.isDirectory()).map((entry) => entry.name),
    );
    const hasCoreDir = SNAPSHOT_REQUIRED_ANY_DIRS.some((dir) => presentDirs.has(dir));
    if (!hasCoreDir) {
      throw new Error(
        `Snapshot archive does not contain required runtime directories (expected at least one of: ${SNAPSHOT_REQUIRED_ANY_DIRS.join(", ")})`,
      );
    }

    const { renamedRoot } = await moveStagedIntoTarget({
      stagingDir,
      insideTarget,
      absTarget,
      targetExisted,
      targetWasEmpty,
    });
    if (renamedRoot) {
      stagingDir = null;
    }

    const restoredStore = await new JsonlStore(absTarget, { logger }).init();
    const existingSnapshot = await restoredStore
      .readPublishedJson("serving-snapshot", null)
      .catch(() => null);
    let offlineProjected = false;
    if (!isServingSnapshotUsable(existingSnapshot, { config })) {
      const { collectAndProject } = await import("../pipeline/collect-and-project.mjs");
      await collectAndProject(restoredStore, config, {
        now: restoreTime,
        collect: false,
        process: false,
        projectNotifications: false,
        s3Sync: false,
      });
      offlineProjected = true;
    }

    const [pubMeta, inputMeta, finalSnapshot] = await Promise.all([
      readJsonSafe(path.join(absTarget, "published", "publication-events-meta.json"), null),
      readJsonSafe(path.join(absTarget, "published", "forecast-inputs-meta.json"), null),
      readJsonSafe(path.join(absTarget, "published", "serving-snapshot.json"), null),
    ]);

    return {
      ok: true,
      key: keys.snapshot,
      etag: downloaded.etag,
      size: downloaded.body.length,
      target_dir: absTarget,
      extracted_files: extracted.files,
      restored_directories: [...presentDirs].sort(),
      offline_projected: offlineProjected,
      serving_snapshot_present: Boolean(finalSnapshot),
      serving_ready: finalSnapshot?.readiness?.serving_ready ?? false,
      publication_cursor: pubMeta?.cursor ?? 0,
      forecast_input_next_sequence: inputMeta?.next_sequence ?? 1,
      forecast_input_tail_sequence: inputMeta?.tail_sequence ?? 0,
    };
  } finally {
    if (stagingDir) {
      await fs.rm(stagingDir, { recursive: true, force: true }).catch(() => {});
    }
  }
}

/**
 * Collector pre-inference hook: checks HEAD <prefix>models/latest.tar.gz.
 * Never throws; transient errors leave ETag unprocessed for next retry, while
 * non-transient bad bundles or gate rejections record the ETag to prevent
 * re-download loops every 10 minutes.
 */
export async function syncS3ModelBeforeInference(
  store,
  config,
  {
    now = new Date(),
    client = null,
    clientOptions = {},
    logger = console,
  } = {},
) {
  const s3Config = config?.runtime?.s3_sync;
  if (s3Config?.enabled !== true || s3Config.model_pull_enabled !== true) {
    return { enabled: false, skipped: true };
  }
  const at = new Date(now);
  const nowIso = at.toISOString();
  const state = await readSyncState(store);
  const keys = s3ObjectKeys(s3Config.prefix ?? "");

  let s3;
  try {
    s3 = client ?? createS3ClientFromConfig(config, clientOptions);
  } catch (error) {
    logger?.warn?.(`[s3-sync] model pull skipped: ${error.message}`);
    state.last_model_check_at = nowIso;
    state.last_error = errorSummary("model_pull", error, nowIso);
    await writeSyncState(store, state, nowIso).catch(() => {});
    return { enabled: true, status: "error", error: error.message };
  }

  let head;
  try {
    head = await s3.headObject(keys.model);
  } catch (error) {
    logger?.warn?.(`[s3-sync] HEAD ${keys.model} failed: ${error.message}`);
    state.last_model_check_at = nowIso;
    state.last_error = errorSummary("model_pull", error, nowIso);
    await writeSyncState(store, state, nowIso).catch(() => {});
    return { enabled: true, status: "transient_error", error: error.message };
  }

  state.last_model_check_at = nowIso;
  if (!head.exists) {
    if (state.last_error?.stage === "model_pull") state.last_error = null;
    await writeSyncState(store, state, nowIso).catch(() => {});
    return { enabled: true, status: "not_found", key: keys.model };
  }

  if (head.etag && head.etag === state.last_processed_model_etag) {
    if (state.last_error?.stage === "model_pull" && state.last_model_pull_status === "published") {
      state.last_error = null;
    }
    await writeSyncState(store, state, nowIso).catch(() => {});
    return {
      enabled: true,
      status: "unchanged",
      key: keys.model,
      etag: head.etag,
    };
  }

  // Step 2: Download full object body. Transient network / HTTP / truncation
  // failures MUST NOT mark last_processed_model_etag so the next round retries.
  let downloaded;
  try {
    downloaded = await s3.getObject(keys.model);
  } catch (error) {
    logger?.warn?.(`[s3-sync] GET ${keys.model} failed (will retry): ${error.message}`);
    state.last_error = errorSummary("model_pull", error, nowIso);
    await writeSyncState(store, state, nowIso).catch(() => {});
    return {
      enabled: true,
      status: "download_error",
      key: keys.model,
      etag: head.etag,
      error: error.message,
    };
  }

  const effectiveEtag = downloaded.etag ?? head.etag ?? null;
  state.last_model_pull_at = nowIso;

  // Step 3: Complete object received. Extract, validate, and publish.
  // Any corrupt archive, schema violation, or gate rejection marks the ETag
  // processed so we never re-download the same rejected artifact in a loop.
  try {
    const result = await extractAndPublishDownloadedModel(store, config, downloaded, {
      key: keys.model,
      force: false,
      forceProvisional: false,
      skipLiveGuard: false,
      respectProvisionalSetting: true,
      now: at,
    });
    if (effectiveEtag) {
      state.last_processed_model_etag = effectiveEtag;
    }
    if (result.published) {
      state.last_model_pull_status = "published";
      state.last_model_pull_reason = result.reason ?? "published";
      state.last_published_model_version = result.model?.model_version ?? null;
      state.last_published_artifact_hash = result.model?.artifact_hash ?? null;
      if (state.last_error?.stage === "model_pull") {
        state.last_error = null;
      }
      logger?.info?.(
        `[s3-sync] Activated new model from ${keys.model} (etag=${effectiveEtag}, ` +
        `version=${state.last_published_model_version}, arch=${result.model?.architecture})`,
      );
      await writeSyncState(store, state, nowIso).catch(() => {});
      return {
        enabled: true,
        status: "published",
        key: keys.model,
        etag: effectiveEtag,
        model_version: result.model?.model_version ?? null,
        artifact_hash: result.model?.artifact_hash ?? null,
        architecture: result.model?.architecture ?? null,
      };
    }

    state.last_model_pull_status = "rejected";
    state.last_model_pull_reason = result.reason ?? "promotion_gate_rejected";
    state.last_error = {
      at: nowIso,
      stage: "model_pull",
      code: "MODEL_REJECTED",
      status: null,
      message: `Model bundle rejected by publishModelBundle: ${state.last_model_pull_reason}`,
    };
    logger?.warn?.(
      `[s3-sync] Rejected model from ${keys.model} (etag=${effectiveEtag}): ${state.last_model_pull_reason}`,
    );
    await writeSyncState(store, state, nowIso).catch(() => {});
    return {
      enabled: true,
      status: "rejected",
      key: keys.model,
      etag: effectiveEtag,
      reason: state.last_model_pull_reason,
    };
  } catch (error) {
    if (effectiveEtag) {
      state.last_processed_model_etag = effectiveEtag;
    }
    state.last_model_pull_status = "invalid_bundle";
    state.last_model_pull_reason = error.message;
    state.last_error = errorSummary("model_pull", error, nowIso);
    logger?.warn?.(
      `[s3-sync] Invalid model archive at ${keys.model} (etag=${effectiveEtag}): ${error.message}`,
    );
    await writeSyncState(store, state, nowIso).catch(() => {});
    return {
      enabled: true,
      status: "invalid_bundle",
      key: keys.model,
      etag: effectiveEtag,
      error: error.message,
    };
  }
}

function intervalElapsed(lastIso, intervalMinutes, nowMs) {
  if (!Number.isFinite(intervalMinutes) || intervalMinutes <= 0) return false;
  if (!lastIso) return true;
  const lastMs = Date.parse(lastIso);
  if (!Number.isFinite(lastMs)) return true;
  return nowMs - lastMs >= intervalMinutes * 60_000;
}

/**
 * Collector post-projection hook:
 * 1. Pushes <prefix>datasets/latest.tar.gz if interval elapsed OR confirmed reset_outcome
 *    revision set changed (when dataset_push_interval_minutes > 0).
 * 2. Pushes <prefix>snapshots/state-latest.tar.gz if interval elapsed
 *    (when snapshot_push_interval_minutes > 0).
 * Never throws; errors are captured into state/s3-sync.json and logged.
 */
export async function syncS3AfterCollectorRound(
  store,
  config,
  {
    now = new Date(),
    outcomes = null,
    client = null,
    clientOptions = {},
    logger = console,
  } = {},
) {
  const s3Config = config?.runtime?.s3_sync;
  if (s3Config?.enabled !== true) {
    return { enabled: false, skipped: true };
  }

  const at = new Date(now);
  const nowMs = at.getTime();
  const nowIso = at.toISOString();
  const state = await readSyncState(store);
  const datasetInterval = Number(s3Config.dataset_push_interval_minutes ?? 0);
  const snapshotInterval = Number(s3Config.snapshot_push_interval_minutes ?? 0);

  const summary = {
    enabled: true,
    dataset: { status: "skipped" },
    snapshot: { status: "skipped" },
  };

  let s3 = null;
  function getClient() {
    if (!s3) {
      s3 = client ?? createS3ClientFromConfig(config, clientOptions);
    }
    return s3;
  }

  // 1. Dataset push check
  if (datasetInterval > 0) {
    try {
      const currentOutcomes = outcomes ?? (await store.all("reset_outcome"));
      const currentFingerprint = computeConfirmedOutcomeFingerprint(currentOutcomes);
      const dueByInterval = intervalElapsed(
        state.last_dataset_push_at,
        datasetInterval,
        nowMs,
      );
      const dueByOutcomes =
        state.last_dataset_outcome_fingerprint !== null &&
        currentFingerprint !== state.last_dataset_outcome_fingerprint;

      if (dueByInterval || dueByOutcomes) {
        const pushed = await pushDatasetToS3(store, config, {
          now: at,
          client: getClient(),
        });
        state.last_dataset_push_at = nowIso;
        state.last_dataset_etag = pushed.etag;
        state.last_dataset_outcome_fingerprint = pushed.outcome_fingerprint;
        if (state.last_error?.stage === "dataset_push") {
          state.last_error = null;
        }
        await writeSyncState(store, state, nowIso).catch(() => {});
        summary.dataset = {
          status: "pushed",
          reason: dueByOutcomes ? "outcomes_changed" : "interval_due",
          key: pushed.key,
          etag: pushed.etag,
          size: pushed.size,
        };
      }
    } catch (error) {
      logger?.warn?.(`[s3-sync] dataset push failed: ${error.message}`);
      state.last_error = errorSummary("dataset_push", error, nowIso);
      await writeSyncState(store, state, nowIso).catch(() => {});
      summary.dataset = { status: "error", error: error.message };
    }
  }

  // 2. Full runtime state snapshot backup check
  if (snapshotInterval > 0) {
    try {
      if (intervalElapsed(state.last_snapshot_push_at, snapshotInterval, nowMs)) {
        // Pack before writing updated state to avoid any file mutation during tar read.
        const pushed = await backupSnapshotToS3(store.root, config, {
          now: at,
          client: getClient(),
        });
        state.last_snapshot_push_at = nowIso;
        state.last_snapshot_etag = pushed.etag;
        if (state.last_error?.stage === "snapshot_push") {
          state.last_error = null;
        }
        await writeSyncState(store, state, nowIso).catch(() => {});
        summary.snapshot = {
          status: "pushed",
          key: pushed.key,
          etag: pushed.etag,
          size: pushed.size,
        };
      }
    } catch (error) {
      logger?.warn?.(`[s3-sync] snapshot push failed: ${error.message}`);
      state.last_error = errorSummary("snapshot_push", error, nowIso);
      await writeSyncState(store, state, nowIso).catch(() => {});
      summary.snapshot = { status: "error", error: error.message };
    }
  }

  return summary;
}
