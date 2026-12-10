import fs from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { hashLabel } from "../core/hash.mjs";
import { isServingSnapshotUsable } from "../core/serving-snapshot-contract.mjs";
import { exportTrainingBundle } from "../model/dataset-export.mjs";
import { trainModelBundleFromDataset } from "../model/batch-train.mjs";
import { publishModelBundle } from "../model/batch-publish.mjs";
import {
  assertPortableModel,
  MODEL_BUNDLE_SCHEMA_VERSION,
} from "../model/portable-model.mjs";
import {
  backupSqliteFile,
  SqliteStore,
} from "../store/sqlite-store.mjs";
import {
  createS3Client,
  normalizeAndValidateS3Prefix,
  S3Error,
} from "./s3-client.mjs";
import {
  createTarGzPacker,
  DEFAULT_MAX_FILES,
  DEFAULT_MAX_TOTAL_BYTES,
  extractTarGzToDirectory,
  packDirectoryToTarGzFile,
  sanitizeArchiveEntryPath,
} from "./tar-archive.mjs";
import { cleanupStaleTempEntries } from "./temp-cleanup.mjs";

export const S3_SYNC_STATE_NAME = "s3-sync";
export const S3_SYNC_STATE_SCHEMA_VERSION = "s3-sync-state/1";

/**
 * Fixed top-level read order during hot backups:
 * 1. state/, delivery/, models/
 * 2. atomic SQLite online snapshot -> canonical/canonical.sqlite (via node:sqlite backup())
 * 3. canonical/blobs/ (append-only blobs scanned AFTER freezing SQLite so blobs >= DB refs)
 * 4. optional bots/zh-CN/, bots/en/ (before published/ so published logs >= bot cursors)
 * 5. published/ (append-only publication-events.jsonl & forecast-inputs.jsonl) LAST
 *
 * This guarantees archived blobs are a superset of all references in the frozen
 * SQLite DB and archived log sequences are always >= archived cursor metadata
 * even if the collector writes concurrently mid-backup.
 */
export const SNAPSHOT_ROOT_DIRS = Object.freeze([
  "state",
  "delivery",
  "models",
  "canonical",
  "blobs",
  "published",
]);

const PRE_CANONICAL_SNAPSHOT_DIRS = new Set(["state", "delivery", "models"]);

const SNAPSHOT_ROOT_SET = new Set(SNAPSHOT_ROOT_DIRS);
const SNAPSHOT_REQUIRED_ANY_DIRS = ["canonical", "published", "state"];
const BOT_ARCHIVE_ROOT = "bots";

const TRANSIENT_MODEL_REJECTION_REASONS = new Set([
  "live_forecast_promotion_guard_blocked",
]);

const LOCAL_TRANSIENT_FS_ERROR_CODES = new Set([
  "ENOSPC",
  "EDQUOT",
  "EACCES",
  "EPERM",
  "EROFS",
  "EMFILE",
  "ENFILE",
  "EBUSY",
  "EAGAIN",
  "EIO",
  "ENOMEM",
]);

export function normalizeS3Prefix(prefix) {
  return normalizeAndValidateS3Prefix(prefix);
}

export function s3ObjectKeys(prefix = "") {
  const normalized = normalizeS3Prefix(prefix);
  return {
    dataset: `${normalized}datasets/latest.tar.gz`,
    model: `${normalized}models/latest.tar.gz`,
    snapshot: `${normalized}snapshots/state-latest.tar.gz`,
  };
}

function isSqliteSidecarFileName(name) {
  return /\.sqlite-(?:wal|shm|journal)$/i.test(name);
}

export function isTempFileName(name) {
  return (
    name.startsWith(".tmp") ||
    name.includes(".tmp.") ||
    name.endsWith(".tmp") ||
    name.startsWith(".s3-restore-") ||
    isSqliteSidecarFileName(name)
  );
}

function isLocalTransientFsError(error) {
  return Boolean(
    error &&
    typeof error.code === "string" &&
    LOCAL_TRANSIENT_FS_ERROR_CODES.has(error.code),
  );
}

async function uploadArchiveFile(s3, key, archivePath, options) {
  if (typeof s3.putObjectFromFile === "function") {
    return s3.putObjectFromFile(key, archivePath, options);
  }
  const buffer = await fs.readFile(archivePath);
  return s3.putObject(key, buffer, options);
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

function snapshotPreCanonicalFilter(relPath, entry) {
  if (!snapshotFilter(relPath, entry)) return false;
  const topSegment = relPath.split("/")[0];
  return PRE_CANONICAL_SNAPSHOT_DIRS.has(topSegment);
}

function snapshotCanonicalBlobsFilter(relPath, entry) {
  if (!snapshotFilter(relPath, entry)) return false;
  if (relPath === "canonical/canonical.sqlite" || isSqliteSidecarFileName(entry.name)) {
    return false;
  }
  const topSegment = relPath.split("/")[0];
  return topSegment === "canonical" || topSegment === "blobs";
}

function snapshotPublishedOnlyFilter(relPath, entry) {
  if (!snapshotFilter(relPath, entry)) return false;
  const topSegment = relPath.split("/")[0];
  return topSegment === "published";
}

function nonTempFilter(_relPath, entry) {
  return !isTempFileName(entry.name);
}

async function directoryHasRegularFiles(dirPath) {
  let entries;
  try {
    entries = await fs.readdir(dirPath, { withFileTypes: true });
  } catch (error) {
    if (error.code === "ENOENT" || error.code === "ENOTDIR") return false;
    throw error;
  }
  for (const entry of entries) {
    if (isTempFileName(entry.name)) continue;
    if (entry.isFile()) return true;
    if (entry.isDirectory()) {
      if (await directoryHasRegularFiles(path.join(dirPath, entry.name))) {
        return true;
      }
    }
  }
  return false;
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
  let packed = null;
  try {
    const exported = await exportTrainingBundle(store, config, {
      outputDir: workDir,
      now: pushTime,
      ...(minimumTrainingDays !== undefined ? { minimumTrainingDays } : {}),
    });
    const outcomes = await store.all("reset_outcome");
    const outcomeFingerprint = computeConfirmedOutcomeFingerprint(outcomes);
    store.clearRecordCaches?.();
    packed = await packDirectoryToTarGzFile(workDir, {
      filter: nonTempFilter,
      tempParentDir: store?.root ? path.resolve(store.root) : null,
    });
    const putResult = await uploadArchiveFile(s3, keys.dataset, packed.archivePath, {
      contentType: "application/gzip",
      metadata: {
        "schema-version": exported.manifest.schema_version,
        "knowledge-cutoff": exported.manifest.knowledge_cutoff,
      },
    });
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
    if (packed) {
      await packed.cleanup();
    }
    await fs.rm(workDir, { recursive: true, force: true }).catch(() => {});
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
    const extracted = await extractTarGzToDirectory(downloaded.body, stagingDir, {
      tempParentDir: path.dirname(absOutput),
    });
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
  const packed = await packDirectoryToTarGzFile(validated.bundleDir, {
    filter: nonTempFilter,
  });
  try {
    const putResult = await uploadArchiveFile(s3, keys.model, packed.archivePath, {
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
  } finally {
    await packed.cleanup();
  }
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
    extractFn = extractTarGzToDirectory,
    publishFn = publishModelBundle,
    assessPromotionGuard = undefined,
    mkdtempFn = fs.mkdtemp,
  },
) {
  const tempParentDir = store?.root ? path.resolve(store.root) : null;
  let workDir;
  try {
    if (tempParentDir) {
      try {
        workDir = await mkdtempFn(path.join(tempParentDir, ".tmp-s3-model-pull-"));
      } catch (error) {
        if (!["EROFS", "EACCES", "EPERM", "ENOENT", "ENOTDIR"].includes(error.code)) {
          throw error;
        }
      }
    }
    if (!workDir) {
      workDir = await mkdtempFn(path.join(os.tmpdir(), "reset-s3-model-pull-"));
    }
  } catch (error) {
    const wrapped = new Error(`Failed to create temp dir for model pull: ${error.message}`, {
      cause: error,
    });
    wrapped.code = error.code ?? "LOCAL_TMP_ERROR";
    wrapped.localTransient = true;
    throw wrapped;
  }

  try {
    try {
      await extractFn(downloaded.body, workDir, { tempParentDir });
    } catch (error) {
      if (isLocalTransientFsError(error)) {
        error.localTransient = true;
      }
      throw error;
    }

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

    let publishResult;
    try {
      publishResult = await publishFn(store, effectiveConfig, {
        bundleDir: workDir,
        force,
        forceProvisional: effectiveForceProvisional,
        skipLiveGuard,
        now,
        ...(assessPromotionGuard ? { assessPromotionGuard } : {}),
      });
    } catch (error) {
      if (isLocalTransientFsError(error)) {
        error.localTransient = true;
      }
      throw error;
    }

    return {
      key,
      etag: downloaded.etag,
      size: downloaded.body.length,
      ...publishResult,
    };
  } finally {
    await fs.rm(workDir, { recursive: true, force: true }).catch(() => {});
  }
}

export async function backupSnapshotToS3(
  dataDir,
  config,
  {
    now = new Date(),
    botZhDir = config?.runtime?.s3_sync?.bot_zh_data_dir ?? null,
    botEnDir = config?.runtime?.s3_sync?.bot_en_data_dir ?? null,
    maxFiles = DEFAULT_MAX_FILES,
    maxTotalBytes = DEFAULT_MAX_TOTAL_BYTES,
    client = null,
    clientOptions = {},
    logger = console,
    beforeSqliteBackup = null,
    tempDir = null,
  } = {},
) {
  const backupTime = new Date(now);
  if (Number.isNaN(backupTime.getTime())) {
    throw new TypeError("Invalid backup timestamp");
  }
  const absDataDir = path.resolve(dataDir);

  // Pre-backup recoverability check: source must exist and contain at least one
  // required core runtime directory so an empty/wrong path can never overwrite
  // the last good snapshot in S3.
  let topEntries;
  try {
    const stats = await fs.stat(absDataDir);
    if (!stats.isDirectory()) {
      throw new Error(`Backup source is not a directory: ${absDataDir}`);
    }
    topEntries = await fs.readdir(absDataDir, { withFileTypes: true });
  } catch (error) {
    throw new Error(
      `Refusing to back up unreadable or missing data directory (${absDataDir}): ${error.message}`,
      { cause: error },
    );
  }
  const presentCoreDirs = new Set(
    topEntries
      .filter((entry) => entry.isDirectory() && SNAPSHOT_ROOT_SET.has(entry.name))
      .map((entry) => entry.name),
  );
  if (!SNAPSHOT_REQUIRED_ANY_DIRS.some((dir) => presentCoreDirs.has(dir))) {
    throw new Error(
      `Refusing to upload unrecoverable snapshot from ${absDataDir}: ` +
      `missing required core directories (expected at least one of ${SNAPSHOT_REQUIRED_ANY_DIRS.join(", ")})`,
    );
  }

  const s3 = client ?? createS3ClientFromConfig(config, clientOptions);
  const keys = s3ObjectKeys(config?.runtime?.s3_sync?.prefix ?? "");

  await cleanupStaleTempEntries(
    typeof tempDir === "string" && tempDir.trim().length > 0
      ? path.resolve(tempDir.trim())
      : absDataDir,
    { logger },
  );

  // Stream into gzip in fixed hot-backup order:
  //   1. state/, delivery/, models/
  //   2. atomic SQLite online snapshot -> canonical/canonical.sqlite (consistent, zero -wal/-shm;
  //      staged on the data volume itself rather than 64 MiB /tmp tmpfs)
  //   3. append-only canonical/blobs/ AFTER SQLite freeze (guarantees blobs >= DB refs)
  //   4. optional bots/zh-CN/ and bots/en/ (before published/ so published logs >= bot cursors)
  //   5. published/ LAST (append-only logs >= state/, canonical/, & bots/ cursors)
  const packer = createTarGzPacker({
    maxFiles,
    maxTotalBytes,
    tempParentDir: tempDir ?? absDataDir,
  });
  const botsBackedUp = [];
  let coreFiles = 0;
  let botFiles = 0;
  let packed;
  let sqliteSnapshotDir = null;
  try {
    const preCanonical = await packer.addDirectory(absDataDir, {
      filter: snapshotPreCanonicalFilter,
      topLevelOrder: SNAPSHOT_ROOT_DIRS,
    });
    coreFiles += preCanonical.files;

    const sourceSqlitePath = path.join(absDataDir, "canonical", "canonical.sqlite");
    const hasSqliteDb = await fs.stat(sourceSqlitePath).then(
      (stats) => stats.isFile(),
      (error) => {
        if (error.code === "ENOENT") return false;
        throw error;
      },
    );
    if (hasSqliteDb) {
      if (typeof beforeSqliteBackup === "function") {
        await beforeSqliteBackup();
      }
      if (typeof tempDir === "string" && tempDir.trim().length > 0) {
        const absTempDir = path.resolve(tempDir.trim());
        await fs.mkdir(absTempDir, { recursive: true });
        sqliteSnapshotDir = await fs.mkdtemp(
          path.join(absTempDir, ".tmp-s3-sqlite-backup-"),
        );
      } else {
        try {
          sqliteSnapshotDir = await fs.mkdtemp(
            path.join(absDataDir, ".tmp-s3-sqlite-backup-"),
          );
        } catch (error) {
          if (
            error.code === "EROFS" ||
            error.code === "EACCES" ||
            error.code === "EPERM"
          ) {
            sqliteSnapshotDir = await fs.mkdtemp(
              path.join(os.tmpdir(), "reset-s3-sqlite-backup-"),
            );
          } else {
            throw error;
          }
        }
      }
      const snapshotDbPath = path.join(sqliteSnapshotDir, "canonical.sqlite");
      await backupSqliteFile(sourceSqlitePath, snapshotDbPath);
      const sqliteAdded = await packer.addFile(
        snapshotDbPath,
        "canonical/canonical.sqlite",
      );
      coreFiles += sqliteAdded.files;
      await fs.rm(sqliteSnapshotDir, { recursive: true, force: true }).catch(() => {});
      sqliteSnapshotDir = null;
    }

    const canonicalBlobs = await packer.addDirectory(absDataDir, {
      filter: snapshotCanonicalBlobsFilter,
      topLevelOrder: SNAPSHOT_ROOT_DIRS,
    });
    coreFiles += canonicalBlobs.files;

    for (const [localeKey, rawBotDir] of [
      ["zh-CN", botZhDir],
      ["en", botEnDir],
    ]) {
      if (typeof rawBotDir !== "string" || rawBotDir.trim().length === 0) continue;
      const absBotDir = path.resolve(rawBotDir.trim());
      if (!(await directoryHasRegularFiles(absBotDir))) continue;
      const addedBot = await packer.addDirectory(absBotDir, {
        archivePrefix: `${BOT_ARCHIVE_ROOT}/${localeKey}`,
        filter: nonTempFilter,
      });
      botFiles += addedBot.files;
      botsBackedUp.push(localeKey);
    }

    const publishedAdded = await packer.addDirectory(absDataDir, {
      filter: snapshotPublishedOnlyFilter,
      topLevelOrder: SNAPSHOT_ROOT_DIRS,
    });
    coreFiles += publishedAdded.files;

    if (coreFiles === 0) {
      throw new Error(
        `Refusing to upload empty snapshot from ${absDataDir}: zero packable core runtime files found` +
        (botFiles > 0 ? ` (found ${botFiles} bot file(s), which cannot replace core /data state)` : ""),
      );
    }

    packed = await packer.finishToFile();
  } catch (error) {
    await packer.abort();
    throw error;
  } finally {
    if (sqliteSnapshotDir) {
      await fs.rm(sqliteSnapshotDir, { recursive: true, force: true }).catch(() => {});
    }
  }

  try {
    const putResult = await uploadArchiveFile(s3, keys.snapshot, packed.archivePath, {
      contentType: "application/gzip",
      metadata: {
        "backed-up-at": backupTime.toISOString(),
        "file-count": String(packed.files),
        "core-file-count": String(coreFiles),
      },
    });
    return {
      ok: true,
      key: keys.snapshot,
      etag: putResult.etag,
      size: putResult.size,
      files: packed.files,
      core_files: coreFiles,
      bot_files: botFiles,
      uncompressed_bytes: packed.uncompressedBytes,
      bots_backed_up: botsBackedUp,
      data_dir: absDataDir,
      backed_up_at: backupTime.toISOString(),
    };
  } finally {
    await packed.cleanup();
  }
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
      const mode = (stats.mode & 0o666) | 0o600;
      await fs.copyFile(srcPath, dstPath);
      await fs.chmod(dstPath, mode).catch(() => {});
    }
  }
}

async function createSameFsStagingDir(absTarget, targetExisted, { newDirMode = 0o755 } = {}) {
  // When the target directory already exists (e.g. a Docker volume mountpoint
  // like /data or /bot-data-zh), ALWAYS stage inside absTarget so staging and
  // target share st_dev (zero EXDEV) and read-only mounts fail immediately with
  // EROFS/EACCES before any target is mutated.
  if (targetExisted) {
    const dir = await fs.mkdtemp(path.join(absTarget, ".s3-restore-staging-"));
    return { stagingDir: dir, insideTarget: true };
  }
  const parentDir = path.dirname(absTarget);
  await fs.mkdir(parentDir, { recursive: true });
  const dir = await fs.mkdtemp(path.join(parentDir, ".s3-restore-staging-"));
  if (newDirMode !== undefined) {
    await fs.chmod(dir, newDirMode).catch(() => {});
  }
  return { stagingDir: dir, insideTarget: false };
}

/**
 * Atomically swaps one prepared staging directory into its target directory
 * and returns a `{ commit, rollback }` handle so multi-target restores can
 * roll back already-swapped siblings if a later target swap fails.
 */
async function swapStagedTarget(plan) {
  const { absTarget, targetExisted, stagingDir, insideTarget } = plan;

  if (!targetExisted && !insideTarget) {
    await fs.rename(stagingDir, absTarget);
    plan.stagingDir = null;
    return {
      async commit() {},
      async rollback() {
        await fs.rm(absTarget, { recursive: true, force: true });
      },
    };
  }

  await fs.mkdir(absTarget, { recursive: true });
  const rollbackParent = insideTarget ? absTarget : path.dirname(absTarget);
  const rollbackDir = await fs.mkdtemp(
    path.join(rollbackParent, ".s3-restore-rollback-"),
  );
  const stagingBase = path.basename(stagingDir);
  const rollbackBase = path.basename(rollbackDir);
  const movedExisting = [];
  const movedStaged = [];
  let swapFinished = false;

  async function restoreRollback() {
    if (swapFinished) {
      const currentEntries = await fs.readdir(absTarget).catch(() => []);
      for (const name of currentEntries) {
        if (insideTarget && (name === stagingBase || name === rollbackBase)) continue;
        await fs.rm(path.join(absTarget, name), { recursive: true, force: true }).catch(() => {});
      }
    } else {
      for (const name of movedStaged) {
        await fs.rm(path.join(absTarget, name), { recursive: true, force: true }).catch(() => {});
      }
    }
    for (const name of movedExisting) {
      await fs.rename(path.join(rollbackDir, name), path.join(absTarget, name)).catch(() => {});
    }
    await fs.rm(rollbackDir, { recursive: true, force: true }).catch(() => {});
  }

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
    swapFinished = true;
    return {
      async commit() {
        await fs.rm(rollbackDir, { recursive: true, force: true });
        await fs.rm(stagingDir, { recursive: true, force: true });
        plan.stagingDir = null;
      },
      async rollback() {
        await restoreRollback();
      },
    };
  } catch (error) {
    await restoreRollback();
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

async function validatePublishedJsonFiles(publishedDir) {
  let entries;
  try {
    entries = await fs.readdir(publishedDir, { withFileTypes: true });
  } catch (error) {
    if (error.code === "ENOENT") return;
    throw error;
  }
  for (const entry of entries) {
    if (!entry.isFile() || isTempFileName(entry.name) || !entry.name.endsWith(".json")) {
      continue;
    }
    const filePath = path.join(publishedDir, entry.name);
    let parsed;
    try {
      parsed = JSON.parse(await fs.readFile(filePath, "utf8"));
    } catch (error) {
      throw new Error(
        `Corrupt JSON in restored published/${entry.name}: ${error.message}`,
        { cause: error },
      );
    }
    if (!parsed || typeof parsed !== "object" || Array.isArray(parsed)) {
      throw new Error(
        `Invalid JSON object in restored published/${entry.name}`,
      );
    }
  }
}

async function inspectBotTarget(rawBotDir, localeKey, force) {
  if (typeof rawBotDir !== "string" || rawBotDir.trim().length === 0) return null;
  const absBotDir = path.resolve(rawBotDir.trim());
  let existed = false;
  try {
    const stats = await fs.stat(absBotDir);
    if (!stats.isDirectory()) {
      throw new Error(`Bot (${localeKey}) restore target is not a directory: ${absBotDir}`);
    }
    existed = true;
    const entries = (await fs.readdir(absBotDir)).filter((name) => !isTempFileName(name));
    if (entries.length > 0 && !force) {
      throw new Error(
        `Bot (${localeKey}) restore target directory is not empty: ${absBotDir}. Pass --force to overwrite.`,
      );
    }
  } catch (error) {
    if (error.code !== "ENOENT") throw error;
  }
  return { localeKey, absBotDir, existed };
}

export async function restoreSnapshotFromS3(
  config,
  {
    targetDir = null,
    botZhDir = config?.runtime?.s3_sync?.bot_zh_data_dir ?? null,
    botEnDir = config?.runtime?.s3_sync?.bot_en_data_dir ?? null,
    force = false,
    now = new Date(),
    maxFiles = DEFAULT_MAX_FILES,
    maxTotalBytes = DEFAULT_MAX_TOTAL_BYTES,
    client = null,
    clientOptions = {},
    logger = console,
    beforeSwap = null,
    beforeCommit = null,
    projectFn = null,
  } = {},
) {
  const restoreTime = new Date(now);
  if (Number.isNaN(restoreTime.getTime())) {
    throw new TypeError("Invalid restore timestamp");
  }
  const absTarget = path.resolve(targetDir ?? config.runtime.data_dir);

  let targetExisted = false;
  try {
    const stats = await fs.stat(absTarget);
    if (!stats.isDirectory()) {
      throw new Error(`Restore target exists and is not a directory: ${absTarget}`);
    }
    targetExisted = true;
    const entries = (await fs.readdir(absTarget)).filter((name) => !isTempFileName(name));
    if (entries.length > 0 && !force) {
      throw new Error(
        `Restore target directory is not empty: ${absTarget}. Pass --force to overwrite.`,
      );
    }
  } catch (error) {
    if (error.code !== "ENOENT") throw error;
  }

  const resolvedBotTargets = [];
  for (const [localeKey, rawBotDir] of [
    ["zh-CN", botZhDir],
    ["en", botEnDir],
  ]) {
    const inspected = await inspectBotTarget(rawBotDir, localeKey, force);
    if (inspected) resolvedBotTargets.push(inspected);
  }

  const s3 = client ?? createS3ClientFromConfig(config, clientOptions);
  const keys = s3ObjectKeys(config?.runtime?.s3_sync?.prefix ?? "");
  const downloaded = await s3.getObject(keys.snapshot);

  if (targetExisted) {
    await cleanupStaleTempEntries(absTarget, { logger });
  }
  for (const botTarget of resolvedBotTargets) {
    if (botTarget.existed) {
      await cleanupStaleTempEntries(botTarget.absBotDir, { logger });
    }
  }

  const swapPlans = [];
  try {
    // Phase 1: Stage and extract the archive inside /data's own filesystem.
    const coreStage = await createSameFsStagingDir(absTarget, targetExisted);
    const corePlan = {
      label: "data",
      absTarget,
      targetExisted,
      stagingDir: coreStage.stagingDir,
      insideTarget: coreStage.insideTarget,
    };
    swapPlans.push(corePlan);

    const extracted = await extractTarGzToDirectory(downloaded.body, corePlan.stagingDir, {
      maxFiles,
      maxTotalBytes,
      tempParentDir: path.dirname(corePlan.stagingDir),
    });
    const topEntries = await fs.readdir(corePlan.stagingDir, { withFileTypes: true });
    const presentDirs = new Set(
      topEntries
        .filter((entry) => entry.isDirectory() && SNAPSHOT_ROOT_SET.has(entry.name))
        .map((entry) => entry.name),
    );
    const hasCoreDir = SNAPSHOT_REQUIRED_ANY_DIRS.some((dir) => presentDirs.has(dir));
    if (!hasCoreDir) {
      throw new Error(
        `Snapshot archive does not contain required runtime directories (expected at least one of: ${SNAPSHOT_REQUIRED_ANY_DIRS.join(", ")})`,
      );
    }
    let hasCoreFiles = false;
    for (const dirName of presentDirs) {
      if (await directoryHasRegularFiles(path.join(corePlan.stagingDir, dirName))) {
        hasCoreFiles = true;
        break;
      }
    }
    if (!hasCoreFiles) {
      throw new Error(
        "Snapshot archive contains empty core directories with zero runtime files",
      );
    }

    // Pre-swap SQLite integrity verification so a corrupt archive fails before
    // mutating any live target directory.
    const stagedSqlitePath = path.join(
      corePlan.stagingDir,
      "canonical",
      "canonical.sqlite",
    );
    const hasStagedSqlite = await fs.stat(stagedSqlitePath).then(
      (stats) => stats.isFile(),
      (error) => {
        if (error.code === "ENOENT") return false;
        throw error;
      },
    );
    if (hasStagedSqlite) {
      const verifyStore = new SqliteStore(corePlan.stagingDir, {
        readOnly: true,
        logger,
      });
      try {
        await verifyStore.init();
        const check = verifyStore.quickCheck();
        if (!check.ok) {
          throw new Error(
            `Restored SQLite snapshot failed integrity check: ${(check.messages ?? []).join("; ")}`,
          );
        }
        const missingTables = verifyStore.missingRequiredTables();
        if (missingTables.length > 0) {
          throw new Error(
            `Restored SQLite snapshot is missing required schema table(s): ${missingTables.join(", ")}`,
          );
        }
        await verifyStore.all("raw_observation");
      } finally {
        verifyStore.close();
      }
    }

    // Phase 2: Prepare ALL optional Bot targets (verify write permissions +
    // stage extracted bot state inside each bot target's own filesystem) BEFORE
    // swapping any target directory so a read-only mount or error never leaves
    // /data or a sibling bot half-restored.
    const botsRestored = [];
    for (const { localeKey, absBotDir, existed: botExisted } of resolvedBotTargets) {
      const stagedBotSource = path.join(corePlan.stagingDir, BOT_ARCHIVE_ROOT, localeKey);
      if (!(await directoryHasRegularFiles(stagedBotSource))) continue;
      const botStage = await createSameFsStagingDir(absBotDir, botExisted, {
        newDirMode: 0o700,
      });
      const botPlan = {
        label: `bot:${localeKey}`,
        absTarget: absBotDir,
        targetExisted: botExisted,
        stagingDir: botStage.stagingDir,
        insideTarget: botStage.insideTarget,
      };
      swapPlans.push(botPlan);
      await copyDirectoryContents(stagedBotSource, botPlan.stagingDir);
      botsRestored.push(localeKey);
    }

    // Strip bots/ from core staging now that all bot files are staged in their
    // own target volumes, so /data stays clean.
    await fs.rm(path.join(corePlan.stagingDir, BOT_ARCHIVE_ROOT), {
      recursive: true,
      force: true,
    });

    // Phase 3: Swap ALL targets, validate restored SQLite & published/*.json,
    // and run any required offline projection BEFORE committing (deleting
    // rollback directories). Any failure rolls back every swapped target in
    // reverse order before re-throwing.
    const swapped = [];
    let offlineProjected = false;
    try {
      for (const plan of swapPlans) {
        if (typeof beforeSwap === "function") {
          await beforeSwap(plan);
        }
        const handle = await swapStagedTarget(plan);
        swapped.push({ plan, handle });
      }

      await validatePublishedJsonFiles(path.join(absTarget, "published"));

      const restoredStore = await new SqliteStore(absTarget, { logger }).init();
      try {
        const check = restoredStore.quickCheck();
        if (!check.ok) {
          throw new Error(
            `Restored SQLite store failed post-swap integrity check: ${(check.messages ?? []).join("; ")}`,
          );
        }
        const missingTables = restoredStore.missingRequiredTables();
        if (missingTables.length > 0) {
          throw new Error(
            `Restored SQLite store is missing required schema table(s): ${missingTables.join(", ")}`,
          );
        }
        const existingSnapshot = await restoredStore.readPublishedJson(
          "serving-snapshot",
          null,
        );
        if (!isServingSnapshotUsable(existingSnapshot, { config })) {
          const runProjection =
            typeof projectFn === "function"
              ? projectFn
              : (await import("../pipeline/collect-and-project.mjs")).collectAndProject;
          await runProjection(restoredStore, config, {
            now: restoreTime,
            collect: false,
            process: false,
            projectNotifications: false,
            s3Sync: false,
          });
          offlineProjected = true;
        }
      } finally {
        restoredStore.close();
      }

      await validatePublishedJsonFiles(path.join(absTarget, "published"));
    } catch (error) {
      for (const { handle } of [...swapped].reverse()) {
        await handle.rollback().catch(() => {});
      }
      throw error;
    }

    // All swaps, validations, and optional offline projections have succeeded.
    // Clean up temporary rollback/staging dirs OUTSIDE the rollback try/catch
    // so a cleanup error on one target can never roll back already-committed
    // live targets.
    const cleanupWarnings = [];
    for (const { plan, handle } of swapped) {
      try {
        if (typeof beforeCommit === "function") {
          await beforeCommit(plan);
        }
        await handle.commit();
      } catch (commitError) {
        const warning = `Failed to clean up restore rollback/staging directory for ${plan.label}: ${commitError.message}`;
        cleanupWarnings.push(warning);
        logger?.warn?.(`[s3-restore] ${warning}`);
      }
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
      bots_restored: botsRestored,
      offline_projected: offlineProjected,
      ...(cleanupWarnings.length > 0 ? { cleanup_warnings: cleanupWarnings } : {}),
      serving_snapshot_present: Boolean(finalSnapshot),
      serving_ready: finalSnapshot?.readiness?.serving_ready ?? false,
      publication_cursor: pubMeta?.cursor ?? 0,
      forecast_input_next_sequence: inputMeta?.next_sequence ?? 1,
      forecast_input_tail_sequence: inputMeta?.tail_sequence ?? 0,
    };
  } finally {
    for (const plan of swapPlans) {
      if (plan.stagingDir) {
        await fs.rm(plan.stagingDir, { recursive: true, force: true }).catch(() => {});
      }
    }
  }
}

/**
 * Collector S3 model pull hook: checks HEAD <prefix>models/latest.tar.gz.
 * Never throws:
 * - Network/5xx/truncation download errors leave ETag unprocessed for retry.
 * - Local transient FS errors (ENOSPC/EACCES/etc.) and live-window-dependent
 *   live_forecast_promotion_guard rejections leave ETag unprocessed for retry.
 * - Permanent candidate-content errors (corrupt archive, missing/invalid JSON,
 *   schema/hash/contract mismatch, static gate rejections) record
 *   last_processed_model_etag so the collector does not re-download in a loop.
 */
export async function syncS3ModelPull(
  store,
  config,
  {
    now = new Date(),
    client = null,
    clientOptions = {},
    logger = console,
    extractFn = extractTarGzToDirectory,
    publishFn = publishModelBundle,
    assessPromotionGuard = undefined,
    mkdtempFn = fs.mkdtemp,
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
    if (
      state.last_error?.stage === "model_pull" &&
      state.last_model_pull_status === "published"
    ) {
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

  try {
    const result = await extractAndPublishDownloadedModel(store, config, downloaded, {
      key: keys.model,
      force: false,
      forceProvisional: false,
      skipLiveGuard: false,
      respectProvisionalSetting: true,
      now: at,
      extractFn,
      publishFn,
      assessPromotionGuard,
      mkdtempFn,
    });
    if (result.published) {
      if (effectiveEtag) {
        state.last_processed_model_etag = effectiveEtag;
      }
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

    const rejectReason = result.reason ?? "promotion_gate_rejected";
    const isTransientRejection = TRANSIENT_MODEL_REJECTION_REASONS.has(rejectReason);
    if (!isTransientRejection && effectiveEtag) {
      state.last_processed_model_etag = effectiveEtag;
    }
    state.last_model_pull_status = isTransientRejection ? "deferred" : "rejected";
    state.last_model_pull_reason = rejectReason;
    state.last_error = {
      at: nowIso,
      stage: "model_pull",
      code: isTransientRejection ? "MODEL_DEFERRED" : "MODEL_REJECTED",
      status: null,
      message: `Model bundle ${isTransientRejection ? "temporarily blocked" : "rejected"} by publishModelBundle: ${rejectReason}`,
    };
    logger?.warn?.(
      `[s3-sync] ${isTransientRejection ? "Temporarily deferred" : "Rejected"} model from ` +
      `${keys.model} (etag=${effectiveEtag}): ${rejectReason}`,
    );
    await writeSyncState(store, state, nowIso).catch(() => {});
    return {
      enabled: true,
      status: isTransientRejection ? "deferred" : "rejected",
      key: keys.model,
      etag: effectiveEtag,
      reason: rejectReason,
    };
  } catch (error) {
    const isLocalTransient =
      error?.localTransient === true || isLocalTransientFsError(error);
    if (!isLocalTransient && effectiveEtag) {
      state.last_processed_model_etag = effectiveEtag;
    }
    state.last_model_pull_status = isLocalTransient ? "local_error" : "invalid_bundle";
    state.last_model_pull_reason = error.message;
    state.last_error = errorSummary("model_pull", error, nowIso);
    logger?.warn?.(
      `[s3-sync] ${isLocalTransient ? "Local I/O failure while staging" : "Invalid model archive at"} ` +
      `${keys.model} (etag=${effectiveEtag}): ${error.message}`,
    );
    await writeSyncState(store, state, nowIso).catch(() => {});
    return {
      enabled: true,
      status: isLocalTransient ? "local_error" : "invalid_bundle",
      key: keys.model,
      etag: effectiveEtag,
      error: error.message,
    };
  }
}

export { syncS3ModelPull as syncS3ModelBeforeInference };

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
 *    (when snapshot_push_interval_minutes > 0), including optional dual bot state dirs.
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
    let attemptedDatasetPush = false;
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
        attemptedDatasetPush = true;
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
    } finally {
      if (attemptedDatasetPush) {
        store.clearRecordCaches?.();
      }
    }
  }

  // 2. Full runtime state snapshot backup check
  if (snapshotInterval > 0) {
    try {
      if (intervalElapsed(state.last_snapshot_push_at, snapshotInterval, nowMs)) {
        // backupSnapshotToS3 is pure disk I/O; drop cached records from V8 heap first.
        store.clearRecordCaches?.();
        const pushed = await backupSnapshotToS3(store.root, config, {
          now: at,
          client: getClient(),
          logger,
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
          bots_backed_up: pushed.bots_backed_up,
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

/**
 * Pure-Node remote training loop: pulls <prefix>datasets/latest.tar.gz into a
 * temp directory, trains a portable-model/1 ridge bundle on Node CPU, and
 * uploads <prefix>models/latest.tar.gz back to S3/R2. Requires no local store.
 */
export async function optimizeViaS3(
  config,
  {
    now = new Date(),
    client = null,
    clientOptions = {},
    computeBackend = "node-cpu",
  } = {},
) {
  const runTime = new Date(now);
  if (Number.isNaN(runTime.getTime())) {
    throw new TypeError("Invalid s3-optimize timestamp");
  }
  const s3 = client ?? createS3ClientFromConfig(config, clientOptions);
  const workDir = await fs.mkdtemp(path.join(os.tmpdir(), "reset-s3-optimize-"));
  try {
    const datasetDir = path.join(workDir, "dataset");
    const bundleDir = path.join(workDir, "model-bundle");
    const pulled = await pullDatasetFromS3(config, {
      outputDir: datasetDir,
      client: s3,
    });
    const trained = await trainModelBundleFromDataset({
      datasetDir,
      outputDir: bundleDir,
      now: runTime,
      computeBackend,
    });
    const pushed = await pushModelBundleToS3(config, {
      bundleDir,
      client: s3,
    });
    return {
      ok: true,
      dataset: {
        key: pulled.key,
        etag: pulled.etag,
        knowledge_cutoff: pulled.manifest.knowledge_cutoff,
        counts: pulled.manifest.counts,
      },
      model_version: trained.model.model_version,
      artifact_hash: trained.model.artifact_hash,
      architecture: trained.model.architecture,
      compute_backend: trained.model.compute_backend,
      validation_status: trained.model.validation_status,
      metrics: trained.evaluation_summary.metrics,
      gate: trained.evaluation_summary.gate,
      pushed,
    };
  } finally {
    await fs.rm(workDir, { recursive: true, force: true }).catch(() => {});
  }
}
