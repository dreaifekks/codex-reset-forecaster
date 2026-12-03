import fs from "node:fs/promises";
import path from "node:path";
import {
  extractorContract,
  matchesExtractorContract,
} from "../core/extractor-contract.mjs";
import { producer } from "../core/records.mjs";
import { primaryEvidenceAllowed } from "../core/sources.mjs";
import {
  computeObservationContextSignatures,
  normalizationVersionKey,
} from "../pipeline/extract.mjs";
import { collectAndProject } from "../pipeline/collect-and-project.mjs";
import { DeliveryStore } from "../store/delivery-store.mjs";
import { SqliteStore } from "../store/sqlite-store.mjs";

const PROVIDER_HEALTH_MEDIA_TYPE = "application/vnd.reset-provider-health+json";
const IGNORED_BLOB_NAMESPACES = new Set([
  "issued-evaluation",
  "walk-forward-evaluation",
]);
const SKIPPED_STATE_FILES = new Set(["normalization.json"]);

function isTempEntryName(name) {
  return (
    name.startsWith(".tmp") ||
    name.includes(".tmp.") ||
    name.endsWith(".tmp") ||
    name.startsWith(".s3-restore-")
  );
}

async function isDirectory(dirPath) {
  try {
    return (await fs.stat(dirPath)).isDirectory();
  } catch (error) {
    if (error.code === "ENOENT") return false;
    throw error;
  }
}

async function fileSizeIfExists(filePath) {
  try {
    const stat = await fs.stat(filePath);
    return stat.isFile() ? stat.size : 0;
  } catch (error) {
    if (error.code === "ENOENT") return 0;
    throw error;
  }
}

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

/**
 * Strictly read-only JSONL reader.
 * Tolerates ONLY an incomplete trailing line without a terminating '\n'.
 * Throws immediately on corrupt JSON in any complete line.
 */
async function readCompleteJsonlLines(filePath) {
  let content;
  try {
    content = await fs.readFile(filePath, "utf8");
  } catch (error) {
    if (error.code === "ENOENT") {
      return { exists: false, records: [], droppedTrailingBytes: 0 };
    }
    throw error;
  }
  const hasTrailingNewline = content.endsWith("\n");
  const lines = content.split("\n");
  let droppedTrailingBytes = 0;
  if (!hasTrailingNewline && lines.length > 0) {
    const tail = lines.pop();
    if (tail && tail.length > 0) {
      droppedTrailingBytes = Buffer.byteLength(tail, "utf8");
    }
  }
  const records = [];
  for (let index = 0; index < lines.length; index += 1) {
    const trimmed = lines[index].trim();
    if (!trimmed) continue;
    try {
      records.push(JSON.parse(trimmed));
    } catch (error) {
      throw new Error(
        `${filePath}:${index + 1}: invalid JSON in complete line: ${error.message}`,
      );
    }
  }
  return { exists: true, records, droppedTrailingBytes };
}

function normalizeBlobRelPath(value) {
  if (typeof value !== "string") return null;
  let match = value.match(/^blob:\/\/([a-zA-Z0-9_-]+)\/([a-f0-9]{16,64}\.json)$/);
  if (!match) {
    match = value.match(/^blobs\/([a-zA-Z0-9_-]+)\/([a-f0-9]{16,64}\.json)$/);
  }
  if (!match) return null;
  const [, ns, file] = match;
  if (IGNORED_BLOB_NAMESPACES.has(ns)) return null;
  return `blobs/${ns}/${file}`;
}

function collectBlobRefs(value, out) {
  if (typeof value === "string") {
    const rel = normalizeBlobRelPath(value);
    if (rel) out.add(rel);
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

async function copyDirectoryRecursive(srcDir, dstDir) {
  let entries;
  try {
    entries = await fs.readdir(srcDir, { withFileTypes: true });
  } catch (error) {
    if (error.code === "ENOENT") return 0;
    throw error;
  }
  await fs.mkdir(dstDir, { recursive: true });
  let copiedFiles = 0;
  for (const entry of entries) {
    if (isTempEntryName(entry.name)) continue;
    const srcPath = path.join(srcDir, entry.name);
    const dstPath = path.join(dstDir, entry.name);
    if (entry.isDirectory()) {
      copiedFiles += await copyDirectoryRecursive(srcPath, dstPath);
    } else if (entry.isFile()) {
      await fs.copyFile(srcPath, dstPath);
      copiedFiles += 1;
    }
  }
  return copiedFiles;
}

async function countFilesRecursive(rootDir) {
  let count = 0;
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
      if (entry.isDirectory()) await walk(full);
      else if (entry.isFile()) count += 1;
    }
  }
  await walk(rootDir);
  return count;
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

/**
 * Orders records by revision ascending within each identity while preserving
 * the original relative order of first appearance, so append-only chains always
 * insert rev 1 before rev 2..N.
 */
function orderRevisionChains(records, identityFn = (rec) => rec.record_id) {
  const groups = new Map();
  for (const rec of records) {
    const id = identityFn(rec);
    let list = groups.get(id);
    if (!list) {
      list = [];
      groups.set(id, list);
    }
    list.push(rec);
  }
  const ordered = [];
  for (const list of groups.values()) {
    list.sort((left, right) => Number(left.revision) - Number(right.revision));
    ordered.push(...list);
  }
  return ordered;
}

/**
 * Slimming, strictly read-only migration from v0.8.0 JSONL v2 layout into
 * SQLite v2 layout (`canonical/canonical.sqlite` + `canonical/blobs/`).
 *
 * Strips:
 * - `application/vnd.reset-provider-health+json` probe observations
 * - `canonical/impact_episode.jsonl` (now pure in-memory projection)
 * - Unreferenced dead `normalized_signal` records from retired extractors
 * - Unreferenced `event_candidate` records from retired deduplication versions
 * - Orphan blobs not reachable from retained canonical/audit/state records
 * - `state/normalization.json` (replaced by SQLite `normalization_cursors`)
 * - `state/corrupt-tails/`
 *
 * Preserves 100%:
 * - Referential integrity across outcomes -> candidates -> signals -> observations -> blobs
 * - `models/`, `published/`, `delivery/`, and non-normalization `state/*.json`
 * - Notification watermarks (verifies offline projection emits 0 notifications)
 */
export async function migrateV2ToSqlite({
  sourceDir,
  targetDir,
  config,
  now = new Date(),
  logger = console,
} = {}) {
  if (!sourceDir || !targetDir) {
    throw new TypeError("migrateV2ToSqlite requires sourceDir and targetDir");
  }
  const absSource = path.resolve(sourceDir);
  const absTarget = path.resolve(targetDir);
  if (absSource === absTarget) {
    throw new Error("migrateV2ToSqlite targetDir must differ from sourceDir");
  }
  if (!(await isDirectory(absSource))) {
    throw new Error(`v2 source directory does not exist: ${absSource}`);
  }
  const [hasCanonicalDir, hasStateDir, hasPublishedDir] = await Promise.all([
    isDirectory(path.join(absSource, "canonical")),
    isDirectory(path.join(absSource, "state")),
    isDirectory(path.join(absSource, "published")),
  ]);
  if (!hasCanonicalDir && !hasStateDir && !hasPublishedDir) {
    throw new Error(
      `Source directory does not look like a valid v2 data directory (missing canonical/, state/, and published/): ${absSource}`,
    );
  }
  const existingTargetSqlite = await fileSizeIfExists(
    path.join(absTarget, "canonical", "canonical.sqlite"),
  );
  if (existingTargetSqlite > 0) {
    throw new Error(
      `Target directory already contains canonical/canonical.sqlite: ${absTarget}`,
    );
  }

  const migrationTime = new Date(now);
  if (Number.isNaN(migrationTime.getTime())) {
    throw new TypeError("Invalid migration timestamp");
  }
  const nowIso = migrationTime.toISOString();
  const sourceBytes = await directorySizeBytes(absSource);

  const srcCanonicalDir = path.join(absSource, "canonical");
  const srcAuditDir = path.join(srcCanonicalDir, "audit");
  const srcBlobsDir = path.join(srcCanonicalDir, "blobs");
  const srcStateDir = path.join(absSource, "state");
  const srcPublishedDir = path.join(absSource, "published");
  const srcModelsDir = path.join(absSource, "models");
  const srcDeliveryDir = path.join(absSource, "delivery");

  const [
    rawParsed,
    signalParsed,
    candidateParsed,
    outcomeParsed,
    coverageParsed,
    pubEventsParsed,
    resetReviewState,
    impactEpisodeBytes,
    normalizationStateBytes,
    sourceBlobCount,
  ] = await Promise.all([
    readCompleteJsonlLines(path.join(srcCanonicalDir, "raw_observation.jsonl")),
    readCompleteJsonlLines(path.join(srcCanonicalDir, "normalized_signal.jsonl")),
    readCompleteJsonlLines(path.join(srcCanonicalDir, "event_candidate.jsonl")),
    readCompleteJsonlLines(path.join(srcCanonicalDir, "reset_outcome.jsonl")),
    readCompleteJsonlLines(path.join(srcAuditDir, "coverage_assertion.jsonl")),
    readCompleteJsonlLines(path.join(srcPublishedDir, "publication-events.jsonl")),
    readJsonIfExists(path.join(srcStateDir, "reset-review.json")),
    fileSizeIfExists(path.join(srcCanonicalDir, "impact_episode.jsonl")),
    fileSizeIfExists(path.join(srcStateDir, "normalization.json")),
    countFilesRecursive(srcBlobsDir),
  ]);

  // 1. Filter raw_observation: drop health probe noise
  let droppedHealthObservations = 0;
  const retainedRaw = orderRevisionChains(
    rawParsed.records.filter((record) => {
      if (record?.data?.content?.media_type === PROVIDER_HEALTH_MEDIA_TYPE) {
        droppedHealthObservations += 1;
        return false;
      }
      return true;
    }),
  );

  // 2. Retain all reset_outcome records & collect referenced candidates
  const retainedOutcomes = orderRevisionChains(outcomeParsed.records);
  const referencedCandidateIds = new Set();
  for (const outcome of retainedOutcomes) {
    for (const ref of outcome?.data?.candidate_refs ?? []) {
      if (ref?.record_id) referencedCandidateIds.add(ref.record_id);
    }
  }

  // 3. Retain event_candidate records matching current deduplication_version OR referenced by any outcome
  const expectedLinkerConfigHash = producer("event-linker", "0.3.1", {
    deduplication_version: config.deduplication_version,
  }).config_hash;
  const candidatesById = new Map();
  for (const candidate of candidateParsed.records) {
    let list = candidatesById.get(candidate.record_id);
    if (!list) {
      list = [];
      candidatesById.set(candidate.record_id, list);
    }
    list.push(candidate);
  }
  const retainedCandidates = [];
  for (const [recordId, versions] of candidatesById.entries()) {
    const keep =
      referencedCandidateIds.has(recordId) ||
      versions.some(
        (candidate) =>
          candidate?.producer?.config_hash === expectedLinkerConfigHash,
      );
    if (!keep) continue;
    versions.sort((left, right) => Number(left.revision) - Number(right.revision));
    retainedCandidates.push(...versions);
  }

  // 4. Collect all signal references from retained candidates, published events, and reset-review state
  const referencedSignalIds = new Set();
  for (const candidate of retainedCandidates) {
    for (const entry of candidate?.data?.evidence ?? []) {
      if (entry?.signal_ref?.record_id) {
        referencedSignalIds.add(entry.signal_ref.record_id);
      }
    }
  }
  for (const pubEvent of pubEventsParsed.records) {
    if (pubEvent?.source?.signal_ref?.record_id) {
      referencedSignalIds.add(pubEvent.source.signal_ref.record_id);
    }
  }
  for (const review of Object.values(resetReviewState?.reviews ?? {})) {
    if (review?.signal_ref?.record_id) {
      referencedSignalIds.add(review.signal_ref.record_id);
    }
  }

  // Retain normalized_signal matching current extractorContract OR referenced anywhere
  const expectedExtractor = config?.extractor ? extractorContract(config) : null;
  const signalsById = new Map();
  for (const signal of signalParsed.records) {
    let list = signalsById.get(signal.record_id);
    if (!list) {
      list = [];
      signalsById.set(signal.record_id, list);
    }
    list.push(signal);
  }
  const retainedSignals = [];
  for (const [recordId, versions] of signalsById.entries()) {
    const keep =
      referencedSignalIds.has(recordId) ||
      versions.some((signal) =>
        matchesExtractorContract(signal, expectedExtractor),
      );
    if (!keep) continue;
    versions.sort((left, right) => Number(left.revision) - Number(right.revision));
    retainedSignals.push(...versions);
  }

  const orderedCoverage = orderRevisionChains(
    coverageParsed.records,
    (rec) => rec.assertion_id ?? rec.event_id,
  );

  // Initialize target store
  const targetStore = new SqliteStore(absTarget, { logger });
  await targetStore.init();
  const deliveryStore = new DeliveryStore(absTarget);
  await deliveryStore.init();

  try {
    const report = {
      schema_version: "migration-v2-to-sqlite-report/1",
      migrated_at: nowIso,
      source_dir: absSource,
      target_dir: absTarget,
      source_bytes: sourceBytes,
      target_bytes: 0,
      bytes_saved: 0,
      canonical: {
        raw_observation: {
          source: rawParsed.records.length,
          migrated: retainedRaw.length,
          dropped_health: droppedHealthObservations,
          dropped_trailing_bytes: rawParsed.droppedTrailingBytes,
        },
        normalized_signal: {
          source: signalParsed.records.length,
          migrated: retainedSignals.length,
          dropped_obsolete: signalParsed.records.length - retainedSignals.length,
          dropped_trailing_bytes: signalParsed.droppedTrailingBytes,
        },
        event_candidate: {
          source: candidateParsed.records.length,
          migrated: retainedCandidates.length,
          dropped_obsolete:
            candidateParsed.records.length - retainedCandidates.length,
          dropped_trailing_bytes: candidateParsed.droppedTrailingBytes,
        },
        reset_outcome: {
          source: outcomeParsed.records.length,
          migrated: retainedOutcomes.length,
          dropped_trailing_bytes: outcomeParsed.droppedTrailingBytes,
        },
        coverage_assertion: {
          source: coverageParsed.records.length,
          migrated: orderedCoverage.length,
          dropped_trailing_bytes: coverageParsed.droppedTrailingBytes,
        },
      },
      ignored_impact_episode_bytes: impactEpisodeBytes,
      ignored_normalization_state_bytes: normalizationStateBytes,
      normalization_cursors_seeded: 0,
      blobs_source_total: sourceBlobCount,
      blobs_copied: 0,
      blobs_skipped_orphans: 0,
      blobs_missing: 0,
      missing_blobs: [],
      states_copied: [],
      models_files_copied: 0,
      published_files_copied: 0,
      delivery_files_copied: 0,
      offline_projection: null,
    };

    // Transitive blob reference collector
    const blobRequirements = new Map();
    const blobQueue = [];
    function enqueueBlobRef(relBlob, required = false) {
      const existing = blobRequirements.get(relBlob);
      if (existing) {
        if (required && !existing.required) existing.required = true;
        return;
      }
      blobRequirements.set(relBlob, { required, processed: false, missing: false });
      blobQueue.push(relBlob);
    }
    function enqueueBlobsFromValue(value, required = false) {
      const refs = new Set();
      collectBlobRefs(value, refs);
      for (const rel of refs) enqueueBlobRef(rel, required);
    }

    // Write retained canonical records into canonical/canonical.sqlite
    if (retainedRaw.length > 0) {
      await targetStore.appendMany(retainedRaw);
      for (const rec of retainedRaw) enqueueBlobsFromValue(rec, false);
    }
    if (retainedSignals.length > 0) {
      await targetStore.appendMany(retainedSignals);
      for (const rec of retainedSignals) enqueueBlobsFromValue(rec, false);
    }
    if (retainedCandidates.length > 0) {
      await targetStore.appendMany(retainedCandidates);
      for (const rec of retainedCandidates) enqueueBlobsFromValue(rec, false);
    }
    if (retainedOutcomes.length > 0) {
      await targetStore.appendMany(retainedOutcomes);
      for (const rec of retainedOutcomes) enqueueBlobsFromValue(rec, false);
    }
    for (const rec of orderedCoverage) {
      await targetStore.appendAudit("coverage_assertion", rec);
      const isActiveNegativeCoverage =
        rec?.adequacy === "negative_label_eligible" && rec?.revoked !== true;
      enqueueBlobsFromValue(rec, isActiveNegativeCoverage);
    }

    // Pre-warm normalization_cursors for retained primaryEvidenceAllowed raw_observations.
    // When source state/normalization.json is present, preserve only the current extractor
    // version's cursors (dropping retired generations and dropped health probes) plus a
    // minimal __migrated_prior__ marker for observations previously processed only by an
    // older extractor so future upgrades never backdate available_at.
    if (retainedRaw.length > 0 && config?.extractor) {
      const versionKey = normalizationVersionKey(config);
      const contextSignatures = computeObservationContextSignatures(
        retainedRaw,
        config,
      );
      const normState = await readJsonIfExists(
        path.join(srcStateDir, "normalization.json"),
      );
      const normVersions =
        normState &&
        typeof normState.versions === "object" &&
        normState.versions !== null
          ? normState.versions
          : null;
      const hasAnyNormVersions =
        normVersions !== null && Object.keys(normVersions).length > 0;
      const currentVersionEntry = normVersions?.[versionKey] ?? null;
      const currentProcessedMap = currentVersionEntry?.processed ?? null;
      const currentPriorSigs = currentVersionEntry?.context_signatures ?? {};
      const allPriorProcessedRefs = new Set();
      if (normVersions) {
        for (const state of Object.values(normVersions)) {
          for (const [ref, done] of Object.entries(state?.processed ?? {})) {
            if (done === true) allPriorProcessedRefs.add(ref);
          }
        }
      }
      const currentSignalObsRefs = new Set();
      for (const signal of retainedSignals) {
        if (!matchesExtractorContract(signal, expectedExtractor)) continue;
        const firstRef = signal.data?.observation_refs?.[0];
        if (firstRef?.record_id && firstRef?.revision != null) {
          currentSignalObsRefs.add(`${firstRef.record_id}@${firstRef.revision}`);
        }
      }

      const eligibleObs = retainedRaw.filter((observation) =>
        primaryEvidenceAllowed(observation, config),
      );
      const cursorEntries = [];
      const priorOnlyEntries = [];
      for (const observation of eligibleObs) {
        const ref = `${observation.record_id}@${observation.revision}`;
        const alreadyCurrent =
          !hasAnyNormVersions ||
          currentProcessedMap?.[ref] === true ||
          currentSignalObsRefs.has(ref);
        if (alreadyCurrent) {
          cursorEntries.push({
            record_id: observation.record_id,
            revision: observation.revision,
            context_signature:
              Object.prototype.hasOwnProperty.call(currentPriorSigs, ref)
                ? currentPriorSigs[ref]
                : (contextSignatures.get(ref) ?? null),
          });
        } else if (allPriorProcessedRefs.has(ref)) {
          priorOnlyEntries.push({
            record_id: observation.record_id,
            revision: observation.revision,
            context_signature: null,
          });
        }
      }
      if (cursorEntries.length > 0) {
        report.normalization_cursors_seeded =
          await targetStore.upsertNormalizationCursors(
            versionKey,
            cursorEntries,
            nowIso,
          );
      }
      if (priorOnlyEntries.length > 0) {
        await targetStore.upsertNormalizationCursors(
          "__migrated_prior__",
          priorOnlyEntries,
          nowIso,
        );
      }
    }

    // Copy state/*.json except normalization.json (skip corrupt-tails/ & temp files)
    let stateEntries = [];
    try {
      stateEntries = await fs.readdir(srcStateDir, { withFileTypes: true });
    } catch (error) {
      if (error.code !== "ENOENT") throw error;
    }
    let hadNotificationBaseline = pubEventsParsed.records.length > 0;
    for (const entry of stateEntries) {
      if (!entry.isFile() || !entry.name.endsWith(".json")) continue;
      if (isTempEntryName(entry.name) || SKIPPED_STATE_FILES.has(entry.name)) {
        continue;
      }
      const srcFile = path.join(srcStateDir, entry.name);
      const dstFile = path.join(targetStore.stateDir, entry.name);
      await fs.copyFile(srcFile, dstFile);
      await fs.chmod(dstFile, 0o600).catch(() => {});
      report.states_copied.push(entry.name);
      if (entry.name === "publication-projection.json") {
        hadNotificationBaseline = true;
      }
      const parsedState = await readJsonIfExists(srcFile);
      if (parsedState) {
        enqueueBlobsFromValue(
          parsedState,
          entry.name === "historical-monitor-coverage-candidates.json",
        );
      }
    }
    report.states_copied.sort();

    // Transitive BFS copy of ONLY referenced blobs (preserving exact filenames!)
    while (blobQueue.length > 0) {
      const relBlob = blobQueue.shift();
      const meta = blobRequirements.get(relBlob);
      if (!meta || meta.processed) continue;
      meta.processed = true;
      const srcBlob = path.join(srcCanonicalDir, relBlob);
      let raw;
      try {
        raw = await fs.readFile(srcBlob, "utf8");
      } catch (error) {
        if (error.code === "ENOENT") {
          meta.missing = true;
          continue;
        }
        throw error;
      }
      let parsedBlob;
      try {
        parsedBlob = JSON.parse(raw);
      } catch (error) {
        throw new Error(
          `Corrupt JSON in referenced blob ${srcBlob}: ${error.message}`,
        );
      }
      const dstBlob = path.join(targetStore.canonicalDir, relBlob);
      await writeTextAtomic(dstBlob, raw);
      report.blobs_copied += 1;
      if (parsedBlob) {
        enqueueBlobsFromValue(parsedBlob, meta.required);
      }
    }

    const missingRequiredBlobs = [];
    const missingOptionalBlobs = [];
    for (const [relBlob, meta] of blobRequirements.entries()) {
      if (!meta.missing) continue;
      if (meta.required) missingRequiredBlobs.push(relBlob);
      else missingOptionalBlobs.push(relBlob);
    }
    report.missing_blobs = [...missingRequiredBlobs, ...missingOptionalBlobs];
    report.blobs_missing = report.missing_blobs.length;
    report.blobs_skipped_orphans = Math.max(
      0,
      sourceBlobCount - report.blobs_copied,
    );
    if (missingRequiredBlobs.length > 0) {
      throw new Error(
        `Required coverage evidence blob(s) missing in v2 source (${missingRequiredBlobs.length}): ` +
        missingRequiredBlobs.slice(0, 5).join(", "),
      );
    }
    if (missingOptionalBlobs.length > 0) {
      logger?.warn?.(
        `[migrate-v2] ${missingOptionalBlobs.length} non-coverage referenced blob(s) missing in v2 source: ` +
        missingOptionalBlobs.slice(0, 5).join(", "),
      );
    }

    // Copy models/, published/, and delivery/ verbatim
    report.models_files_copied = await copyDirectoryRecursive(
      srcModelsDir,
      targetStore.modelsDir,
    );
    report.published_files_copied = await copyDirectoryRecursive(
      srcPublishedDir,
      targetStore.publishedDir,
    );
    report.delivery_files_copied = await copyDirectoryRecursive(
      srcDeliveryDir,
      deliveryStore.deliveryDir,
    );

    // Offline verification: smooth snapshot refresh with ZERO duplicate notifications
    const projection = await collectAndProject(targetStore, config, {
      now: migrationTime,
      collect: false,
      process: false,
      projectNotifications: true,
      s3Sync: false,
    });
    const notificationsEmitted = Array.isArray(projection.notifications?.events)
      ? projection.notifications.events.length
      : 0;
    report.offline_projection = {
      status: projection.status,
      prediction_id: projection.forecast?.prediction?.record_id ?? null,
      serving_ready: projection.snapshot?.readiness?.serving_ready ?? false,
      forecast_status:
        projection.snapshot?.readiness?.current_forecast?.status ?? null,
      notifications_emitted: notificationsEmitted,
    };
    if (hadNotificationBaseline && notificationsEmitted > 0) {
      throw new Error(
        `Migration offline projection unexpectedly emitted ${notificationsEmitted} notification(s) against migrated baseline`,
      );
    }

    targetStore.close();
    report.target_bytes = await directorySizeBytes(absTarget);
    report.bytes_saved = Math.max(0, report.source_bytes - report.target_bytes);
    return report;
  } finally {
    targetStore.close();
  }
}
