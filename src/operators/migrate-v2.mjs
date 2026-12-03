import fs from "node:fs/promises";
import path from "node:path";
import {
  extractorContract,
  matchesExtractorContract,
} from "../core/extractor-contract.mjs";
import { producer } from "../core/records.mjs";
import { primaryEvidenceAllowed } from "../core/sources.mjs";
import {
  inferHistoricalContextSignature,
  normalizationVersionKey,
} from "../pipeline/extract.mjs";
import { collectAndProject } from "../pipeline/collect-and-project.mjs";
import { assessActiveModelCompatibility } from "../runtime/readiness.mjs";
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

function parseRecordIdFromRefString(value) {
  if (typeof value !== "string") return null;
  const match = value.match(/^([a-z]+_[a-zA-Z0-9_-]+)@\d+$/);
  return match ? match[1] : null;
}

function collectSignalRefsDeep(value, out) {
  if (!value || typeof value !== "object") return;
  if (Array.isArray(value)) {
    for (const item of value) collectSignalRefsDeep(item, out);
    return;
  }
  for (const [key, val] of Object.entries(value)) {
    if (
      key === "signal_ref" &&
      val &&
      typeof val === "object" &&
      typeof val.record_id === "string"
    ) {
      out.add(val.record_id);
    } else if (
      (key === "active_authority_signal_ref" || key === "signal_ref") &&
      typeof val === "string"
    ) {
      const id = parseRecordIdFromRefString(val);
      if (id) out.add(id);
    } else if (key === "seen_authority_signal_refs" && Array.isArray(val)) {
      for (const item of val) {
        if (typeof item === "string") {
          const id = parseRecordIdFromRefString(item);
          if (id) out.add(id);
        } else if (item && typeof item === "object" && typeof item.record_id === "string") {
          out.add(item.record_id);
        }
      }
    } else if (val && typeof val === "object") {
      collectSignalRefsDeep(val, out);
    }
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
  assessPromotionGuard = undefined,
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
    publicationProjectionState,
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
    readJsonIfExists(path.join(srcStateDir, "publication-projection.json")),
    fileSizeIfExists(path.join(srcCanonicalDir, "impact_episode.jsonl")),
    fileSizeIfExists(path.join(srcStateDir, "normalization.json")),
    countFilesRecursive(srcBlobsDir),
  ]);

  // 1. Filter raw_observation: drop health probe noise (preserving file order)
  let droppedHealthObservations = 0;
  const retainedRaw = rawParsed.records.filter((record) => {
    if (record?.data?.content?.media_type === PROVIDER_HEALTH_MEDIA_TYPE) {
      droppedHealthObservations += 1;
      return false;
    }
    return true;
  });

  // 2. Retain all reset_outcome records (preserving file order) & collect referenced candidates
  const retainedOutcomes = outcomeParsed.records;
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
    retainedCandidates.push(...versions);
  }

  // 4. Collect all signal references from retained candidates, published events
  //    (including nested report.forecast.authority_conditioning.signal_ref),
  //    state/publication-projection.json (seen_authority_signal_refs / active_authority_signal_ref),
  //    and state/reset-review.json
  const referencedSignalIds = new Set();
  for (const candidate of retainedCandidates) {
    for (const entry of candidate?.data?.evidence ?? []) {
      if (entry?.signal_ref?.record_id) {
        referencedSignalIds.add(entry.signal_ref.record_id);
      }
    }
  }
  collectSignalRefsDeep(pubEventsParsed.records, referencedSignalIds);
  collectSignalRefsDeep(publicationProjectionState, referencedSignalIds);
  collectSignalRefsDeep(resetReviewState, referencedSignalIds);

  // Retain normalized_signal matching current taxonomy_version + extractorContract OR referenced anywhere
  const expectedExtractor = config?.extractor ? extractorContract(config) : null;
  const matchesCurrentSignalContract = (signal) =>
    matchesExtractorContract(signal, expectedExtractor) &&
    (!config?.taxonomy_version ||
      signal?.data?.taxonomy_version === config.taxonomy_version);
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
      versions.some((signal) => matchesCurrentSignalContract(signal));
    if (!keep) continue;
    retainedSignals.push(...versions);
  }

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
      deduplicated_same_revision: 0,
      canonical: {
        raw_observation: {
          source: rawParsed.records.length,
          migrated: 0,
          dropped_health: droppedHealthObservations,
          deduplicated_same_revision: 0,
          dropped_trailing_bytes: rawParsed.droppedTrailingBytes,
        },
        normalized_signal: {
          source: signalParsed.records.length,
          migrated: 0,
          dropped_obsolete: signalParsed.records.length - retainedSignals.length,
          deduplicated_same_revision: 0,
          dropped_trailing_bytes: signalParsed.droppedTrailingBytes,
        },
        event_candidate: {
          source: candidateParsed.records.length,
          migrated: 0,
          dropped_obsolete:
            candidateParsed.records.length - retainedCandidates.length,
          deduplicated_same_revision: 0,
          dropped_trailing_bytes: candidateParsed.droppedTrailingBytes,
        },
        reset_outcome: {
          source: outcomeParsed.records.length,
          migrated: 0,
          deduplicated_same_revision: 0,
          dropped_trailing_bytes: outcomeParsed.droppedTrailingBytes,
        },
        coverage_assertion: {
          source: coverageParsed.records.length,
          migrated: 0,
          deduplicated_same_revision: 0,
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

    // Bulk-import retained historical canonical & audit records in single transactions
    // per table (envelope-checked, last-line-wins folding for duplicate (id, rev)).
    const rawImport = await targetStore.importHistoricalRecords(
      "raw_observation",
      retainedRaw,
    );
    for (const rec of rawImport.records) enqueueBlobsFromValue(rec, false);

    const signalImport = await targetStore.importHistoricalRecords(
      "normalized_signal",
      retainedSignals,
    );
    for (const rec of signalImport.records) enqueueBlobsFromValue(rec, false);

    const candidateImport = await targetStore.importHistoricalRecords(
      "event_candidate",
      retainedCandidates,
    );
    for (const rec of candidateImport.records) enqueueBlobsFromValue(rec, false);

    const outcomeImport = await targetStore.importHistoricalRecords(
      "reset_outcome",
      retainedOutcomes,
    );
    for (const rec of outcomeImport.records) enqueueBlobsFromValue(rec, false);

    const coverageImport = await targetStore.importHistoricalAudit(
      "coverage_assertion",
      coverageParsed.records,
    );
    for (const rec of coverageImport.events) {
      const isActiveNegativeCoverage =
        rec?.adequacy === "negative_label_eligible" && rec?.revoked !== true;
      enqueueBlobsFromValue(rec, isActiveNegativeCoverage);
    }

    report.canonical.raw_observation.migrated = rawImport.imported;
    report.canonical.raw_observation.deduplicated_same_revision =
      rawImport.deduplicated_same_revision;
    report.canonical.normalized_signal.migrated = signalImport.imported;
    report.canonical.normalized_signal.deduplicated_same_revision =
      signalImport.deduplicated_same_revision;
    report.canonical.event_candidate.migrated = candidateImport.imported;
    report.canonical.event_candidate.deduplicated_same_revision =
      candidateImport.deduplicated_same_revision;
    report.canonical.reset_outcome.migrated = outcomeImport.imported;
    report.canonical.reset_outcome.deduplicated_same_revision =
      outcomeImport.deduplicated_same_revision;
    report.canonical.coverage_assertion.migrated = coverageImport.imported;
    report.canonical.coverage_assertion.deduplicated_same_revision =
      coverageImport.deduplicated_same_revision;
    report.deduplicated_same_revision =
      rawImport.deduplicated_same_revision +
      signalImport.deduplicated_same_revision +
      candidateImport.deduplicated_same_revision +
      outcomeImport.deduplicated_same_revision +
      coverageImport.deduplicated_same_revision;

    // Seed normalization_cursors strictly from verified evidence of completion:
    // - Current `versionKey` cursor is written ONLY if source state/normalization.json
    //   has `versions[versionKey].processed[ref] === true` OR a migrated normalized_signal
    //   already matches BOTH current taxonomy_version and extractorContract.
    // - Observations processed only under older versions (or older signals) receive
    //   a `__migrated_prior__` marker so previouslyProcessedRefs preserves anti-backdating
    //   (`available_at = now`) on re-extraction without forging a current-version cursor.
    // - Unextracted observations receive NO cursor so the first live tick extracts them.
    if (rawImport.records.length > 0 && config?.extractor) {
      const versionKey = normalizationVersionKey(config);
      const observationsByExactRef = new Map(
        rawImport.records.map((obs) => [`${obs.record_id}@${obs.revision}`, obs]),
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
      const currentSignalsByObsRef = new Map();
      for (const signal of signalParsed.records) {
        const firstRef = signal?.data?.observation_refs?.[0];
        if (!firstRef?.record_id || firstRef?.revision == null) continue;
        allPriorProcessedRefs.add(`${firstRef.record_id}@${firstRef.revision}`);
      }
      for (const signal of signalImport.records) {
        const firstRef = signal?.data?.observation_refs?.[0];
        if (!firstRef?.record_id || firstRef?.revision == null) continue;
        const obsKey = `${firstRef.record_id}@${firstRef.revision}`;
        if (matchesCurrentSignalContract(signal)) {
          const priorSig = currentSignalsByObsRef.get(obsKey);
          const createdCmp = priorSig
            ? String(signal.created_at ?? "").localeCompare(String(priorSig.created_at ?? ""))
            : 1;
          if (
            !priorSig ||
            createdCmp > 0 ||
            (createdCmp === 0 && Number(signal.revision) >= Number(priorSig.revision))
          ) {
            currentSignalsByObsRef.set(obsKey, signal);
          }
        }
      }

      const eligibleObs = rawImport.records.filter((observation) =>
        primaryEvidenceAllowed(observation, config),
      );
      const cursorEntries = [];
      const priorOnlyEntries = [];
      for (const observation of eligibleObs) {
        const ref = `${observation.record_id}@${observation.revision}`;
        const hasPriorSig = Object.prototype.hasOwnProperty.call(
          currentPriorSigs,
          ref,
        );
        const alreadyCurrent =
          currentProcessedMap?.[ref] === true ||
          currentSignalsByObsRef.has(ref);
        if (alreadyCurrent) {
          const resolvedContextSig = hasPriorSig
            ? currentPriorSigs[ref]
            : inferHistoricalContextSignature(
                observation,
                currentSignalsByObsRef.get(ref) ?? null,
                observationsByExactRef,
              );
          if (resolvedContextSig !== null) {
            cursorEntries.push({
              record_id: observation.record_id,
              revision: observation.revision,
              context_signature: resolvedContextSig,
            });
          } else {
            // Historical parent context for this reply/quote cannot be proven
            // without state/normalization.json; keep anti-backdating prior marker
            // only so the first post-migration pass safely verifies & reconciles.
            priorOnlyEntries.push({
              record_id: observation.record_id,
              revision: observation.revision,
              context_signature: null,
            });
          }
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

    // Preserve existing semantic-reset-reviews audit blobs verbatim (older v0.8.0
    // reviews did not record audit_blob_ref on reset_review entries).
    const srcResetReviewBlobsDir = path.join(srcBlobsDir, "semantic-reset-reviews");
    let resetReviewBlobEntries = [];
    try {
      resetReviewBlobEntries = await fs.readdir(srcResetReviewBlobsDir, {
        withFileTypes: true,
      });
    } catch (error) {
      if (error.code !== "ENOENT") throw error;
    }
    for (const entry of resetReviewBlobEntries) {
      if (
        !entry.isFile() ||
        isTempEntryName(entry.name) ||
        !entry.name.endsWith(".json")
      ) {
        continue;
      }
      enqueueBlobRef(`blobs/semantic-reset-reviews/${entry.name}`, false);
    }

    // Transitive BFS copy of ONLY referenced blobs (preserving exact filenames!)
    for (let queueIndex = 0; queueIndex < blobQueue.length; queueIndex += 1) {
      const relBlob = blobQueue[queueIndex];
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
    const [hasSourceActiveBundle, hasSourceActiveModelFile] = await Promise.all([
      fileSizeIfExists(path.join(srcModelsDir, "active-bundle.json")),
      fileSizeIfExists(path.join(srcModelsDir, "active-model.json")),
    ]);
    const sourceHadActiveModel =
      hasSourceActiveBundle > 0 || hasSourceActiveModelFile > 0;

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

    if (sourceHadActiveModel) {
      const activeModel = await targetStore.readActiveModel();
      const compatibility = assessActiveModelCompatibility(activeModel, config);
      if (!compatibility.compatible) {
        throw new Error(
          `Migrated active model is incompatible with target config contract: ${compatibility.reason}`,
        );
      }
    }

    // Offline verification: smooth snapshot refresh with ZERO duplicate notifications
    const projection = await collectAndProject(targetStore, config, {
      now: migrationTime,
      collect: false,
      process: false,
      projectNotifications: true,
      s3Sync: false,
      ...(typeof assessPromotionGuard === "function"
        ? { assessPromotionGuard }
        : {}),
    });
    const notificationsEmitted = Array.isArray(projection.notifications?.events)
      ? projection.notifications.events.length
      : 0;
    const effectivePrediction =
      projection.forecast?.prediction ?? projection.snapshot?.prediction ?? null;
    report.offline_projection = {
      status: projection.status,
      projection_status: projection.status,
      prediction_id: effectivePrediction?.record_id ?? null,
      serving_ready: projection.snapshot?.readiness?.serving_ready ?? false,
      forecast_status:
        projection.snapshot?.readiness?.current_forecast?.status ?? null,
      notifications_emitted: notificationsEmitted,
    };
    if (sourceHadActiveModel) {
      const allowedPromotionBlocked =
        projection.status === "promotion_blocked" &&
        Boolean(projection.snapshot?.prediction);
      if (
        projection.status === "no_active_model" ||
        (!allowedPromotionBlocked && !effectivePrediction)
      ) {
        const reason =
          projection.readiness?.active_model_compatibility?.reason ??
          projection.promotion_guard?.reason ??
          projection.reason ??
          projection.status;
        throw new Error(
          `Migration offline projection failed to produce a forecast for migrated active model (status=${projection.status}, reason=${reason})`,
        );
      }
    }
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
