import fs from "node:fs/promises";
import path from "node:path";
import {
  CALIBRATION_PROFILES_SCHEMA_VERSION,
  NOTIFICATION_THRESHOLD_CALIBRATION_VERSION,
  UI_NOTIFICATION_HORIZON_HOURS,
} from "../core/calibration-contract.mjs";
import {
  extractorContract,
  matchesExtractorContract,
} from "../core/extractor-contract.mjs";
import { sha256, stableStringify } from "../core/hash.mjs";
import { primaryEvidenceAllowed } from "../core/sources.mjs";
import { immutableModelPayload, SqliteStore } from "../store/sqlite-store.mjs";
import { DeliveryStore } from "../store/delivery-store.mjs";
import {
  inferHistoricalContextSignature,
  normalizationVersionKey,
} from "../pipeline/extract.mjs";
import {
  assertPortableModel,
  buildPortableRidgeModel,
  computePortableModelHash,
  isPortableModel,
  OFFLINE_EVALUATION_SUMMARY_SCHEMA_VERSION,
} from "../model/portable-model.mjs";
import { assertModelCompatibility } from "../model/logistic-hazard.mjs";
import {
  MODEL_VERSION_PREFIX,
  modelReleaseFromVersion,
} from "../model/model-version.mjs";
import {
  evaluationArtifactHash,
  evaluationContractHash,
  modelContractHash,
} from "../model/contract.mjs";
import { FEATURE_NAMES } from "../model/features.mjs";
import {
  assertForecastInput,
  DEFAULT_FORECAST_INPUT_RETENTION,
  FORECAST_INPUT_META_SCHEMA_VERSION,
  FORECAST_INPUT_STATE_SCHEMA_VERSION,
  notificationOutcomeRevisionGate,
} from "../notifications/forecast-input.mjs";
import { PUBLICATION_META_SCHEMA_VERSION } from "../notifications/ledger.mjs";
import { loadOutcomePublicationProjection } from "../query/history-results.mjs";
import { collectAndProject } from "../pipeline/collect-and-project.mjs";

const CANONICAL_FILES = [
  "raw_observation",
  "normalized_signal",
  "event_candidate",
  "reset_outcome",
];
const IGNORED_BLOB_NAMESPACES = new Set([
  "issued-evaluation",
  "walk-forward-evaluation",
]);
const KEEP_EXACT_STATES = new Set([
  "reset-review.json",
  "publication-projection.json",
  "historical-monitor-coverage-candidates.json",
]);
const PROVIDER_HEALTH_MEDIA_TYPE = "application/vnd.reset-provider-health+json";

async function isDirectory(dirPath) {
  try {
    return (await fs.stat(dirPath)).isDirectory();
  } catch (error) {
    if (error.code === "ENOENT") return false;
    throw error;
  }
}

async function fileExists(filePath) {
  try {
    return (await fs.stat(filePath)).isFile();
  } catch (error) {
    if (error.code === "ENOENT") return false;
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

async function writeJsonAtomic(filePath, value) {
  await writeTextAtomic(filePath, `${JSON.stringify(value, null, 2)}\n`);
}

/**
 * Reads a v1 JSONL file strictly read-only.
 * Tolerates ONLY an incomplete trailing line without a terminating '\n' (e.g.
 * sudden power loss). Any malformed JSON on a complete newline-terminated line
 * throws immediately with file path and line number so revision chains can
 * never be silently broken.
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
    // Treat '\n' as the atomic JSONL line commit boundary (matches repairJsonlTail).
    const tail = lines.pop();
    if (tail && tail.length > 0) {
      droppedTrailingBytes = Buffer.byteLength(tail, "utf8");
    }
  }
  const records = [];
  const rawLines = [];
  for (let index = 0; index < lines.length; index += 1) {
    const rawLine = lines[index];
    const trimmed = rawLine.trim();
    if (!trimmed) continue;
    let parsed;
    try {
      parsed = JSON.parse(trimmed);
    } catch (error) {
      throw new Error(
        `${filePath}:${index + 1}: invalid JSON in complete line: ${error.message}`,
      );
    }
    records.push(parsed);
    rawLines.push(trimmed);
  }
  return { exists: true, records, rawLines, droppedTrailingBytes };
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

const LEGACY_V1_TZDATA_VERSIONS = [
  "2024a", "2024b", "2025a", "2025b", "2025c",
  "2026a", "2026b", "2026c", "2026d", "2027a", "unknown",
];

function findMatchingV1Contract(config, candidate) {
  const currentModelHash = modelContractHash(config);
  const currentEvalHash = evaluationContractHash(config);
  if (candidate?.model_contract_hash === currentModelHash) {
    return {
      modelContractHash: currentModelHash,
      evaluationContractHash: currentEvalHash,
      migratedFromLegacyTzdata: null,
    };
  }
  if (config.timezone_database_version === "utc") {
    const tzCandidates = new Set();
    if (
      typeof candidate?.timezone_database_version === "string" &&
      candidate.timezone_database_version.trim().length > 0
    ) {
      tzCandidates.add(candidate.timezone_database_version.trim());
    }
    if (process.versions.tz) {
      tzCandidates.add(`tzdata-${process.versions.tz}`);
    }
    for (const version of LEGACY_V1_TZDATA_VERSIONS) {
      tzCandidates.add(`tzdata-${version}`);
    }
    for (const tzVersion of tzCandidates) {
      const legacyConfig = { ...config, timezone_database_version: tzVersion };
      const legacyModelHash = modelContractHash(legacyConfig);
      if (candidate?.model_contract_hash === legacyModelHash) {
        return {
          modelContractHash: legacyModelHash,
          evaluationContractHash: evaluationContractHash(legacyConfig),
          migratedFromLegacyTzdata: tzVersion,
        };
      }
    }
  }
  return {
    modelContractHash: currentModelHash,
    evaluationContractHash: currentEvalHash,
    migratedFromLegacyTzdata: null,
  };
}

function validateAndConvertV1Model(candidate, { validationStatus, config }) {
  const expectedContractHash = modelContractHash(config);
  const expectedEvalContractHash = evaluationContractHash(config);
  const matchedContract = findMatchingV1Contract(config, candidate);

  if (isPortableModel(candidate)) {
    assertPortableModel(candidate, {
      featureNames: FEATURE_NAMES,
      featureSchemaVersion: config.feature_schema_version,
      modelContractHash: matchedContract.modelContractHash,
      requireConverged: true,
    });
    if (validationStatus === "provisional") {
      const bootstrap = config.runtime?.provisional_bootstrap;
      if (bootstrap?.enabled !== true) {
        throw new Error(
          "provisional challenger requires runtime.provisional_bootstrap.enabled=true",
        );
      }
      if (Number(candidate.event_count ?? 0) < Number(bootstrap.minimum_outcomes ?? 1)) {
        throw new Error(
          `provisional challenger event_count (${candidate.event_count ?? 0}) < minimum_outcomes (${bootstrap.minimum_outcomes})`,
        );
      }
    }
    if (matchedContract.migratedFromLegacyTzdata) {
      const rebased = structuredClone(candidate);
      rebased.model_contract_hash = expectedContractHash;
      rebased.evaluation_contract_hash = expectedEvalContractHash;
      rebased.artifact_hash = computePortableModelHash(rebased);
      assertPortableModel(rebased, {
        featureNames: FEATURE_NAMES,
        featureSchemaVersion: config.feature_schema_version,
        modelContractHash: expectedContractHash,
        requireConverged: true,
      });
      return { portable: rebased, sourceV1: candidate, matchedContract };
    }
    return { portable: candidate, sourceV1: candidate, matchedContract };
  }

  if (!candidate || typeof candidate !== "object" || Array.isArray(candidate)) {
    throw new Error("v1 model file is not a JSON object");
  }
  if (!/^[a-f0-9]{64}$/.test(candidate.artifact_hash ?? "")) {
    throw new Error("v1 model is missing a valid lowercase SHA-256 artifact_hash");
  }
  const expectedV1Hash = sha256(stableStringify(immutableModelPayload(candidate)));
  if (expectedV1Hash !== candidate.artifact_hash) {
    throw new Error("v1 model artifact_hash does not match its immutable payload");
  }
  assertModelCompatibility(candidate, {
    featureNames: FEATURE_NAMES,
    featureSchemaVersion: config.feature_schema_version,
    modelContractHash: matchedContract.modelContractHash,
    requireConverged: true,
  });
  if (validationStatus === "provisional") {
    const bootstrap = config.runtime?.provisional_bootstrap;
    if (bootstrap?.enabled !== true) {
      throw new Error(
        "provisional challenger requires runtime.provisional_bootstrap.enabled=true",
      );
    }
    if (Number(candidate.event_count ?? 0) < Number(bootstrap.minimum_outcomes ?? 1)) {
      throw new Error(
        `provisional challenger event_count (${candidate.event_count ?? 0}) < minimum_outcomes (${bootstrap.minimum_outcomes})`,
      );
    }
  }
  const portable = buildPortableRidgeModel(candidate, {
    validationStatus,
    computeBackend: "migrated-v1",
    modelContractHash: expectedContractHash,
    evaluationContractHash: expectedEvalContractHash,
    featureSchemaVersion: candidate.feature_schema_version,
  });
  assertPortableModel(portable, {
    featureNames: FEATURE_NAMES,
    featureSchemaVersion: config.feature_schema_version,
    modelContractHash: expectedContractHash,
    requireConverged: true,
  });
  return { portable, sourceV1: candidate, matchedContract };
}

function convertV1EvaluationSummary(
  v1Eval,
  activeModel,
  activeV1Model,
  config,
  nowIso,
  { matchedContract = null } = {},
) {
  if (!v1Eval || typeof v1Eval !== "object" || Array.isArray(v1Eval)) {
    return { summary: null, reason: "evaluation_missing_or_invalid" };
  }
  if (!activeModel || !activeV1Model) {
    return { summary: null, reason: "no_compatible_active_model" };
  }
  const expectedModelContract = modelContractHash(config);
  const expectedEvalContract = evaluationContractHash(config);
  const sourceModelContract =
    matchedContract?.modelContractHash ?? expectedModelContract;
  const sourceEvalContract =
    matchedContract?.evaluationContractHash ?? expectedEvalContract;

  if (v1Eval.schema_version === OFFLINE_EVALUATION_SUMMARY_SCHEMA_VERSION) {
    if (v1Eval.model?.artifact_hash !== activeModel.artifact_hash) {
      return { summary: null, reason: "evaluation_model_artifact_hash_mismatch" };
    }
    if (v1Eval.model?.model_version !== activeModel.model_version) {
      return { summary: null, reason: "evaluation_model_version_mismatch" };
    }
    if (v1Eval.model?.model_contract_hash !== expectedModelContract) {
      return { summary: null, reason: "evaluation_model_contract_hash_mismatch" };
    }
    if (v1Eval.model?.feature_schema_version !== config.feature_schema_version) {
      return { summary: null, reason: "evaluation_feature_schema_version_mismatch" };
    }
    if (v1Eval.provenance?.evaluation_contract_hash !== expectedEvalContract) {
      return { summary: null, reason: "evaluation_contract_hash_mismatch" };
    }
    return { summary: v1Eval, reason: null };
  }

  if (!v1Eval.metrics || !v1Eval.gate) {
    return { summary: null, reason: "evaluation_missing_metrics_or_gate" };
  }
  if (
    v1Eval.evaluation_artifact_hash &&
    evaluationArtifactHash(v1Eval) !== v1Eval.evaluation_artifact_hash
  ) {
    return { summary: null, reason: "evaluation_artifact_hash_mismatch" };
  }
  const provenance = v1Eval.provenance ?? {};
  const candidate = v1Eval.candidate ?? {};
  if (provenance.model_contract_hash !== sourceModelContract) {
    return { summary: null, reason: "model_contract_hash_mismatch" };
  }
  if (provenance.evaluation_contract_hash !== sourceEvalContract) {
    return { summary: null, reason: "evaluation_contract_hash_mismatch" };
  }
  if (provenance.feature_schema_version !== config.feature_schema_version) {
    return { summary: null, reason: "feature_schema_version_mismatch" };
  }
  if (
    candidate.model_version !== activeModel.model_version ||
    candidate.artifact_hash !== activeV1Model.artifact_hash ||
    (
      candidate.model_contract_hash !== undefined &&
      candidate.model_contract_hash !== sourceModelContract
    )
  ) {
    return { summary: null, reason: "evaluation_candidate_model_mismatch" };
  }

  return {
    reason: null,
    summary: {
      schema_version: OFFLINE_EVALUATION_SUMMARY_SCHEMA_VERSION,
      evaluation_version: v1Eval.evaluation_version ?? "reset-evaluation/0.4.0",
      mode: "walk_forward",
      evidence_mode: v1Eval.evidence_mode ?? "historical_walk_forward",
      generated_at: v1Eval.generated_at ?? nowIso,
      evaluation_cutoff: v1Eval.evaluation_cutoff ?? nowIso,
      compute_backend: "migrated-v1",
      validation_status: activeModel.validation_status,
      outcome_coverage_providers:
        v1Eval.outcome_coverage_providers ??
        [...(config.model?.outcome_coverage_providers ?? [])],
      model: {
        model_version: activeModel.model_version,
        artifact_hash: activeModel.artifact_hash,
        architecture: activeModel.architecture,
        compute_backend: activeModel.compute_backend,
        feature_schema_version: activeModel.feature_schema_version,
        model_contract_hash: activeModel.model_contract_hash,
        training_cutoff: activeModel.training_cutoff,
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
        ...provenance,
        model_contract_hash: expectedModelContract,
        evaluation_contract_hash: expectedEvalContract,
        source_v1_model_artifact_hash: activeV1Model.artifact_hash,
        ...(matchedContract?.migratedFromLegacyTzdata
          ? {
              source_v1_model_contract_hash: sourceModelContract,
              source_v1_evaluation_contract_hash: sourceEvalContract,
              source_v1_timezone_database_version:
                matchedContract.migratedFromLegacyTzdata,
            }
          : {}),
        migrated_from_v1: true,
      },
      metrics: v1Eval.metrics,
      calibration: Array.isArray(v1Eval.calibration) ? v1Eval.calibration : [],
      events: Array.isArray(v1Eval.events) ? v1Eval.events : [],
      gate: v1Eval.gate,
    },
  };
}

function convertV1CalibrationSnapshot(v1Snapshot, activeModel, nowIso) {
  if (!v1Snapshot || typeof v1Snapshot !== "object" || Array.isArray(v1Snapshot)) {
    return { profiles: null, reason: "calibration_snapshot_missing" };
  }
  if (!activeModel) {
    return { profiles: null, reason: "no_compatible_active_model" };
  }
  const expectedRelease =
    modelReleaseFromVersion(activeModel.model_version) ?? MODEL_VERSION_PREFIX;

  if (v1Snapshot.schema_version === CALIBRATION_PROFILES_SCHEMA_VERSION) {
    if (v1Snapshot.artifact_hash !== activeModel.artifact_hash) {
      return { profiles: null, reason: "calibration_artifact_hash_mismatch" };
    }
    const missing = UI_NOTIFICATION_HORIZON_HOURS.filter(
      (h) => !Object.hasOwn(v1Snapshot.horizons ?? {}, String(h)),
    );
    if (missing.length > 0) {
      return {
        profiles: null,
        reason: `calibration_missing_horizons:${missing.join(",")}`,
      };
    }
    return { profiles: v1Snapshot, reason: null };
  }

  if (
    v1Snapshot.schema_version !== "probability-profile-snapshot/1" ||
    !Array.isArray(v1Snapshot.profiles) ||
    v1Snapshot.profiles.length === 0
  ) {
    return { profiles: null, reason: "calibration_snapshot_unsupported_structure" };
  }

  const horizons = {};
  const cutoffsByHorizon = {};
  const seen = new Set();
  for (const entry of v1Snapshot.profiles) {
    const h = Number(entry?.horizon_hours ?? entry?.profile?.horizon_hours);
    const profile = entry?.profile;
    const lineageHash = profile?.lineage?.context_generation_hash;
    const validLineageHash = typeof lineageHash === "string" &&
      /^sha256:[a-f0-9]{64}$/.test(lineageHash);
    if (
      !Number.isInteger(h) ||
      h < 1 ||
      h > 168 ||
      seen.has(h) ||
      !profile ||
      typeof profile !== "object" ||
      Array.isArray(profile) ||
      profile.schema_version !== NOTIFICATION_THRESHOLD_CALIBRATION_VERSION ||
      profile.horizon_hours !== h
    ) {
      return {
        profiles: null,
        reason: `calibration_invalid_profile_entry:${entry?.horizon_hours ?? "unknown"}`,
      };
    }
    if (!validLineageHash || entry?.context_generation_hash !== lineageHash) {
      return {
        profiles: null,
        reason: `calibration_context_generation_hash_mismatch:${h}`,
      };
    }
    if (profile.model_release !== expectedRelease) {
      return {
        profiles: null,
        reason:
          `calibration_model_release_mismatch:expected=${expectedRelease},found=${profile.model_release ?? "null"}`,
      };
    }
    const horizonCutoff = profile.evaluation_cutoff ?? entry?.evaluation_cutoff ?? null;
    if (
      typeof horizonCutoff !== "string" ||
      !horizonCutoff.endsWith("Z") ||
      !Number.isFinite(Date.parse(horizonCutoff))
    ) {
      return {
        profiles: null,
        reason: `calibration_invalid_evaluation_cutoff:${h}`,
      };
    }
    seen.add(h);
    const clonedProfile = structuredClone(profile);
    clonedProfile.evaluation_cutoff = horizonCutoff;
    horizons[String(h)] = clonedProfile;
    cutoffsByHorizon[String(h)] = horizonCutoff;
  }

  const missingHorizons = UI_NOTIFICATION_HORIZON_HOURS.filter(
    (h) => !Object.hasOwn(horizons, String(h)),
  );
  if (missingHorizons.length > 0) {
    return {
      profiles: null,
      reason: `calibration_missing_horizons:${missingHorizons.join(",")}`,
    };
  }

  const sortedCutoffs = Object.values(cutoffsByHorizon).sort(
    (left, right) => Date.parse(left) - Date.parse(right),
  );
  const evaluationCutoff = sortedCutoffs.at(-1) ?? v1Snapshot.generated_at ?? nowIso;

  return {
    reason: null,
    profiles: {
      schema_version: CALIBRATION_PROFILES_SCHEMA_VERSION,
      generated_at: v1Snapshot.generated_at ?? nowIso,
      evaluation_cutoff: evaluationCutoff,
      evaluation_cutoffs_by_horizon: cutoffsByHorizon,
      model_version: activeModel.model_version,
      artifact_hash: activeModel.artifact_hash,
      model_release: expectedRelease,
      compute_backend: activeModel.compute_backend ?? "migrated-v1",
      source_mode: "migrated_v1_as_issued",
      horizons,
    },
  };
}

async function resolveCanonicalRecordPath(absSource, type) {
  const v1Path = path.join(absSource, "records", `${type}.jsonl`);
  if (await fileExists(v1Path)) return v1Path;
  const v2Path = path.join(absSource, "canonical", `${type}.jsonl`);
  if (await fileExists(v2Path)) return v2Path;
  return v1Path;
}

async function resolveAuditPath(absSource, fileName) {
  const v1Path = path.join(absSource, "audit", fileName);
  if (await fileExists(v1Path)) return v1Path;
  const v2Path = path.join(absSource, "canonical", "audit", fileName);
  if (await fileExists(v2Path)) return v2Path;
  return v1Path;
}

async function resolveBlobSourcePath(absSource, relBlob) {
  const v1Path = path.join(absSource, relBlob);
  if (await fileExists(v1Path)) return v1Path;
  const v2Path = path.join(absSource, "canonical", relBlob);
  if (await fileExists(v2Path)) return v2Path;
  return null;
}

/**
 * Lossless one-shot v1 -> v2 data migration tool.
 *
 * Strictly READ-ONLY on `sourceDir` (never writes or mutates any source file).
 * Reads real v1 layout (`records/*.jsonl`, `audit/coverage_assertion.jsonl`,
 * `blobs/` referenced via `blob://` with full recursive closure, `state/`,
 * `models/{champion,challenger}.json`) and strips v1 bloat (`feature_snapshot.jsonl`,
 * `indexes/`, `blobs/issued-evaluation/`, `prediction.jsonl`, `prediction_settlement.jsonl`).
 */
export async function migrateV1ToV2({
  sourceDir,
  targetDir,
  config,
  now = new Date(),
  retainedInputs = null,
  logger = console,
} = {}) {
  if (!sourceDir || !targetDir) {
    throw new TypeError("migrateV1ToV2 requires sourceDir and targetDir");
  }
  const absSource = path.resolve(sourceDir);
  const absTarget = path.resolve(targetDir);
  if (absSource === absTarget) {
    throw new Error("migrateV1ToV2 targetDir must differ from sourceDir");
  }
  if (!(await isDirectory(absSource))) {
    throw new Error(`v1 source directory does not exist: ${absSource}`);
  }
  const [hasRecordsDir, hasCanonicalDir, hasStateDir] = await Promise.all([
    isDirectory(path.join(absSource, "records")),
    isDirectory(path.join(absSource, "canonical")),
    isDirectory(path.join(absSource, "state")),
  ]);
  if (!hasRecordsDir && !hasCanonicalDir && !hasStateDir) {
    throw new Error(
      `Source directory does not look like a valid v1 data directory (missing records/ and state/): ${absSource}`,
    );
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

  const targetStore = new SqliteStore(absTarget);
  await targetStore.init();
  const deliveryStore = new DeliveryStore(absTarget);
  await deliveryStore.init();

  try {
  const report = {
    schema_version: "migration-v1-to-v2-report/1",
    migrated_at: nowIso,
    source_dir: absSource,
    target_dir: absTarget,
    source_bytes: sourceBytes,
    target_bytes: 0,
    deduplicated_same_revision: 0,
    canonical: {},
    blobs_copied: 0,
    blobs_missing: 0,
    missing_blobs: [],
    provider_states_copied: [],
    other_states_copied: [],
    normalization_cursors_seeded: 0,
    active_model: null,
    skipped_models: [],
    evaluation_summary_migrated: false,
    skipped_evaluations: [],
    calibration_profiles_migrated: false,
    calibration_profiles_skipped_reason: null,
    publication_events: { count: 0, cursor: 0 },
    forecast_inputs: { count: 0, next_sequence: 1, tail_sequence: 0, trimmed: 0 },
    delivery_migrated: [],
    offline_projection: null,
  };

  // BFS queue for transitive blob:// closure (tracks whether a blob is required for coverage)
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

  // 1. Bulk-import canonical fact JSONL files into canonical/canonical.sqlite (dropping health probes & impact_episode)
  let totalCanonicalRecords = 0;
  let totalDeduplicatedSameRevision = 0;
  let migratedObservations = [];
  let migratedSignals = [];
  for (const type of CANONICAL_FILES) {
    const srcPath = await resolveCanonicalRecordPath(absSource, type);
    const parsed = await readCompleteJsonlLines(srcPath);
    let droppedHealth = 0;
    const records = type === "raw_observation"
      ? parsed.records.filter((rec) => {
          if (rec?.data?.content?.media_type === PROVIDER_HEALTH_MEDIA_TYPE) {
            droppedHealth += 1;
            return false;
          }
          return true;
        })
      : parsed.records;
    const imported = await targetStore.importHistoricalRecords(type, records);
    for (const rec of imported.records) enqueueBlobsFromValue(rec, false);
    if (type === "raw_observation") migratedObservations = imported.records;
    if (type === "normalized_signal") migratedSignals = imported.records;
    totalCanonicalRecords += imported.imported;
    totalDeduplicatedSameRevision += imported.deduplicated_same_revision;
    report.canonical[type] = {
      records: imported.imported,
      deduplicated_same_revision: imported.deduplicated_same_revision,
      ...(type === "raw_observation" ? { dropped_health: droppedHealth } : {}),
      dropped_trailing_bytes: parsed.droppedTrailingBytes,
    };
  }

  // Seed SQLite normalization_cursors strictly from verified evidence of prior
  // normalization (never forging current-version cursors for unextracted or
  // older-extractor observations).
  if (migratedObservations.length > 0 && config?.extractor) {
    const versionKey = normalizationVersionKey(config);
    const expectedExtractor = extractorContract(config);
    const observationsByExactRef = new Map(
      migratedObservations.map((obs) => [`${obs.record_id}@${obs.revision}`, obs]),
    );
    const normState = await readJsonIfExists(
      path.join(absSource, "state", "normalization.json"),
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
    for (const signal of migratedSignals) {
      const firstRef = signal?.data?.observation_refs?.[0];
      if (!firstRef?.record_id || firstRef?.revision == null) continue;
      const obsKey = `${firstRef.record_id}@${firstRef.revision}`;
      allPriorProcessedRefs.add(obsKey);
      if (
        matchesExtractorContract(signal, expectedExtractor) &&
        (!config?.taxonomy_version ||
          signal?.data?.taxonomy_version === config.taxonomy_version)
      ) {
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

    const eligibleObs = migratedObservations.filter((observation) =>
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
        currentProcessedMap?.[ref] === true || currentSignalsByObsRef.has(ref);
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

  // 2. Bulk-import coverage_assertion.jsonl into SQLite audit_events + enqueue required coverage blobs
  const covSrc = await resolveAuditPath(absSource, "coverage_assertion.jsonl");
  const covParsed = await readCompleteJsonlLines(covSrc);
  const covImported = await targetStore.importHistoricalAudit(
    "coverage_assertion",
    covParsed.records,
  );
  for (const rec of covImported.events) {
    const isActiveNegativeCoverage =
      rec?.adequacy === "negative_label_eligible" && rec?.revoked !== true;
    enqueueBlobsFromValue(rec, isActiveNegativeCoverage);
  }
  totalDeduplicatedSameRevision += covImported.deduplicated_same_revision;
  report.canonical.coverage_assertion = {
    records: covImported.imported,
    deduplicated_same_revision: covImported.deduplicated_same_revision,
    dropped_trailing_bytes: covParsed.droppedTrailingBytes,
  };
  report.deduplicated_same_revision = totalDeduplicatedSameRevision;

  // 3. Copy provider cursors, normalization, reset-review, publication-projection,
  //    and historical-monitor-coverage-candidates.json (+ enqueue nested blob:// refs)
  const srcStateDir = path.join(absSource, "state");
  let stateEntries = [];
  try {
    stateEntries = await fs.readdir(srcStateDir, { withFileTypes: true });
  } catch (error) {
    if (error.code !== "ENOENT") throw error;
  }
  for (const entry of stateEntries) {
    if (!entry.isFile() || !entry.name.endsWith(".json")) continue;
    const isProviderState = entry.name.endsWith("-provider.json");
    if (!isProviderState && !KEEP_EXACT_STATES.has(entry.name)) continue;
    const srcFile = path.join(srcStateDir, entry.name);
    const dstFile = path.join(targetStore.stateDir, entry.name);
    const copied = await copyFileIfExists(srcFile, dstFile);
    if (copied) {
      if (isProviderState) report.provider_states_copied.push(entry.name);
      else report.other_states_copied.push(entry.name);
      const parsedState = await readJsonIfExists(srcFile);
      if (parsedState) {
        enqueueBlobsFromValue(
          parsedState,
          entry.name === "historical-monitor-coverage-candidates.json",
        );
      }
    }
  }

  if (
    totalCanonicalRecords === 0 &&
    covParsed.records.length === 0 &&
    report.provider_states_copied.length === 0 &&
    report.other_states_copied.length === 0
  ) {
    throw new Error(
      `No v1 canonical records or state files found in source directory: ${absSource}`,
    );
  }

  // 4. Transitive BFS copy of referenced evidence/coverage blobs (never blobs/issued-evaluation/)
  for (let queueIndex = 0; queueIndex < blobQueue.length; queueIndex += 1) {
    const relBlob = blobQueue[queueIndex];
    const meta = blobRequirements.get(relBlob);
    if (!meta || meta.processed) continue;
    meta.processed = true;
    const srcBlob = await resolveBlobSourcePath(absSource, relBlob);
    if (!srcBlob) {
      meta.missing = true;
      continue;
    }
    const raw = await fs.readFile(srcBlob, "utf8");
    const dstBlob = path.join(targetStore.canonicalDir, relBlob);
    await writeTextAtomic(dstBlob, raw);
    report.blobs_copied += 1;
    let parsedBlob = null;
    try {
      parsedBlob = JSON.parse(raw);
    } catch (error) {
      throw new Error(`Corrupt JSON in referenced v1 blob ${srcBlob}: ${error.message}`);
    }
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
  if (missingRequiredBlobs.length > 0) {
    throw new Error(
      `Required coverage evidence blob(s) missing in v1 source (${missingRequiredBlobs.length}): ` +
      missingRequiredBlobs.slice(0, 5).join(", "),
    );
  }
  if (missingOptionalBlobs.length > 0) {
    logger?.warn?.(
      `[migrate-v1] ${missingOptionalBlobs.length} non-coverage referenced blob(s) missing in v1 source: ` +
      missingOptionalBlobs.slice(0, 5).join(", "),
    );
  }

  // 5. Validate & migrate active model (champion.json validated preferred, fallback to challenger.json provisional)
  const srcModelsDir = path.join(absSource, "models");
  let activeModel = null;
  let activeV1Model = null;
  let activeModelSource = null;
  let activeMatchedContract = null;

  for (const [fileName, validationStatus] of [
    ["champion.json", "validated"],
    ["challenger.json", "provisional"],
  ]) {
    const candidatePath = path.join(srcModelsDir, fileName);
    let candidate = null;
    try {
      candidate = await readJsonIfExists(candidatePath);
    } catch (error) {
      report.skipped_models.push({
        file: fileName,
        model_version: null,
        artifact_version: null,
        reason: `invalid_json: ${error.message}`,
      });
      continue;
    }
    if (!candidate) continue;
    try {
      const converted = validateAndConvertV1Model(candidate, {
        validationStatus,
        config,
      });
      activeModel = converted.portable;
      activeV1Model = converted.sourceV1;
      activeModelSource = fileName;
      activeMatchedContract = converted.matchedContract;
      break;
    } catch (error) {
      report.skipped_models.push({
        file: fileName,
        model_version: candidate?.model_version ?? null,
        artifact_version: candidate?.artifact_version ?? null,
        reason: error.message,
      });
    }
  }

  if (activeModel) {
    await targetStore.writeModelArtifact(activeModel.artifact_hash, activeModel);
    await targetStore.writeActiveModel(activeModel, { keepBundlePointer: true });
    report.active_model = {
      source: activeModelSource,
      source_v1_artifact_hash: activeV1Model?.artifact_hash ?? null,
      model_version: activeModel.model_version,
      artifact_hash: activeModel.artifact_hash,
      validation_status: activeModel.validation_status,
      architecture: activeModel.architecture,
    };
  }

  // 6. Validate & migrate compatible evaluation summary (never rebrand incompatible old summaries!)
  let convertedEval = null;
  const evalCandidates = activeModelSource === "champion.json"
    ? ["champion-evaluation.json", "walk-forward-summary.json"]
    : ["walk-forward-summary.json", "champion-evaluation.json"];
  for (const evalFile of evalCandidates) {
    const rawEval = await readJsonIfExists(path.join(srcStateDir, evalFile));
    if (!rawEval) continue;
    const result = convertV1EvaluationSummary(
      rawEval,
      activeModel,
      activeV1Model,
      config,
      nowIso,
      { matchedContract: activeMatchedContract },
    );
    if (result.summary) {
      convertedEval = result.summary;
      await targetStore.writePublishedJson("evaluation-summary", convertedEval);
      report.evaluation_summary_migrated = true;
      break;
    }
    report.skipped_evaluations.push({
      file: evalFile,
      evaluation_version: rawEval?.evaluation_version ?? null,
      reason: result.reason,
    });
  }

  // 7. Validate & migrate 28-horizon calibration profiles (only when model_release matches activeModel)
  let convertedCal = null;
  const v1Cal = await readJsonIfExists(
    path.join(srcStateDir, "probability-profile-snapshot.json"),
  );
  if (v1Cal) {
    const calResult = convertV1CalibrationSnapshot(v1Cal, activeModel, nowIso);
    if (calResult.profiles) {
      convertedCal = calResult.profiles;
      await targetStore.writePublishedJson("calibration-profiles", convertedCal);
      report.calibration_profiles_migrated = true;
    } else {
      report.calibration_profiles_skipped_reason = calResult.reason;
    }
  }

  // Persist versioned bundle & atomic pointer for the migrated active model
  if (activeModel) {
    await targetStore.writeVersionedBundle(activeModel.artifact_hash, {
      model: activeModel,
      evaluationSummary: convertedEval,
      calibrationProfiles: convertedCal,
    });
    await targetStore.writeActiveBundlePointer({
      schema_version: "active-bundle-pointer/1",
      artifact_hash: activeModel.artifact_hash,
      model_version: activeModel.model_version,
      bundle_dir: `bundles/${activeModel.artifact_hash}`,
      published_at: nowIso,
    });
  }

  // 8. Migrate publication-event ledger with EXACT sequence continuity
  const pubSrc = await resolveAuditPath(absSource, "publication-event.jsonl");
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
  //    Accepts only valid notification-forecast-input-stream/2 entries; legacy /1 streams
  //    inherit monotonic tail_sequence and recomputed outcome_revision_gate with empty window
  //    so stale Bot cursors cleanly receive 409 retention_gap.
  const v1ForecastInputs = await readJsonIfExists(
    path.join(srcStateDir, "notification-forecast-inputs.json"),
  );
  if (v1ForecastInputs && typeof v1ForecastInputs === "object") {
    const rawInputs = Array.isArray(v1ForecastInputs.inputs)
      ? v1ForecastInputs.inputs
      : [];
    if (v1ForecastInputs.schema_version === FORECAST_INPUT_STATE_SCHEMA_VERSION) {
      const validInputs = [];
      for (const entry of rawInputs) {
        assertForecastInput(entry);
        validInputs.push(entry);
      }
      const sortedInputs = [...validInputs].sort(
        (left, right) => left.sequence - right.sequence,
      );
      const trimmedCount = Math.max(0, sortedInputs.length - retentionLimit);
      const keptInputs = sortedInputs.slice(trimmedCount);
      const lastInput = keptInputs.at(-1) ?? null;
      const nextSequence = Number.isSafeInteger(v1ForecastInputs.next_sequence) &&
          v1ForecastInputs.next_sequence >= 1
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
        legacy_stream_reset: false,
      };
    } else {
      const maxLegacySeq = rawInputs.reduce(
        (max, entry) => Number.isSafeInteger(entry?.sequence)
          ? Math.max(max, entry.sequence)
          : max,
        0,
      );
      const nextSequence = Number.isSafeInteger(v1ForecastInputs.next_sequence) &&
          v1ForecastInputs.next_sequence >= 1
        ? Math.max(v1ForecastInputs.next_sequence, maxLegacySeq + 1)
        : maxLegacySeq + 1;
      const computedGate = notificationOutcomeRevisionGate(
        await loadOutcomePublicationProjection(targetStore, config),
      );
      await writeJsonAtomic(
        path.join(targetStore.publishedDir, "forecast-inputs-meta.json"),
        {
          schema_version: FORECAST_INPUT_META_SCHEMA_VERSION,
          next_sequence: nextSequence,
          tail_sequence: nextSequence - 1,
          floor_sequence: nextSequence,
          retained_count: 0,
          retained_limit: retentionLimit,
          last_input_id: null,
          outcome_revision_gate: computedGate,
          updated_at: nowIso,
        },
      );
      report.forecast_inputs = {
        count: 0,
        next_sequence: nextSequence,
        tail_sequence: nextSequence - 1,
        trimmed: rawInputs.length,
        legacy_stream_reset: true,
      };
    }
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
    s3Sync: false,
  });
  report.offline_projection = {
    status: projection.status,
    prediction_id: projection.forecast?.prediction?.record_id ?? null,
    serving_ready: projection.snapshot?.readiness?.serving_ready ?? false,
    forecast_status: projection.snapshot?.readiness?.current_forecast?.status ?? null,
  };

  targetStore.close();
  report.target_bytes = await directorySizeBytes(absTarget);
  return report;
  } finally {
    targetStore.close();
  }
}
