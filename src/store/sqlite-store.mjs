import fsSync from "node:fs";
import fs from "node:fs/promises";
import path from "node:path";
import { pathToFileURL } from "node:url";
import { DatabaseSync, backup } from "./node-sqlite.mjs";
import { assertCanonicalRecord } from "../core/validate-record.mjs";
import { sha256, stableStringify } from "../core/hash.mjs";
import { repairJsonlDirectory } from "./jsonl-repair.mjs";

export const CANONICAL_RECORD_TYPES = Object.freeze([
  "raw_observation",
  "normalized_signal",
  "event_candidate",
  "reset_outcome",
]);

export const REQUIRED_SQLITE_TABLES = Object.freeze([
  "canonical_records",
  "audit_events",
  "normalization_cursors",
  "store_meta",
]);

const CANONICAL_RECORD_TYPE_SET = new Set(CANONICAL_RECORD_TYPES);

function listNonEmptyJsonlFiles(dirPath, relPrefix) {
  let entries;
  try {
    entries = fsSync.readdirSync(dirPath, { withFileTypes: true });
  } catch (error) {
    if (error.code === "ENOENT" || error.code === "ENOTDIR") return [];
    throw error;
  }
  const found = [];
  for (const entry of entries) {
    if (!entry.isFile() || !entry.name.endsWith(".jsonl")) continue;
    if (entry.name.startsWith(".tmp") || entry.name.includes(".tmp.")) continue;
    try {
      const stat = fsSync.statSync(path.join(dirPath, entry.name));
      if (stat.isFile() && stat.size > 0) {
        found.push(`${relPrefix}/${entry.name}`);
      }
    } catch (error) {
      if (error.code === "ENOENT") continue;
      throw error;
    }
  }
  return found.sort();
}

export function detectUnmigratedJsonlFiles(rootDir) {
  const absRoot = path.resolve(rootDir);
  const legacyV2Files = [
    ...listNonEmptyJsonlFiles(path.join(absRoot, "canonical"), "canonical"),
    ...listNonEmptyJsonlFiles(
      path.join(absRoot, "canonical", "audit"),
      "canonical/audit",
    ),
  ];
  const legacyV1Files = [
    ...listNonEmptyJsonlFiles(path.join(absRoot, "records"), "records"),
    ...listNonEmptyJsonlFiles(path.join(absRoot, "audit"), "audit"),
  ];
  return { legacyV2Files, legacyV1Files };
}

const SCHEMA_SQL = `
CREATE TABLE IF NOT EXISTS store_meta (
  key TEXT PRIMARY KEY,
  value TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS canonical_records (
  record_type TEXT NOT NULL,
  record_id TEXT NOT NULL,
  revision INTEGER NOT NULL CHECK (revision >= 1),
  seq INTEGER NOT NULL,
  supersedes_record_id TEXT,
  supersedes_revision INTEGER,
  created_at TEXT NOT NULL,
  is_latest INTEGER NOT NULL DEFAULT 1 CHECK (is_latest IN (0, 1)),
  available_at TEXT,
  published_at TEXT,
  ingest_provider TEXT,
  provider_item_id TEXT,
  author_identity_id TEXT,
  producer_name TEXT NOT NULL,
  producer_version TEXT NOT NULL,
  producer_config_hash TEXT,
  semantic_policy_hash TEXT,
  event_type TEXT,
  payload_json TEXT NOT NULL,
  PRIMARY KEY (record_type, record_id, revision)
);

CREATE INDEX IF NOT EXISTS idx_canonical_type_latest_seq
  ON canonical_records (record_type, is_latest, seq);

CREATE INDEX IF NOT EXISTS idx_canonical_type_seq
  ON canonical_records (record_type, seq);

CREATE INDEX IF NOT EXISTS idx_canonical_seq
  ON canonical_records (seq);

CREATE INDEX IF NOT EXISTS idx_canonical_type_producer_policy
  ON canonical_records (record_type, producer_version, semantic_policy_hash, is_latest);

CREATE INDEX IF NOT EXISTS idx_canonical_type_provider_item
  ON canonical_records (record_type, ingest_provider, provider_item_id, is_latest);

CREATE INDEX IF NOT EXISTS idx_canonical_type_event_latest
  ON canonical_records (record_type, event_type, is_latest);

CREATE INDEX IF NOT EXISTS idx_canonical_type_available_at
  ON canonical_records (record_type, available_at);

CREATE TABLE IF NOT EXISTS audit_events (
  audit_type TEXT NOT NULL,
  event_id TEXT NOT NULL,
  revision INTEGER NOT NULL CHECK (revision >= 1),
  seq INTEGER NOT NULL,
  supersedes_event_id TEXT,
  supersedes_revision INTEGER,
  payload_json TEXT NOT NULL,
  PRIMARY KEY (audit_type, event_id, revision)
);

CREATE INDEX IF NOT EXISTS idx_audit_type_seq
  ON audit_events (audit_type, seq);

CREATE INDEX IF NOT EXISTS idx_audit_seq
  ON audit_events (seq);

CREATE TABLE IF NOT EXISTS normalization_cursors (
  version_key TEXT NOT NULL,
  record_id TEXT NOT NULL,
  revision INTEGER NOT NULL CHECK (revision >= 1),
  context_signature TEXT,
  processed_at TEXT NOT NULL,
  PRIMARY KEY (version_key, record_id, revision)
);

CREATE INDEX IF NOT EXISTS idx_norm_cursors_ref
  ON normalization_cursors (record_id, revision);
`;

function exactRecordKey(record) {
  return `${record.record_id}@${record.revision}`;
}

function invalidModelArtifact(message) {
  const error = new Error(message);
  error.code = "INVALID_MODEL_ARTIFACT";
  return error;
}

export function immutableModelPayload(model) {
  const payload = structuredClone(model);
  delete payload.artifact_hash;
  delete payload.promoted_at;
  delete payload.promotion_evaluation;
  return payload;
}

export function assertStoredModelArtifact(model) {
  if (!model?.artifact_hash) return model;
  if (!/^[a-f0-9]{64}$/.test(model.artifact_hash)) {
    throw invalidModelArtifact(
      "Stored model artifact_hash is not a lowercase SHA-256 digest",
    );
  }
  const payload = immutableModelPayload(model);
  if (sha256(stableStringify(payload)) !== model.artifact_hash) {
    throw invalidModelArtifact(
      "Stored model artifact hash does not match its immutable payload",
    );
  }
  return model;
}

function isReadOnlyOpenError(error) {
  if (!error) return false;
  if (error.errcode === 8 || error.errcode === 14) return true;
  const text = `${error.message ?? ""} ${error.errstr ?? ""}`.toLowerCase();
  return text.includes("readonly") || text.includes("unable to open");
}

function hasNonEmptyWalFile(dbPath) {
  try {
    const stat = fsSync.statSync(`${dbPath}-wal`);
    return stat.isFile() && stat.size > 0;
  } catch (error) {
    if (error.code === "ENOENT") return false;
    throw error;
  }
}

function openReadOnlyDatabase(dbPath, { busyTimeoutMs = 5000 } = {}) {
  if (!fsSync.existsSync(dbPath)) {
    return { db: null, immutable: false };
  }
  const timeout = Math.max(0, Math.trunc(busyTimeoutMs));
  let db = new DatabaseSync(dbPath, { readOnly: true });
  try {
    db.exec(`PRAGMA busy_timeout = ${timeout};`);
    db.prepare("SELECT 1 FROM sqlite_master LIMIT 1").get();
    return { db, immutable: false };
  } catch (error) {
    try {
      db.close();
    } catch {
      // ignore close errors on failed handle
    }
    if (!isReadOnlyOpenError(error)) throw error;
    if (hasNonEmptyWalFile(dbPath)) {
      throw new Error(
        `Cannot open SQLite database ${dbPath} read-only: uncheckpointed WAL file exists in a read-only directory`,
        { cause: error },
      );
    }
    const immutableUri = `${pathToFileURL(path.resolve(dbPath)).href}?immutable=1`;
    db = new DatabaseSync(immutableUri, { readOnly: true });
    try {
      db.prepare("SELECT 1 FROM sqlite_master LIMIT 1").get();
      return { db, immutable: true };
    } catch (fallbackError) {
      try {
        db.close();
      } catch {
        // ignore close errors
      }
      throw fallbackError;
    }
  }
}

/**
 * Produces an atomic, self-contained SQLite snapshot file at `destDbPath`
 * with journal_mode=DELETE (no -wal/-shm sidecars), safe to call even while
 * another handle or process is concurrently writing in WAL mode.
 */
export async function backupSqliteFile(
  sourceDbPath,
  destDbPath,
  { busyTimeoutMs = 5000, sourceDb = null } = {},
) {
  const absSource = path.resolve(sourceDbPath);
  const absDest = path.resolve(destDbPath);
  await fs.mkdir(path.dirname(absDest), { recursive: true });
  for (const suffix of ["", "-wal", "-shm", "-journal"]) {
    await fs.rm(`${absDest}${suffix}`, { force: true }).catch(() => {});
  }

  let activeSource = sourceDb;
  let ownedSource = false;
  if (!activeSource) {
    const opened = openReadOnlyDatabase(absSource, { busyTimeoutMs });
    if (!opened.db) {
      throw new Error(`SQLite database does not exist: ${absSource}`);
    }
    activeSource = opened.db;
    ownedSource = true;
  }

  try {
    await backup(activeSource, absDest);
  } finally {
    if (ownedSource) {
      try {
        activeSource.close();
      } catch {
        // ignore close errors
      }
    }
  }

  const destDb = new DatabaseSync(absDest);
  try {
    destDb.exec("PRAGMA journal_mode = DELETE;");
  } finally {
    destDb.close();
  }
  for (const suffix of ["-wal", "-shm", "-journal"]) {
    await fs.rm(`${absDest}${suffix}`, { force: true }).catch(() => {});
  }
  return absDest;
}

function assertValidRecordType(type) {
  if (!CANONICAL_RECORD_TYPE_SET.has(type)) {
    throw new TypeError(`Unsupported canonical record type: ${type}`);
  }
}

function assertValidAuditType(type) {
  if (!/^[a-z0-9][a-z0-9_-]*$/i.test(String(type))) {
    throw new TypeError(`Invalid audit type: ${type}`);
  }
}

function assertHistoricalCanonicalEnvelope(type, record) {
  if (!record || typeof record !== "object" || Array.isArray(record)) {
    throw new Error(
      "Historical canonical record validation failed: record must be an object",
    );
  }
  if (record.record_type !== type) {
    throw new Error(
      `Historical canonical record validation failed: record_type ${String(record.record_type)} does not match ${type}`,
    );
  }
  if (typeof record.record_id !== "string" || record.record_id.length === 0) {
    throw new Error(
      "Historical canonical record validation failed: record_id missing",
    );
  }
  if (!Number.isInteger(record.revision) || record.revision < 1) {
    throw new Error(
      `Historical canonical record validation failed: invalid revision for ${record.record_id}`,
    );
  }
  if (
    typeof record.created_at !== "string" ||
    record.created_at.length === 0 ||
    !Number.isFinite(Date.parse(record.created_at))
  ) {
    throw new Error(
      `Historical canonical record validation failed: invalid created_at for ${record.record_id}@${record.revision}`,
    );
  }
  if (!record.data || typeof record.data !== "object" || Array.isArray(record.data)) {
    throw new Error(
      `Historical canonical record validation failed: data must be an object for ${record.record_id}@${record.revision}`,
    );
  }
  if (
    record.producer !== undefined &&
    record.producer !== null &&
    (
      typeof record.producer !== "object" ||
      Array.isArray(record.producer) ||
      (record.producer.name !== undefined &&
        record.producer.name !== null &&
        typeof record.producer.name !== "string") ||
      (record.producer.version !== undefined &&
        record.producer.version !== null &&
        typeof record.producer.version !== "string") ||
      (record.producer.config_hash !== undefined &&
        record.producer.config_hash !== null &&
        typeof record.producer.config_hash !== "string")
    )
  ) {
    throw new Error(
      `Historical canonical record validation failed: invalid producer for ${record.record_id}@${record.revision}`,
    );
  }
  if (record.revision === 1) {
    if (record.supersedes !== null && record.supersedes !== undefined) {
      throw new Error(
        `Historical canonical record validation failed: revision 1 of ${record.record_id} cannot supersede another revision`,
      );
    }
  } else if (
    !record.supersedes ||
    typeof record.supersedes !== "object" ||
    record.supersedes.record_id !== record.record_id ||
    record.supersedes.revision !== record.revision - 1
  ) {
    throw new Error(
      `Revision ${record.record_id}@${record.revision} must supersede the exact prior revision`,
    );
  }
}

function assertHistoricalAuditEnvelope(type, event) {
  if (!event || typeof event !== "object" || Array.isArray(event)) {
    throw new Error(
      `Historical audit event (${type}) validation failed: event must be an object`,
    );
  }
  const identity = event.assertion_id ?? event.event_id;
  if (typeof identity !== "string" || identity.length === 0) {
    throw new TypeError(
      "Audit event requires an assertion_id/event_id and positive revision",
    );
  }
  if (!Number.isInteger(event.revision) || event.revision < 1) {
    throw new TypeError(
      "Audit event requires an assertion_id/event_id and positive revision",
    );
  }
  for (const tsField of ["created_at", "asserted_at", "emitted_at"]) {
    if (event[tsField] !== undefined && event[tsField] !== null) {
      if (
        typeof event[tsField] !== "string" ||
        event[tsField].length === 0 ||
        !Number.isFinite(Date.parse(event[tsField]))
      ) {
        throw new Error(
          `Historical audit event (${type}) validation failed: invalid ${tsField} for ${identity}@${event.revision}`,
        );
      }
    }
  }
  if (event.revision === 1) {
    if (event.supersedes !== null && event.supersedes !== undefined) {
      throw new Error(
        `Historical audit event (${type}) validation failed: revision 1 of ${identity} cannot supersede another revision`,
      );
    }
  } else {
    const supersedesId =
      event.supersedes?.assertion_id ?? event.supersedes?.event_id;
    if (
      supersedesId !== identity ||
      event.supersedes?.revision !== event.revision - 1
    ) {
      throw new Error(
        `Audit revision ${identity}@${event.revision} must supersede the exact prior revision`,
      );
    }
  }
  return identity;
}

function canonicalIsoOrNull(value) {
  if (typeof value !== "string" || value.length === 0) return null;
  const ms = Date.parse(value);
  return Number.isFinite(ms) ? new Date(ms).toISOString() : value;
}

function extractIndexedColumns(record) {
  const data = record.data ?? {};
  const recordType = record.record_type;
  let availableAt = null;
  let publishedAt = null;
  let ingestProvider = null;
  let providerItemId = null;
  let authorIdentityId = null;
  let semanticPolicyHash = null;
  let eventType = null;

  if (recordType === "raw_observation") {
    availableAt = canonicalIsoOrNull(
      data.availability_attestation?.available_at ??
      data.fetched_at ??
      data.first_seen_at ??
      null,
    );
    publishedAt = canonicalIsoOrNull(data.published_at ?? null);
    ingestProvider = data.ingest_provider ?? null;
    providerItemId = data.provider_item_id ?? null;
    authorIdentityId = data.author?.identity_id ?? null;
  } else if (recordType === "normalized_signal") {
    availableAt = canonicalIsoOrNull(data.available_at ?? null);
    publishedAt = canonicalIsoOrNull(data.provenance?.source_published_at ?? null);
    authorIdentityId = data.provenance?.source_identity_id ?? null;
    semanticPolicyHash = data.extraction?.semantic_policy_hash ?? null;
    eventType = data.claim?.event_type ?? null;
  } else if (recordType === "event_candidate") {
    availableAt = canonicalIsoOrNull(data.as_of ?? null);
    eventType = data.event_type ?? null;
  } else if (recordType === "reset_outcome") {
    availableAt = canonicalIsoOrNull(data.known_at ?? null);
    eventType = data.event_type ?? null;
  }

  return {
    record_type: recordType,
    record_id: record.record_id,
    revision: record.revision,
    supersedes_record_id: record.supersedes?.record_id ?? null,
    supersedes_revision: record.supersedes?.revision ?? null,
    created_at: record.created_at,
    available_at: availableAt,
    published_at: publishedAt,
    ingest_provider: ingestProvider,
    provider_item_id: providerItemId,
    author_identity_id: authorIdentityId,
    producer_name: record.producer?.name ?? "",
    producer_version: record.producer?.version ?? "",
    producer_config_hash: record.producer?.config_hash ?? null,
    semantic_policy_hash: semanticPolicyHash,
    event_type: eventType,
    payload_json: JSON.stringify(record),
  };
}

export class SqliteStore {
  #appendChain = Promise.resolve();
  #db = null;
  #immutableReadOnly = false;
  #closed = false;
  #stmts = null;
  #queryCache = new Map();
  #localWriteGen = 0;

  constructor(root, { logger = console, readOnly = false } = {}) {
    this.root = path.resolve(root);
    this.logger = logger;
    this.readOnly = Boolean(readOnly);
    this.canonicalDir = path.join(this.root, "canonical");
    this.dbPath = path.join(this.canonicalDir, "canonical.sqlite");
    this.blobsDir = path.join(this.canonicalDir, "blobs");
    this.stateDir = path.join(this.root, "state");
    this.corruptTailsDir = path.join(this.stateDir, "corrupt-tails");
    this.modelsDir = path.join(this.root, "models");
    this.modelArtifactsDir = path.join(this.modelsDir, "artifacts");
    this.modelBundlesDir = path.join(this.modelsDir, "bundles");
    this.publishedDir = path.join(this.root, "published");
    this.deliveryDir = path.join(this.root, "delivery");
    this.lastRepairs = [];
  }

  #assertWritable(operation) {
    if (this.readOnly) {
      throw new Error(`SqliteStore is read-only; cannot perform ${operation}`);
    }
  }

  #prepareStatements(db) {
    const existingTables = new Set(
      db.prepare("SELECT name FROM sqlite_master WHERE type = 'table'")
        .all()
        .map((row) => row.name),
    );
    const hasCanonical = existingTables.has("canonical_records");
    const hasAudit = existingTables.has("audit_events");
    const hasNormCursors = existingTables.has("normalization_cursors");
    const hasMeta = existingTables.has("store_meta");

    const readStmts = {
      dataVersion: db.prepare("PRAGMA data_version"),
      ...(hasCanonical ? {
        allLatest: db.prepare(
          "SELECT payload_json FROM canonical_records WHERE record_type = ? AND is_latest = 1 ORDER BY seq ASC",
        ),
        allRevisions: db.prepare(
          "SELECT payload_json FROM canonical_records WHERE record_type = ? ORDER BY seq ASC",
        ),
        byExactRef: db.prepare(
          "SELECT payload_json FROM canonical_records WHERE record_type = ? AND record_id = ? AND revision = ?",
        ),
        latestById: db.prepare(
          "SELECT record_id, revision, seq, payload_json FROM canonical_records WHERE record_type = ? AND record_id = ? AND is_latest = 1",
        ),
        latestByProviderItem: db.prepare(
          "SELECT payload_json FROM canonical_records WHERE record_type = 'raw_observation' AND ingest_provider = ? AND provider_item_id = ? AND is_latest = 1 LIMIT 1",
        ),
        watermark: db.prepare(
          "SELECT COUNT(*) AS count, COALESCE(MAX(seq), 0) AS max_seq FROM canonical_records WHERE record_type = ?",
        ),
        maxCanonicalSeq: db.prepare(
          "SELECT COALESCE(MAX(seq), 0) AS max_seq FROM canonical_records",
        ),
        hasRawAfter: db.prepare(
          "SELECT 1 AS hit FROM canonical_records WHERE record_type = 'raw_observation' AND (available_at > ? OR published_at > ?) LIMIT 1",
        ),
      } : {}),
      ...(hasAudit ? {
        allAudit: db.prepare(
          "SELECT payload_json FROM audit_events WHERE audit_type = ? ORDER BY seq ASC",
        ),
        exactAudit: db.prepare(
          "SELECT payload_json FROM audit_events WHERE audit_type = ? AND event_id = ? AND revision = ?",
        ),
        latestAudit: db.prepare(
          "SELECT revision, seq, payload_json FROM audit_events WHERE audit_type = ? AND event_id = ? ORDER BY revision DESC LIMIT 1",
        ),
        auditWatermark: db.prepare(
          "SELECT COUNT(*) AS count, COALESCE(MAX(seq), 0) AS max_seq FROM audit_events",
        ),
        auditWatermarkByType: db.prepare(
          "SELECT COUNT(*) AS count, COALESCE(MAX(seq), 0) AS max_seq FROM audit_events WHERE audit_type = ?",
        ),
        maxAuditSeq: db.prepare(
          "SELECT COALESCE(MAX(seq), 0) AS max_seq FROM audit_events",
        ),
      } : {}),
      ...(hasNormCursors ? {
        normCursorsByVersion: db.prepare(
          "SELECT record_id, revision, context_signature, processed_at FROM normalization_cursors WHERE version_key = ?",
        ),
        normAllProcessedRefs: db.prepare(
          "SELECT DISTINCT record_id, revision FROM normalization_cursors",
        ),
      } : {}),
      ...(hasMeta ? {
        getMeta: db.prepare("SELECT value FROM store_meta WHERE key = ?"),
      } : {}),
    };

    if (this.readOnly) {
      return readStmts;
    }

    return {
      ...readStmts,
      hasAnyCanonicalOfType: db.prepare(
        "SELECT 1 AS hit FROM canonical_records WHERE record_type = ? LIMIT 1",
      ),
      hasAnyAuditOfType: db.prepare(
        "SELECT 1 AS hit FROM audit_events WHERE audit_type = ? LIMIT 1",
      ),
      clearLatest: db.prepare(
        "UPDATE canonical_records SET is_latest = 0 WHERE record_type = ? AND record_id = ? AND revision = ?",
      ),
      insertCanonical: db.prepare(`
        INSERT INTO canonical_records (
          record_type, record_id, revision, seq,
          supersedes_record_id, supersedes_revision, created_at, is_latest,
          available_at, published_at, ingest_provider, provider_item_id,
          author_identity_id, producer_name, producer_version,
          producer_config_hash, semantic_policy_hash, event_type, payload_json
        ) VALUES (?, ?, ?, ?, ?, ?, ?, 1, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
      `),
      insertCanonicalWithLatest: db.prepare(`
        INSERT INTO canonical_records (
          record_type, record_id, revision, seq,
          supersedes_record_id, supersedes_revision, created_at, is_latest,
          available_at, published_at, ingest_provider, provider_item_id,
          author_identity_id, producer_name, producer_version,
          producer_config_hash, semantic_policy_hash, event_type, payload_json
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
      `),
      insertAudit: db.prepare(`
        INSERT INTO audit_events (
          audit_type, event_id, revision, seq,
          supersedes_event_id, supersedes_revision, payload_json
        ) VALUES (?, ?, ?, ?, ?, ?, ?)
      `),
      upsertNormCursor: db.prepare(`
        INSERT INTO normalization_cursors (
          version_key, record_id, revision, context_signature, processed_at
        ) VALUES (?, ?, ?, ?, ?)
        ON CONFLICT(version_key, record_id, revision) DO UPDATE SET
          context_signature = excluded.context_signature,
          processed_at = excluded.processed_at
      `),
      clearNormCursorsAll: db.prepare("DELETE FROM normalization_cursors"),
      clearNormCursorsVersion: db.prepare(
        "DELETE FROM normalization_cursors WHERE version_key = ?",
      ),
      setMeta: db.prepare(`
        INSERT INTO store_meta (key, value) VALUES (?, ?)
        ON CONFLICT(key) DO UPDATE SET value = excluded.value
      `),
      deleteMeta: db.prepare("DELETE FROM store_meta WHERE key = ?"),
    };
  }

  #assertNoUnmigratedLegacyJsonl() {
    if (fsSync.existsSync(this.dbPath)) return;
    const { legacyV2Files, legacyV1Files } = detectUnmigratedJsonlFiles(this.root);
    if (legacyV2Files.length > 0) {
      const error = new Error(
        `Unmigrated legacy JSONL canonical data detected in ${this.root} ` +
        `(${legacyV2Files.slice(0, 5).join(", ")}), while canonical/canonical.sqlite is missing. ` +
        "Run 'npm run migrate:v2 -- --source <legacy-dir> --target <new-sqlite-dir>' before opening this volume.",
      );
      error.code = "UNMIGRATED_LEGACY_JSONL";
      throw error;
    }
    if (legacyV1Files.length > 0) {
      const error = new Error(
        `Unmigrated legacy v1 JSONL data detected in ${this.root} ` +
        `(${legacyV1Files.slice(0, 5).join(", ")}), while canonical/canonical.sqlite is missing. ` +
        "Run 'npm run migrate:v1 -- --source <v1-dir> --target <new-sqlite-dir>' before opening this volume.",
      );
      error.code = "UNMIGRATED_LEGACY_JSONL";
      throw error;
    }
  }

  #openWritableDb() {
    if (this.#db) return this.#db;
    this.#assertNoUnmigratedLegacyJsonl();
    fsSync.mkdirSync(this.canonicalDir, { recursive: true });
    const db = new DatabaseSync(this.dbPath);
    try {
      db.exec(`
        PRAGMA journal_mode = WAL;
        PRAGMA synchronous = NORMAL;
        PRAGMA foreign_keys = ON;
        PRAGMA busy_timeout = 5000;
      `);
      db.exec(SCHEMA_SQL);
      this.#db = db;
      this.#immutableReadOnly = false;
      this.#closed = false;
      this.#stmts = this.#prepareStatements(db);
      return db;
    } catch (error) {
      try {
        db.close();
      } catch {
        // ignore close failure
      }
      throw error;
    }
  }

  #openReadOnlyIfExists() {
    if (this.#db) return this.#db;
    this.#assertNoUnmigratedLegacyJsonl();
    const opened = openReadOnlyDatabase(this.dbPath, { busyTimeoutMs: 5000 });
    if (!opened.db) return null;
    this.#db = opened.db;
    this.#immutableReadOnly = opened.immutable;
    this.#closed = false;
    this.#stmts = this.#prepareStatements(opened.db);
    return this.#db;
  }

  #ensureDb({ allowMissing = false } = {}) {
    if (this.#db) return this.#db;
    if (this.#closed) {
      throw new Error("SqliteStore has been closed");
    }
    if (this.readOnly) {
      const db = this.#openReadOnlyIfExists();
      if (!db && !allowMissing) {
        throw new Error(`SQLite database does not exist: ${this.dbPath}`);
      }
      return db;
    }
    return this.#openWritableDb();
  }

  #hasTable(tableName) {
    if (!this.#db) return false;
    const row = this.#db
      .prepare("SELECT 1 AS hit FROM sqlite_master WHERE type = 'table' AND name = ?")
      .get(tableName);
    return Boolean(row);
  }

  #ensureReadTable(tableName, stmtKey) {
    const db = this.#ensureDb({ allowMissing: true });
    if (!db || !this.#hasTable(tableName)) return false;
    if (!this.#stmts?.[stmtKey]) {
      this.#stmts = this.#prepareStatements(db);
    }
    return Boolean(this.#stmts?.[stmtKey]);
  }

  quickCheck() {
    const db = this.#ensureDb({ allowMissing: true });
    if (!db) return { ok: true, missing: true };
    const rows = db.prepare("PRAGMA quick_check").all();
    const ok = rows.length === 1 && rows[0]?.quick_check === "ok";
    return {
      ok,
      missing: false,
      messages: rows.map((row) => row.quick_check),
    };
  }

  missingRequiredTables() {
    const db = this.#ensureDb({ allowMissing: true });
    if (!db) return [...REQUIRED_SQLITE_TABLES];
    const existing = new Set(
      db
        .prepare("SELECT name FROM sqlite_master WHERE type = 'table'")
        .all()
        .map((row) => row.name),
    );
    return REQUIRED_SQLITE_TABLES.filter((name) => !existing.has(name));
  }

  #currentDataVersion() {
    if (!this.#db || this.#immutableReadOnly) return 1;
    const row = this.#stmts.dataVersion.get();
    return row?.data_version ?? 1;
  }

  #inTransaction(fn) {
    const db = this.#ensureDb();
    db.exec("BEGIN IMMEDIATE");
    try {
      const result = fn(db);
      db.exec("COMMIT");
      return result;
    } catch (error) {
      try {
        db.exec("ROLLBACK");
      } catch {
        // ignore rollback error if transaction already aborted
      }
      throw error;
    }
  }

  #nextCanonicalSeq(minPrevSeq = 0) {
    const metaRow = this.#stmts.getMeta.get("canonical_next_seq");
    let current = metaRow ? Number(metaRow.value) : Number.NaN;
    if (!Number.isInteger(current) || current < 0) {
      const maxRow = this.#stmts.maxCanonicalSeq.get();
      current = Number(maxRow?.max_seq ?? 0);
    }
    const next = Math.max(current, Number(minPrevSeq) || 0) + 1;
    this.#stmts.setMeta.run("canonical_next_seq", String(next));
    return next;
  }

  #nextAuditSeq(minPrevSeq = 0) {
    const metaRow = this.#stmts.getMeta.get("audit_next_seq");
    let current = metaRow ? Number(metaRow.value) : Number.NaN;
    if (!Number.isInteger(current) || current < 0) {
      const maxRow = this.#stmts.maxAuditSeq.get();
      current = Number(maxRow?.max_seq ?? 0);
    }
    const next = Math.max(current, Number(minPrevSeq) || 0) + 1;
    this.#stmts.setMeta.run("audit_next_seq", String(next));
    return next;
  }

  #insertCanonicalRecordInTx(record) {
    const type = record.record_type;
    const currentLatest = this.#stmts.latestById.get(type, record.record_id) ?? null;
    if (currentLatest) {
      if (record.revision <= currentLatest.revision) {
        const exact = record.revision === currentLatest.revision
          ? currentLatest
          : (this.#stmts.byExactRef.get(type, record.record_id, record.revision) ?? null);
        if (exact) {
          if (exact.payload_json !== JSON.stringify(record)) {
            throw new Error(
              `Conflicting immutable revision ${record.record_id}@${record.revision}`,
            );
          }
          return { inserted: false, record: JSON.parse(exact.payload_json) };
        }
        if (record.revision === 1) {
          throw new Error(`Record ${record.record_id} already exists`);
        }
        throw new Error(
          `Revision ${record.record_id}@${record.revision} is not consecutive`,
        );
      }
      if (record.revision !== currentLatest.revision + 1) {
        throw new Error(
          `Revision ${record.record_id}@${record.revision} is not consecutive`,
        );
      }
      const supersedes = record.supersedes;
      if (
        supersedes?.record_id !== currentLatest.record_id ||
        supersedes?.revision !== currentLatest.revision
      ) {
        throw new Error(
          `Revision ${record.record_id}@${record.revision} must supersede the exact prior revision`,
        );
      }
      this.#stmts.clearLatest.run(type, currentLatest.record_id, currentLatest.revision);
    } else if (record.revision > 1) {
      throw new Error(
        `Revision ${record.record_id}@${record.revision} is not consecutive`,
      );
    }

    const seq = this.#nextCanonicalSeq(currentLatest?.seq ?? 0);
    const cols = extractIndexedColumns(record);
    this.#stmts.insertCanonical.run(
      cols.record_type,
      cols.record_id,
      cols.revision,
      seq,
      cols.supersedes_record_id,
      cols.supersedes_revision,
      cols.created_at,
      cols.available_at,
      cols.published_at,
      cols.ingest_provider,
      cols.provider_item_id,
      cols.author_identity_id,
      cols.producer_name,
      cols.producer_version,
      cols.producer_config_hash,
      cols.semantic_policy_hash,
      cols.event_type,
      cols.payload_json,
    );
    return { inserted: true, record };
  }

  async init() {
    this.#closed = false;
    this.#assertNoUnmigratedLegacyJsonl();
    if (this.readOnly) {
      this.#openReadOnlyIfExists();
      return this;
    }
    await Promise.all([
      fs.mkdir(this.canonicalDir, { recursive: true }),
      fs.mkdir(this.blobsDir, { recursive: true }),
      fs.mkdir(this.stateDir, { recursive: true }),
      fs.mkdir(this.modelsDir, { recursive: true }),
      fs.mkdir(this.modelArtifactsDir, { recursive: true }),
      fs.mkdir(this.modelBundlesDir, { recursive: true }),
      fs.mkdir(this.publishedDir, { recursive: true }),
    ]);
    this.lastRepairs = await repairJsonlDirectory(this.publishedDir, {
      backupDir: this.corruptTailsDir,
      logger: this.logger,
    });
    this.#openWritableDb();
    return this;
  }

  close() {
    if (this.#db) {
      if (!this.readOnly) {
        try {
          this.#db.exec("PRAGMA wal_checkpoint(TRUNCATE);");
        } catch {
          // best-effort checkpoint on close
        }
      }
      try {
        this.#db.close();
      } catch {
        // idempotent close
      }
      this.#db = null;
    }
    this.#stmts = null;
    this.#queryCache.clear();
    this.#closed = true;
  }

  async backupTo(destDbPath) {
    const db = this.#ensureDb({ allowMissing: true });
    if (!db) return false;
    await backupSqliteFile(this.dbPath, destDbPath, { sourceDb: db });
    return true;
  }

  publishedPath(fileName) {
    if (
      !/^[a-z0-9][a-z0-9._-]*$/i.test(String(fileName)) ||
      fileName.includes("..")
    ) {
      throw new TypeError(`Invalid published file name: ${fileName}`);
    }
    return path.join(this.publishedDir, fileName);
  }

  async #writeJsonAtomically(target, value, { mode = null } = {}) {
    this.#assertWritable("writeJsonAtomically");
    await fs.mkdir(path.dirname(target), { recursive: true });
    const temporary = `${target}.${process.pid}.${Date.now()}.tmp`;
    const content = `${JSON.stringify(value, null, 2)}\n`;
    if (mode !== null) {
      await fs.writeFile(temporary, content, { encoding: "utf8", mode });
      await fs.chmod(temporary, mode);
    } else {
      await fs.writeFile(temporary, content, "utf8");
    }
    await fs.rename(temporary, target);
  }

  clearRecordCaches() {
    this.#queryCache.clear();
    return true;
  }

  async all(type, { latestOnly = true } = {}) {
    assertValidRecordType(type);
    if (!this.#ensureReadTable("canonical_records", "allLatest")) return [];
    const dataVersion = this.#currentDataVersion();
    const cacheKey = `${type}:${latestOnly ? "latest" : "all"}`;
    const cached = this.#queryCache.get(cacheKey);
    if (
      cached &&
      cached.dataVersion === dataVersion &&
      cached.writeGen === this.#localWriteGen
    ) {
      return [...cached.records];
    }
    const rows = latestOnly
      ? this.#stmts.allLatest.all(type)
      : this.#stmts.allRevisions.all(type);
    const records = rows.map((row) => JSON.parse(row.payload_json));
    this.#queryCache.set(cacheKey, {
      dataVersion,
      writeGen: this.#localWriteGen,
      records,
    });
    return [...records];
  }

  async allByRefs(type, refs) {
    assertValidRecordType(type);
    if (!Array.isArray(refs)) throw new TypeError("Record refs must be an array");
    const validatedRefs = refs.map((ref) => {
      if (
        typeof ref?.record_id !== "string" ||
        !Number.isInteger(ref?.revision) ||
        ref.revision < 1
      ) {
        throw new TypeError(
          "Record refs require record_id and a positive revision",
        );
      }
      return { record_id: ref.record_id, revision: ref.revision };
    });
    if (validatedRefs.length === 0) return [];
    if (!this.#ensureReadTable("canonical_records", "byExactRef")) return [];
    const results = [];
    for (const ref of validatedRefs) {
      const row = this.#stmts.byExactRef.get(type, ref.record_id, ref.revision);
      if (row) results.push(JSON.parse(row.payload_json));
    }
    return results;
  }

  async findLatestByProviderItem(providerName, providerItemId) {
    if (!this.#ensureReadTable("canonical_records", "latestByProviderItem")) {
      return null;
    }
    const row = this.#stmts.latestByProviderItem.get(
      String(providerName),
      String(providerItemId),
    );
    return row ? JSON.parse(row.payload_json) : null;
  }

  async recordWatermark(type) {
    assertValidRecordType(type);
    if (!this.#ensureReadTable("canonical_records", "watermark")) {
      return { count: 0, max_seq: 0 };
    }
    const row = this.#stmts.watermark.get(type);
    return {
      count: Number(row?.count ?? 0),
      max_seq: Number(row?.max_seq ?? 0),
    };
  }

  async auditWatermark(type = null) {
    if (type !== null && type !== undefined) {
      assertValidAuditType(type);
      if (!this.#ensureReadTable("audit_events", "auditWatermarkByType")) {
        return { count: 0, max_seq: 0 };
      }
      const row = this.#stmts.auditWatermarkByType.get(type);
      return {
        count: Number(row?.count ?? 0),
        max_seq: Number(row?.max_seq ?? 0),
      };
    }
    if (!this.#ensureReadTable("audit_events", "auditWatermark")) {
      return { count: 0, max_seq: 0 };
    }
    const row = this.#stmts.auditWatermark.get();
    return {
      count: Number(row?.count ?? 0),
      max_seq: Number(row?.max_seq ?? 0),
    };
  }

  async hasRawObservationAfter(isoTimestamp) {
    if (!this.#ensureReadTable("canonical_records", "hasRawAfter")) return false;
    const normalized = canonicalIsoOrNull(isoTimestamp);
    if (!normalized) return false;
    const row = this.#stmts.hasRawAfter.get(normalized, normalized);
    return Boolean(row);
  }

  async appendOrReuseMany(records) {
    this.#assertWritable("appendOrReuseMany");
    if (!Array.isArray(records)) throw new TypeError("Records must be an array");
    if (records.length === 0) return [];
    const type = records[0]?.record_type;
    if (records.some((record) => record?.record_type !== type)) {
      throw new TypeError("appendOrReuseMany requires one record type per batch");
    }
    const ids = new Set();
    for (const record of records) {
      assertCanonicalRecord(record);
      assertValidRecordType(record.record_type);
      if (record.revision !== 1 || record.supersedes !== null) {
        throw new TypeError(
          "appendOrReuseMany only accepts deterministic first revisions",
        );
      }
      if (ids.has(record.record_id)) {
        throw new TypeError(`Duplicate record id in batch: ${record.record_id}`);
      }
      ids.add(record.record_id);
    }
    const operation = async () => {
      const results = this.#inTransaction(() => {
        const out = [];
        for (const record of records) {
          const existing = this.#stmts.latestById.get(type, record.record_id) ?? null;
          if (existing) {
            out.push({
              inserted: false,
              record: JSON.parse(existing.payload_json),
            });
          } else {
            out.push(this.#insertCanonicalRecordInTx(record));
          }
        }
        return out;
      });
      if (results.some((item) => item.inserted)) {
        this.#localWriteGen += 1;
        this.#queryCache.delete(`${type}:latest`);
        this.#queryCache.delete(`${type}:all`);
      }
      return results;
    };
    this.#appendChain = this.#appendChain.then(operation, operation);
    return this.#appendChain;
  }

  async append(record) {
    this.#assertWritable("append");
    const operation = async () => {
      assertCanonicalRecord(record);
      assertValidRecordType(record.record_type);
      const result = this.#inTransaction(() =>
        this.#insertCanonicalRecordInTx(record),
      );
      if (result.inserted) {
        this.#localWriteGen += 1;
        this.#queryCache.delete(`${record.record_type}:latest`);
        this.#queryCache.delete(`${record.record_type}:all`);
      }
      return result;
    };
    this.#appendChain = this.#appendChain.then(operation, operation);
    return this.#appendChain;
  }

  async appendMany(records) {
    this.#assertWritable("appendMany");
    if (!Array.isArray(records)) throw new TypeError("Records must be an array");
    if (records.length === 0) return [];
    const operation = async () => {
      for (const record of records) {
        assertCanonicalRecord(record);
        assertValidRecordType(record.record_type);
      }
      const mutatedTypes = new Set();
      const results = this.#inTransaction(() => {
        const out = [];
        for (const record of records) {
          const res = this.#insertCanonicalRecordInTx(record);
          if (res.inserted) mutatedTypes.add(record.record_type);
          out.push(res);
        }
        return out;
      });
      if (mutatedTypes.size > 0) {
        this.#localWriteGen += 1;
        for (const type of mutatedTypes) {
          this.#queryCache.delete(`${type}:latest`);
          this.#queryCache.delete(`${type}:all`);
        }
      }
      return results;
    };
    this.#appendChain = this.#appendChain.then(operation, operation);
    return this.#appendChain;
  }

  /**
   * Bulk historical migration importer for canonical JSONL records.
   *
   * Unlike online `append` / `appendMany` / `appendOrReuseMany` (which enforce
   * strict current-version `assertCanonicalRecord()` and conflict rejection),
   * this method:
   * - Validates the historical record envelope (type, record_id, positive
   *   integer revision, valid timestamp, object data, supersedes chain) without
   *   rejecting older schema revisions missing newer contract fields.
   * - Folds duplicate `(record_id, revision)` entries in file order using
   *   last-line-wins semantics (matching legacy JsonlStore loading).
   * - Verifies consecutive `1..K` revisions per `record_id` after folding.
   * - Inserts the entire batch inside a single `BEGIN IMMEDIATE ... COMMIT`
   *   transaction, setting `is_latest` once and updating `canonical_next_seq`
   *   once at transaction end.
   */
  async importHistoricalRecords(type, records) {
    this.#assertWritable("importHistoricalRecords");
    assertValidRecordType(type);
    if (!Array.isArray(records)) throw new TypeError("Records must be an array");
    if (records.length === 0) {
      return {
        imported: 0,
        deduplicated_same_revision: 0,
        records: [],
      };
    }

    let deduplicatedSameRevision = 0;
    const byRecordId = new Map();
    for (const record of records) {
      assertHistoricalCanonicalEnvelope(type, record);
      let revMap = byRecordId.get(record.record_id);
      if (!revMap) {
        revMap = new Map();
        byRecordId.set(record.record_id, revMap);
      }
      if (revMap.has(record.revision)) {
        deduplicatedSameRevision += 1;
      }
      revMap.set(record.revision, record);
    }

    const chains = [];
    for (const [recordId, revMap] of byRecordId.entries()) {
      const sortedRevs = [...revMap.keys()].sort((a, b) => a - b);
      chains.push({
        recordId,
        chain: sortedRevs.map((rev) => revMap.get(rev)),
      });
    }

    const operation = async () => {
      const importedRecords = [];
      let insertedCount = 0;
      this.#inTransaction(() => {
        const hasExisting = Boolean(this.#stmts.hasAnyCanonicalOfType.get(type));
        const metaRow = this.#stmts.getMeta.get("canonical_next_seq");
        const metaSeq = metaRow ? Number(metaRow.value) : Number.NaN;
        const maxRow = this.#stmts.maxCanonicalSeq.get();
        let seq = Math.max(
          Number.isInteger(metaSeq) && metaSeq >= 0 ? metaSeq : 0,
          Number(maxRow?.max_seq ?? 0),
        );

        const insertChain = (chain) => {
          const lastIdx = chain.length - 1;
          for (let i = 0; i < chain.length; i += 1) {
            const record = chain[i];
            seq += 1;
            const cols = extractIndexedColumns(record);
            this.#stmts.insertCanonicalWithLatest.run(
              cols.record_type,
              cols.record_id,
              cols.revision,
              seq,
              cols.supersedes_record_id,
              cols.supersedes_revision,
              cols.created_at,
              i === lastIdx ? 1 : 0,
              cols.available_at,
              cols.published_at,
              cols.ingest_provider,
              cols.provider_item_id,
              cols.author_identity_id,
              cols.producer_name,
              cols.producer_version,
              cols.producer_config_hash,
              cols.semantic_policy_hash,
              cols.event_type,
              cols.payload_json,
            );
            insertedCount += 1;
            importedRecords.push(record);
          }
        };

        if (!hasExisting) {
          for (const { recordId, chain } of chains) {
            for (let i = 0; i < chain.length; i += 1) {
              if (chain[i].revision !== i + 1) {
                throw new Error(
                  `Revision ${recordId}@${chain[i].revision} is not consecutive`,
                );
              }
            }
          }
          for (const { chain } of chains) {
            insertChain(chain);
          }
        } else {
          for (const { recordId, chain } of chains) {
            const currentLatest =
              this.#stmts.latestById.get(type, recordId) ?? null;
            if (!currentLatest) {
              for (let i = 0; i < chain.length; i += 1) {
                if (chain[i].revision !== i + 1) {
                  throw new Error(
                    `Revision ${recordId}@${chain[i].revision} is not consecutive`,
                  );
                }
              }
              insertChain(chain);
              continue;
            }
            const newRevs = [];
            for (const record of chain) {
              if (record.revision <= currentLatest.revision) {
                const exact =
                  record.revision === currentLatest.revision
                    ? currentLatest
                    : (this.#stmts.byExactRef.get(type, recordId, record.revision) ?? null);
                if (!exact) {
                  throw new Error(
                    `Revision ${recordId}@${record.revision} is not consecutive`,
                  );
                }
                if (exact.payload_json !== JSON.stringify(record)) {
                  throw new Error(
                    `Conflicting immutable revision ${recordId}@${record.revision}`,
                  );
                }
              } else {
                newRevs.push(record);
              }
            }
            if (newRevs.length > 0) {
              let expectedRev = currentLatest.revision + 1;
              for (const record of newRevs) {
                if (record.revision !== expectedRev) {
                  throw new Error(
                    `Revision ${recordId}@${record.revision} is not consecutive`,
                  );
                }
                expectedRev += 1;
              }
              if (currentLatest.seq > seq) seq = currentLatest.seq;
              this.#stmts.clearLatest.run(type, recordId, currentLatest.revision);
              insertChain(newRevs);
            }
          }
        }

        if (insertedCount > 0) {
          this.#stmts.setMeta.run("canonical_next_seq", String(seq));
        }
      });

      if (insertedCount > 0) {
        this.#localWriteGen += 1;
        this.#queryCache.delete(`${type}:latest`);
        this.#queryCache.delete(`${type}:all`);
      }

      return {
        imported: insertedCount,
        deduplicated_same_revision: deduplicatedSameRevision,
        records: importedRecords,
      };
    };

    this.#appendChain = this.#appendChain.then(operation, operation);
    return this.#appendChain;
  }

  async writeBlob(namespace, _idHint, payload) {
    this.#assertWritable("writeBlob");
    const safeNamespace = String(namespace).replace(/[^a-zA-Z0-9_-]/g, "_");
    const digest = sha256(stableStringify(payload));
    const directory = path.join(this.blobsDir, safeNamespace);
    await fs.mkdir(directory, { recursive: true });
    const filePath = path.join(directory, `${digest}.json`);
    const serialized = `${JSON.stringify(payload)}\n`;
    try {
      await fs.writeFile(filePath, serialized, { encoding: "utf8", flag: "wx" });
    } catch (error) {
      if (error.code !== "EEXIST") throw error;
      let existing;
      try {
        existing = await fs.readFile(filePath, "utf8");
      } catch (readError) {
        throw new Error(
          `Existing immutable blob cannot be verified: ${readError.message}`,
        );
      }
      let existingPayload;
      try {
        existingPayload = JSON.parse(existing);
      } catch (parseError) {
        throw new Error(
          `Existing immutable blob cannot be parsed: ${parseError.message}`,
        );
      }
      if (sha256(stableStringify(existingPayload)) !== digest) {
        throw new Error(
          `Immutable blob collision or corruption at blob://${safeNamespace}/${digest}.json`,
        );
      }
    }
    return `blob://${safeNamespace}/${digest}.json`;
  }

  async readBlob(reference) {
    const match = String(reference).match(
      /^blob:\/\/([a-zA-Z0-9_-]+)\/([a-f0-9]{64}\.json)$/,
    );
    if (!match) throw new TypeError(`Invalid blob reference: ${reference}`);
    return JSON.parse(
      await fs.readFile(path.join(this.blobsDir, match[1], match[2]), "utf8"),
    );
  }

  async allAudit(type) {
    assertValidAuditType(type);
    if (!this.#ensureReadTable("audit_events", "allAudit")) return [];
    const rows = this.#stmts.allAudit.all(type);
    return rows.map((row) => JSON.parse(row.payload_json));
  }

  async appendAudit(type, event) {
    this.#assertWritable("appendAudit");
    assertValidAuditType(type);
    const operation = async () => {
      const identity = event.assertion_id ?? event.event_id;
      if (!identity || !Number.isInteger(event.revision) || event.revision < 1) {
        throw new TypeError(
          "Audit event requires an assertion_id/event_id and positive revision",
        );
      }
      return this.#inTransaction(() => {
        const exact = this.#stmts.exactAudit.get(type, identity, event.revision) ?? null;
        if (exact) {
          if (exact.payload_json !== JSON.stringify(event)) {
            throw new Error(
              `Conflicting immutable audit revision ${identity}@${event.revision}`,
            );
          }
          return { inserted: false, event: JSON.parse(exact.payload_json) };
        }
        const previous = this.#stmts.latestAudit.get(type, identity) ?? null;
        if (event.revision === 1 && previous) {
          throw new Error(`Audit event ${identity} already exists`);
        }
        if (event.revision > 1) {
          if (!previous || previous.revision !== event.revision - 1) {
            throw new Error(
              `Audit revision ${identity}@${event.revision} is not consecutive`,
            );
          }
          const supersedesId =
            event.supersedes?.assertion_id ?? event.supersedes?.event_id;
          if (
            supersedesId !== identity ||
            event.supersedes?.revision !== previous.revision
          ) {
            throw new Error(
              `Audit revision ${identity}@${event.revision} must supersede the exact prior revision`,
            );
          }
        }
        const seq = this.#nextAuditSeq(previous?.seq ?? 0);
        this.#stmts.insertAudit.run(
          type,
          identity,
          event.revision,
          seq,
          event.supersedes?.assertion_id ?? event.supersedes?.event_id ?? null,
          event.supersedes?.revision ?? null,
          JSON.stringify(event),
        );
        return { inserted: true, event };
      });
    };
    this.#appendChain = this.#appendChain.then(operation, operation);
    return this.#appendChain;
  }

  /**
   * Bulk historical migration importer for audit JSONL logs (e.g.
   * `coverage_assertion`). Folds duplicate `(identity, revision)` entries in
   * file order (last-line-wins), verifies consecutive `1..K` revisions, and
   * inserts all events inside a single `BEGIN IMMEDIATE ... COMMIT` transaction.
   */
  async importHistoricalAudit(type, events) {
    this.#assertWritable("importHistoricalAudit");
    assertValidAuditType(type);
    if (!Array.isArray(events)) {
      throw new TypeError("Audit events must be an array");
    }
    if (events.length === 0) {
      return {
        imported: 0,
        deduplicated_same_revision: 0,
        events: [],
      };
    }

    let deduplicatedSameRevision = 0;
    const byIdentity = new Map();
    for (const event of events) {
      const identity = assertHistoricalAuditEnvelope(type, event);
      let revMap = byIdentity.get(identity);
      if (!revMap) {
        revMap = new Map();
        byIdentity.set(identity, revMap);
      }
      if (revMap.has(event.revision)) {
        deduplicatedSameRevision += 1;
      }
      revMap.set(event.revision, event);
    }

    const chains = [];
    for (const [identity, revMap] of byIdentity.entries()) {
      const sortedRevs = [...revMap.keys()].sort((a, b) => a - b);
      chains.push({
        identity,
        chain: sortedRevs.map((rev) => revMap.get(rev)),
      });
    }

    const operation = async () => {
      const importedEvents = [];
      let insertedCount = 0;
      this.#inTransaction(() => {
        const hasExisting = Boolean(this.#stmts.hasAnyAuditOfType.get(type));
        const metaRow = this.#stmts.getMeta.get("audit_next_seq");
        const metaSeq = metaRow ? Number(metaRow.value) : Number.NaN;
        const maxRow = this.#stmts.maxAuditSeq.get();
        let seq = Math.max(
          Number.isInteger(metaSeq) && metaSeq >= 0 ? metaSeq : 0,
          Number(maxRow?.max_seq ?? 0),
        );

        const insertChain = (identity, chain) => {
          for (const event of chain) {
            seq += 1;
            this.#stmts.insertAudit.run(
              type,
              identity,
              event.revision,
              seq,
              event.supersedes?.assertion_id ?? event.supersedes?.event_id ?? null,
              event.supersedes?.revision ?? null,
              JSON.stringify(event),
            );
            insertedCount += 1;
            importedEvents.push(event);
          }
        };

        if (!hasExisting) {
          for (const { identity, chain } of chains) {
            for (let i = 0; i < chain.length; i += 1) {
              if (chain[i].revision !== i + 1) {
                throw new Error(
                  `Audit revision ${identity}@${chain[i].revision} is not consecutive`,
                );
              }
            }
          }
          for (const { identity, chain } of chains) {
            insertChain(identity, chain);
          }
        } else {
          for (const { identity, chain } of chains) {
            const currentLatest = this.#stmts.latestAudit.get(type, identity) ?? null;
            if (!currentLatest) {
              for (let i = 0; i < chain.length; i += 1) {
                if (chain[i].revision !== i + 1) {
                  throw new Error(
                    `Audit revision ${identity}@${chain[i].revision} is not consecutive`,
                  );
                }
              }
              insertChain(identity, chain);
              continue;
            }
            const newRevs = [];
            for (const event of chain) {
              if (event.revision <= currentLatest.revision) {
                const exact =
                  event.revision === currentLatest.revision
                    ? currentLatest
                    : (this.#stmts.exactAudit.get(type, identity, event.revision) ?? null);
                if (!exact) {
                  throw new Error(
                    `Audit revision ${identity}@${event.revision} is not consecutive`,
                  );
                }
                if (exact.payload_json !== JSON.stringify(event)) {
                  throw new Error(
                    `Conflicting immutable audit revision ${identity}@${event.revision}`,
                  );
                }
              } else {
                newRevs.push(event);
              }
            }
            if (newRevs.length > 0) {
              let expectedRev = currentLatest.revision + 1;
              for (const event of newRevs) {
                if (event.revision !== expectedRev) {
                  throw new Error(
                    `Audit revision ${identity}@${event.revision} is not consecutive`,
                  );
                }
                expectedRev += 1;
              }
              if (currentLatest.seq > seq) seq = currentLatest.seq;
              insertChain(identity, newRevs);
            }
          }
        }

        if (insertedCount > 0) {
          this.#stmts.setMeta.run("audit_next_seq", String(seq));
        }
      });

      return {
        imported: insertedCount,
        deduplicated_same_revision: deduplicatedSameRevision,
        events: importedEvents,
      };
    };

    this.#appendChain = this.#appendChain.then(operation, operation);
    return this.#appendChain;
  }

  async getNormalizationCursors(versionKey) {
    const map = new Map();
    if (!this.#ensureReadTable("normalization_cursors", "normCursorsByVersion")) {
      return map;
    }
    const rows = this.#stmts.normCursorsByVersion.all(String(versionKey));
    for (const row of rows) {
      map.set(`${row.record_id}@${row.revision}`, {
        context_signature: row.context_signature ?? null,
        processed_at: row.processed_at,
      });
    }
    return map;
  }

  async getAllPreviouslyProcessedRefs() {
    const refs = new Set();
    if (!this.#ensureReadTable("normalization_cursors", "normAllProcessedRefs")) {
      return refs;
    }
    const rows = this.#stmts.normAllProcessedRefs.all();
    for (const row of rows) {
      refs.add(`${row.record_id}@${row.revision}`);
    }
    return refs;
  }

  async upsertNormalizationCursors(versionKey, entries, processedAt) {
    this.#assertWritable("upsertNormalizationCursors");
    if (!Array.isArray(entries) || entries.length === 0) return 0;
    const operation = async () => {
      const isoAt = new Date(processedAt).toISOString();
      const key = String(versionKey);
      return this.#inTransaction(() => {
        for (const entry of entries) {
          this.#stmts.upsertNormCursor.run(
            key,
            entry.record_id,
            entry.revision,
            entry.context_signature ?? null,
            isoAt,
          );
        }
        return entries.length;
      });
    };
    this.#appendChain = this.#appendChain.then(operation, operation);
    return this.#appendChain;
  }

  async clearNormalizationCursors({ versionKey = null } = {}) {
    this.#assertWritable("clearNormalizationCursors");
    const operation = async () =>
      this.#inTransaction(() => {
        if (versionKey === null || versionKey === undefined) {
          this.#stmts.clearNormCursorsAll.run();
        } else {
          this.#stmts.clearNormCursorsVersion.run(String(versionKey));
        }
        const genRow = this.#stmts.getMeta.get("cursor_generation");
        const nextGen = (genRow ? Number(genRow.value) : 0) + 1;
        this.#stmts.setMeta.run("cursor_generation", String(nextGen));
        this.#stmts.deleteMeta.run("process_watermark");
        return nextGen;
      });
    this.#appendChain = this.#appendChain.then(operation, operation);
    return this.#appendChain;
  }

  async getMeta(key, fallback = null) {
    if (!this.#ensureReadTable("store_meta", "getMeta")) return fallback;
    const row = this.#stmts.getMeta.get(String(key));
    if (!row) return fallback;
    try {
      return JSON.parse(row.value);
    } catch {
      return row.value;
    }
  }

  async setMeta(key, value) {
    this.#assertWritable("setMeta");
    const operation = async () =>
      this.#inTransaction(() => {
        this.#stmts.setMeta.run(String(key), JSON.stringify(value));
      });
    this.#appendChain = this.#appendChain.then(operation, operation);
    return this.#appendChain;
  }

  async deleteMeta(key) {
    this.#assertWritable("deleteMeta");
    const operation = async () =>
      this.#inTransaction(() => {
        this.#stmts.deleteMeta.run(String(key));
      });
    this.#appendChain = this.#appendChain.then(operation, operation);
    return this.#appendChain;
  }

  async readState(name, fallback = {}) {
    try {
      return JSON.parse(
        await fs.readFile(path.join(this.stateDir, `${name}.json`), "utf8"),
      );
    } catch (error) {
      if (error.code === "ENOENT") return fallback;
      throw error;
    }
  }

  async writeState(name, value) {
    await this.#writeJsonAtomically(
      path.join(this.stateDir, `${name}.json`),
      value,
      { mode: 0o600 },
    );
  }

  async readPublishedJson(fileName, fallback = null) {
    const normalized = String(fileName).endsWith(".json")
      ? String(fileName)
      : `${fileName}.json`;
    try {
      return JSON.parse(
        await fs.readFile(this.publishedPath(normalized), "utf8"),
      );
    } catch (error) {
      if (error.code === "ENOENT") return fallback;
      throw error;
    }
  }

  async writePublishedJson(fileName, value) {
    const normalized = String(fileName).endsWith(".json")
      ? String(fileName)
      : `${fileName}.json`;
    await this.#writeJsonAtomically(this.publishedPath(normalized), value);
  }

  activeModelPath() {
    return path.join(this.modelsDir, "active-model.json");
  }

  activeBundlePointerPath() {
    return path.join(this.modelsDir, "active-bundle.json");
  }

  modelBundleDir(artifactHash) {
    if (!/^[a-f0-9]{64}$/.test(String(artifactHash))) {
      throw new TypeError(
        "Model artifact_hash must be a lowercase SHA-256 digest",
      );
    }
    return path.join(this.modelBundlesDir, artifactHash);
  }

  async readActiveBundlePointer() {
    try {
      const parsed = JSON.parse(
        await fs.readFile(this.activeBundlePointerPath(), "utf8"),
      );
      if (
        !parsed ||
        typeof parsed !== "object" ||
        !/^[a-f0-9]{64}$/.test(parsed.artifact_hash ?? "")
      ) {
        return null;
      }
      return parsed;
    } catch (error) {
      if (error.code === "ENOENT") return null;
      throw error;
    }
  }

  async writeActiveBundlePointer(pointer) {
    this.#assertWritable("writeActiveBundlePointer");
    if (!/^[a-f0-9]{64}$/.test(String(pointer?.artifact_hash ?? ""))) {
      throw new TypeError(
        "Active bundle pointer requires a lowercase SHA-256 artifact_hash",
      );
    }
    await this.#writeJsonAtomically(this.activeBundlePointerPath(), pointer);
  }

  async writeVersionedBundle(
    artifactHash,
    {
      manifest = null,
      model,
      evaluationSummary = null,
      calibrationProfiles = null,
    },
  ) {
    this.#assertWritable("writeVersionedBundle");
    const bundleDir = this.modelBundleDir(artifactHash);
    await fs.mkdir(bundleDir, { recursive: true });
    await this.#writeJsonAtomically(path.join(bundleDir, "model.json"), model);
    if (evaluationSummary !== null) {
      await this.#writeJsonAtomically(
        path.join(bundleDir, "evaluation-summary.json"),
        evaluationSummary,
      );
    }
    if (calibrationProfiles !== null) {
      await this.#writeJsonAtomically(
        path.join(bundleDir, "calibration-profiles.json"),
        calibrationProfiles,
      );
    }
    if (manifest !== null) {
      await this.#writeJsonAtomically(
        path.join(bundleDir, "manifest.json"),
        manifest,
      );
    }
    return bundleDir;
  }

  async readVersionedBundleFile(artifactHash, fileName, fallback = null) {
    const bundleDir = this.modelBundleDir(artifactHash);
    try {
      return JSON.parse(
        await fs.readFile(path.join(bundleDir, fileName), "utf8"),
      );
    } catch (error) {
      if (error.code === "ENOENT") return fallback;
      throw error;
    }
  }

  async readVersionedBundleModel(artifactHash, options = {}) {
    try {
      const bundled = await this.readVersionedBundleFile(
        artifactHash,
        "model.json",
        null,
      );
      if (!bundled) return null;
      return assertStoredModelArtifact(bundled);
    } catch (error) {
      if (options?.invalidAsNull && error.code === "INVALID_MODEL_ARTIFACT") {
        return null;
      }
      throw error;
    }
  }

  async readActiveModel(options = {}) {
    const pointer = await this.readActiveBundlePointer().catch(() => null);
    if (pointer?.artifact_hash) {
      const bundled = await this.readVersionedBundleModel(
        pointer.artifact_hash,
        options,
      );
      if (bundled) return bundled;
      if (options?.invalidAsNull) return null;
    }
    return this.readModel("active-model", options);
  }

  async writeActiveModel(model, { keepBundlePointer = false } = {}) {
    this.#assertWritable("writeActiveModel");
    await this.writeModel("active-model", model);
    if (!keepBundlePointer) {
      const existingPointer = await this.readActiveBundlePointer().catch(
        () => null,
      );
      if (
        existingPointer &&
        existingPointer.artifact_hash !== model?.artifact_hash
      ) {
        await fs.rm(this.activeBundlePointerPath(), { force: true });
      }
    }
  }

  async writeModelArtifact(artifactHash, model) {
    this.#assertWritable("writeModelArtifact");
    if (!/^[a-f0-9]{64}$/.test(String(artifactHash))) {
      throw new TypeError(
        "Model artifact_hash must be a lowercase SHA-256 digest",
      );
    }
    const immutableArtifact = immutableModelPayload(model);
    if (sha256(stableStringify(immutableArtifact)) !== artifactHash) {
      throw new Error(
        "Model artifact hash does not match the immutable fitted artifact",
      );
    }
    await fs.mkdir(this.modelArtifactsDir, { recursive: true });
    const artifactRecord = {
      ...immutableArtifact,
      artifact_hash: artifactHash,
    };
    const artifactPath = path.join(this.modelArtifactsDir, `${artifactHash}.json`);
    const serialized = `${JSON.stringify(artifactRecord, null, 2)}\n`;
    try {
      await fs.writeFile(artifactPath, serialized, {
        encoding: "utf8",
        flag: "wx",
      });
    } catch (error) {
      if (error.code !== "EEXIST") throw error;
      const existingParsed = JSON.parse(
        await fs.readFile(artifactPath, "utf8"),
      );
      if (stableStringify(existingParsed) !== stableStringify(artifactRecord)) {
        throw new Error(`Conflicting immutable model artifact ${artifactHash}`);
      }
    }
    return artifactPath;
  }

  async readModel(name = "active-model", { invalidAsNull = false } = {}) {
    try {
      return assertStoredModelArtifact(
        JSON.parse(
          await fs.readFile(path.join(this.modelsDir, `${name}.json`), "utf8"),
        ),
      );
    } catch (error) {
      if (error.code === "ENOENT") return null;
      if (invalidAsNull && error.code === "INVALID_MODEL_ARTIFACT") return null;
      throw error;
    }
  }

  async writeModel(name, model) {
    this.#assertWritable("writeModel");
    await fs.mkdir(this.modelArtifactsDir, { recursive: true });
    if (model?.artifact_hash) {
      if (!/^[a-f0-9]{64}$/.test(model.artifact_hash)) {
        throw new TypeError(
          "Model artifact_hash must be a lowercase SHA-256 digest",
        );
      }
      const immutableArtifact = immutableModelPayload(model);
      if (sha256(stableStringify(immutableArtifact)) !== model.artifact_hash) {
        throw new Error(
          "Model artifact hash does not match the immutable fitted artifact",
        );
      }
      const artifactRecord = {
        ...immutableArtifact,
        artifact_hash: model.artifact_hash,
      };
      const artifactPath = path.join(
        this.modelArtifactsDir,
        `${model.artifact_hash}.json`,
      );
      const serialized = `${JSON.stringify(artifactRecord, null, 2)}\n`;
      try {
        await fs.writeFile(artifactPath, serialized, {
          encoding: "utf8",
          flag: "wx",
        });
      } catch (error) {
        if (error.code !== "EEXIST") throw error;
        const existingParsed = JSON.parse(
          await fs.readFile(artifactPath, "utf8"),
        );
        if (
          stableStringify(existingParsed) !== stableStringify(artifactRecord)
        ) {
          throw new Error(
            `Conflicting immutable model artifact ${model.artifact_hash}`,
          );
        }
      }
    }
    await this.#writeJsonAtomically(
      path.join(this.modelsDir, `${name}.json`),
      model,
    );
  }

  async readModelArtifact(artifactHash) {
    if (!/^[a-f0-9]{64}$/.test(String(artifactHash))) {
      throw new TypeError(
        "Model artifact hash must be a lowercase SHA-256 digest",
      );
    }
    try {
      const artifact = assertStoredModelArtifact(
        JSON.parse(
          await fs.readFile(
            path.join(this.modelArtifactsDir, `${artifactHash}.json`),
            "utf8",
          ),
        ),
      );
      if (artifact.artifact_hash !== artifactHash) {
        throw new Error(
          "Stored model artifact path does not match its artifact_hash",
        );
      }
      return artifact;
    } catch (error) {
      if (error.code === "ENOENT") return null;
      throw error;
    }
  }
}
