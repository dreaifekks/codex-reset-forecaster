import { createReadStream } from "node:fs";
import fs from "node:fs/promises";
import path from "node:path";
import { createInterface } from "node:readline";
import { assertCanonicalRecord } from "../core/validate-record.mjs";
import { sha256, stableStringify } from "../core/hash.mjs";
import {
  inspectJsonlTail,
  repairJsonlDirectory,
  repairJsonlTail,
} from "./jsonl-repair.mjs";

export const CANONICAL_RECORD_TYPES = Object.freeze([
  "raw_observation",
  "normalized_signal",
  "event_candidate",
  "impact_episode",
  "reset_outcome",
]);

const TARGETED_RECORD_CACHE_LIMIT = 1_024;
const TARGETED_SCAN_TAIL_RECORDS = 512;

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

export class JsonlStore {
  #appendChain = Promise.resolve();
  #recordsCache = new Map();
  #recordLoadPromises = new Map();
  #latestRecordsCache = new Map();
  #latestRecordLoadPromises = new Map();
  #targetedRecordsCache = new Map();
  #latestTargetedRecordsCache = new Map();
  #negativeRefScanSizes = new Map();
  #scanChains = new Map();
  #repairedFiles = new Set();

  constructor(root, { logger = console, readOnly = false } = {}) {
    this.root = path.resolve(root);
    this.logger = logger;
    this.readOnly = Boolean(readOnly);
    this.canonicalDir = path.join(this.root, "canonical");
    this.recordsDir = this.canonicalDir;
    this.auditDir = path.join(this.canonicalDir, "audit");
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
      throw new Error(`JsonlStore is read-only; cannot perform ${operation}`);
    }
  }

  async init() {
    if (this.readOnly) {
      return this;
    }
    await Promise.all([
      fs.mkdir(this.canonicalDir, { recursive: true }),
      fs.mkdir(this.auditDir, { recursive: true }),
      fs.mkdir(this.blobsDir, { recursive: true }),
      fs.mkdir(this.stateDir, { recursive: true }),
      fs.mkdir(this.modelsDir, { recursive: true }),
      fs.mkdir(this.modelArtifactsDir, { recursive: true }),
      fs.mkdir(this.modelBundlesDir, { recursive: true }),
      fs.mkdir(this.publishedDir, { recursive: true }),
    ]);
    const repairs = [
      ...(await repairJsonlDirectory(this.canonicalDir, {
        backupDir: this.corruptTailsDir,
        logger: this.logger,
      })),
      ...(await repairJsonlDirectory(this.auditDir, {
        backupDir: this.corruptTailsDir,
        logger: this.logger,
      })),
      ...(await repairJsonlDirectory(this.publishedDir, {
        backupDir: this.corruptTailsDir,
        logger: this.logger,
      })),
    ];
    this.lastRepairs = repairs;
    for (const type of CANONICAL_RECORD_TYPES) {
      this.#repairedFiles.add(this.recordPath(type));
    }
    return this;
  }

  recordPath(type) {
    if (!CANONICAL_RECORD_TYPES.includes(type)) {
      throw new TypeError(`Unsupported canonical record type: ${type}`);
    }
    return path.join(this.recordsDir, `${type}.jsonl`);
  }

  auditPath(type) {
    if (!/^[a-z0-9][a-z0-9_-]*$/i.test(String(type))) {
      throw new TypeError(`Invalid audit type: ${type}`);
    }
    return path.join(this.auditDir, `${type}.jsonl`);
  }

  publishedPath(fileName) {
    if (!/^[a-z0-9][a-z0-9._-]*$/i.test(String(fileName)) || fileName.includes("..")) {
      throw new TypeError(`Invalid published file name: ${fileName}`);
    }
    return path.join(this.publishedDir, fileName);
  }

  async #ensureFileRepaired(filePath) {
    if (this.readOnly || this.#repairedFiles.has(filePath)) return;
    const result = await repairJsonlTail(filePath, {
      backupDir: this.corruptTailsDir,
      logger: this.logger,
    });
    if (result.repaired) this.lastRepairs.push(result);
    this.#repairedFiles.add(filePath);
  }

  async #openReadStreamRange(filePath) {
    if (this.readOnly) {
      const inspection = await inspectJsonlTail(filePath);
      if (!inspection.exists) return null;
      if (inspection.truncatedBytes > 0) {
        this.logger?.warn?.(
          `[jsonl-store:readOnly] Ignoring ${inspection.truncatedBytes} incomplete trailing byte(s) in ${filePath}`,
        );
      }
      if (inspection.validBytes === 0) return { empty: true, stream: null };
      return {
        empty: false,
        stream: createReadStream(filePath, {
          encoding: "utf8",
          start: 0,
          end: inspection.validBytes - 1,
        }),
      };
    }
    await this.#ensureFileRepaired(filePath);
    try {
      await fs.access(filePath);
    } catch (error) {
      if (error.code === "ENOENT") return null;
      throw error;
    }
    return {
      empty: false,
      stream: createReadStream(filePath, { encoding: "utf8" }),
    };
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

  #targetedCache(type) {
    let cache = this.#targetedRecordsCache.get(type);
    if (!cache) {
      cache = new Map();
      this.#targetedRecordsCache.set(type, cache);
    }
    return cache;
  }

  #negativeScanCache(type) {
    let cache = this.#negativeRefScanSizes.get(type);
    if (!cache) {
      cache = new Map();
      this.#negativeRefScanSizes.set(type, cache);
    }
    return cache;
  }

  #latestTargetedCache(type) {
    let cache = this.#latestTargetedRecordsCache.get(type);
    if (!cache) {
      cache = new Map();
      this.#latestTargetedRecordsCache.set(type, cache);
    }
    return cache;
  }

  #cacheLatestTargetedRecord(type, record, fileSize) {
    const cache = this.#latestTargetedCache(type);
    cache.delete(record.record_id);
    cache.set(record.record_id, { record, fileSize });
    while (cache.size > TARGETED_RECORD_CACHE_LIMIT) {
      cache.delete(cache.keys().next().value);
    }
  }

  #cacheTargetedRecord(type, record) {
    const cache = this.#targetedCache(type);
    const key = exactRecordKey(record);
    cache.delete(key);
    cache.set(key, record);
    while (cache.size > TARGETED_RECORD_CACHE_LIMIT) {
      cache.delete(cache.keys().next().value);
    }
    this.#negativeScanCache(type).delete(key);
  }

  #cacheScanTail(type, records) {
    for (const record of records) this.#cacheTargetedRecord(type, record);
  }

  async #recordFileSize(type) {
    try {
      return (await fs.stat(this.recordPath(type))).size;
    } catch (error) {
      if (error.code === "ENOENT") return 0;
      throw error;
    }
  }

  async #withTypeScan(type, operation) {
    const previous = this.#scanChains.get(type) ?? Promise.resolve();
    const current = previous.then(operation, operation);
    this.#scanChains.set(type, current);
    try {
      return await current;
    } finally {
      if (this.#scanChains.get(type) === current) this.#scanChains.delete(type);
    }
  }

  async #scanFile(type, visit) {
    const filePath = this.recordPath(type);
    const opened = await this.#openReadStreamRange(filePath);
    if (!opened || opened.empty) return;
    const input = opened.stream;
    const lines = createInterface({ input, crlfDelay: Infinity });
    let lineNumber = 0;
    const tail = [];
    let tailIndex = 0;
    try {
      for await (const line of lines) {
        lineNumber += 1;
        if (!line) continue;
        let record;
        try {
          record = JSON.parse(line);
        } catch (error) {
          throw new Error(`${type}.jsonl:${lineNumber}: ${error.message}`);
        }
        visit(record);
        if (tail.length < TARGETED_SCAN_TAIL_RECORDS) {
          tail.push(record);
        } else {
          tail[tailIndex] = record;
          tailIndex = (tailIndex + 1) % TARGETED_SCAN_TAIL_RECORDS;
        }
      }
    } finally {
      lines.close();
      input.destroy();
    }
    if (tail.length === TARGETED_SCAN_TAIL_RECORDS && tailIndex > 0) {
      this.#cacheScanTail(type, [
        ...tail.slice(tailIndex),
        ...tail.slice(0, tailIndex),
      ]);
    } else {
      this.#cacheScanTail(type, tail);
    }
  }

  async #loadLatestRecordsMap(type) {
    let latest = this.#latestRecordsCache.get(type);
    if (latest) return latest;
    const fullyLoaded = this.#recordsCache.get(type);
    if (fullyLoaded) {
      latest = new Map();
      for (const record of fullyLoaded) {
        const previous = latest.get(record.record_id);
        if (!previous || record.revision > previous.revision) {
          latest.set(record.record_id, record);
        }
      }
      this.#latestRecordsCache.set(type, latest);
      return latest;
    }
    let loading = this.#latestRecordLoadPromises.get(type);
    if (!loading) {
      loading = (async () => {
        const filePath = this.recordPath(type);
        const opened = await this.#openReadStreamRange(filePath);
        const map = new Map();
        if (!opened || opened.empty) {
          this.#latestRecordsCache.set(type, map);
          return map;
        }
        const input = opened.stream;
        const lines = createInterface({ input, crlfDelay: Infinity });
        let lineNumber = 0;
        try {
          for await (const line of lines) {
            lineNumber += 1;
            if (!line) continue;
            let record;
            try {
              record = JSON.parse(line);
            } catch (error) {
              throw new Error(`${type}.jsonl:${lineNumber}: ${error.message}`);
            }
            const previous = map.get(record.record_id);
            if (!previous || record.revision > previous.revision) {
              map.set(record.record_id, record);
            }
          }
        } finally {
          lines.close();
          input.destroy();
        }
        this.#latestRecordsCache.set(type, map);
        return map;
      })();
      this.#latestRecordLoadPromises.set(type, loading);
    }
    try {
      return await loading;
    } finally {
      if (this.#latestRecordLoadPromises.get(type) === loading) {
        this.#latestRecordLoadPromises.delete(type);
      }
    }
  }

  async #loadRecords(type) {
    let records = this.#recordsCache.get(type);
    if (records) return records;
    let loading = this.#recordLoadPromises.get(type);
    if (!loading) {
      loading = (async () => {
        const filePath = this.recordPath(type);
        const opened = await this.#openReadStreamRange(filePath);
        if (!opened || opened.empty) {
          const empty = [];
          this.#recordsCache.set(type, empty);
          if (!this.#latestRecordsCache.has(type)) {
            this.#latestRecordsCache.set(type, new Map());
          }
          return empty;
        }
        const loaded = [];
        const latest = new Map();
        const input = opened.stream;
        const lines = createInterface({ input, crlfDelay: Infinity });
        let lineNumber = 0;
        try {
          for await (const line of lines) {
            lineNumber += 1;
            if (!line) continue;
            let record;
            try {
              record = JSON.parse(line);
            } catch (error) {
              throw new Error(`${type}.jsonl:${lineNumber}: ${error.message}`);
            }
            loaded.push(record);
            const previous = latest.get(record.record_id);
            if (!previous || record.revision > previous.revision) {
              latest.set(record.record_id, record);
            }
          }
        } finally {
          lines.close();
          input.destroy();
        }
        this.#recordsCache.set(type, loaded);
        this.#latestRecordsCache.set(type, latest);
        return loaded;
      })();
      this.#recordLoadPromises.set(type, loading);
    }
    try {
      records = await loading;
      return records;
    } finally {
      if (this.#recordLoadPromises.get(type) === loading) {
        this.#recordLoadPromises.delete(type);
      }
    }
  }

  clearRecordCaches() {
    if (
      this.#recordLoadPromises.size > 0 ||
      this.#latestRecordLoadPromises.size > 0 ||
      this.#scanChains.size > 0
    ) {
      return false;
    }
    this.#recordsCache.clear();
    this.#latestRecordsCache.clear();
    this.#targetedRecordsCache.clear();
    this.#latestTargetedRecordsCache.clear();
    this.#negativeRefScanSizes.clear();
    return true;
  }

  async all(type, { latestOnly = true } = {}) {
    if (latestOnly) {
      const latest = await this.#loadLatestRecordsMap(type);
      return [...latest.values()];
    }
    const records = await this.#loadRecords(type);
    return [...records];
  }

  async allByRefs(type, refs) {
    this.recordPath(type);
    if (!Array.isArray(refs)) throw new TypeError("Record refs must be an array");
    const keys = refs.map((ref) => {
      if (
        typeof ref?.record_id !== "string" ||
        !Number.isInteger(ref?.revision) ||
        ref.revision < 1
      ) {
        throw new TypeError("Record refs require record_id and a positive revision");
      }
      return exactRecordKey(ref);
    });
    const fullyLoaded = this.#recordsCache.get(type);
    if (fullyLoaded) {
      const recordsByRef = new Map(
        fullyLoaded.map((record) => [exactRecordKey(record), record]),
      );
      return keys.map((key) => recordsByRef.get(key)).filter(Boolean);
    }
    return this.#withTypeScan(type, async () => {
      const cache = this.#targetedCache(type);
      const negativeScans = this.#negativeScanCache(type);
      const fileSizeBefore = await this.#recordFileSize(type);
      const unresolved = new Set(keys.filter((key) =>
        !cache.has(key) && negativeScans.get(key) !== fileSizeBefore
      ));
      const found = new Map(
        keys.filter((key) => cache.has(key)).map((key) => [key, cache.get(key)]),
      );
      if (unresolved.size > 0) {
        await this.#scanFile(type, (record) => {
          const key = exactRecordKey(record);
          if (unresolved.has(key)) found.set(key, record);
        });
        const fileSizeAfter = await this.#recordFileSize(type);
        for (const [key, record] of found) this.#cacheTargetedRecord(type, record);
        if (fileSizeAfter === fileSizeBefore) {
          for (const key of unresolved) {
            if (!found.has(key)) negativeScans.set(key, fileSizeAfter);
          }
          while (negativeScans.size > TARGETED_RECORD_CACHE_LIMIT) {
            negativeScans.delete(negativeScans.keys().next().value);
          }
        }
      }
      return keys.map((key) => found.get(key) ?? cache.get(key)).filter(Boolean);
    });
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
      if (!CANONICAL_RECORD_TYPES.includes(record.record_type)) {
        throw new TypeError(`Unsupported canonical record type: ${record.record_type}`);
      }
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
    const operation = async () => this.#withTypeScan(type, async () => {
      const existingLatest = new Map();
      const latestLoaded = this.#latestRecordsCache.get(type);
      const fullyLoaded = this.#recordsCache.get(type);
      if (latestLoaded) {
        for (const id of ids) {
          const record = latestLoaded.get(id);
          if (record) existingLatest.set(id, record);
        }
      } else if (fullyLoaded) {
        for (const record of fullyLoaded) {
          if (!ids.has(record.record_id)) continue;
          const previous = existingLatest.get(record.record_id);
          if (!previous || record.revision > previous.revision) {
            existingLatest.set(record.record_id, record);
          }
        }
      } else {
        const fileSizeBefore = await this.#recordFileSize(type);
        const latestCache = this.#latestTargetedCache(type);
        for (const id of ids) {
          const cached = latestCache.get(id);
          if (cached?.fileSize === fileSizeBefore) {
            existingLatest.set(id, cached.record);
          }
        }
        if (existingLatest.size < ids.size) {
          existingLatest.clear();
          await this.#scanFile(type, (record) => {
            if (!ids.has(record.record_id)) return;
            const previous = existingLatest.get(record.record_id);
            if (!previous || record.revision > previous.revision) {
              existingLatest.set(record.record_id, record);
            }
          });
          if (await this.#recordFileSize(type) !== fileSizeBefore) {
            throw new Error(
              `${type}.jsonl changed during deterministic artifact scan`,
            );
          }
        }
      }
      const additions = records.filter((record) => !existingLatest.has(record.record_id));
      if (additions.length > 0) {
        await fs.mkdir(this.recordsDir, { recursive: true });
        await fs.appendFile(
          this.recordPath(type),
          additions.map((record) => `${JSON.stringify(record)}\n`).join(""),
          "utf8",
        );
        if (fullyLoaded) fullyLoaded.push(...additions);
        if (latestLoaded) {
          for (const record of additions) latestLoaded.set(record.record_id, record);
        }
        for (const record of additions) this.#cacheTargetedRecord(type, record);
      }
      if (!fullyLoaded) {
        const finalFileSize = await this.#recordFileSize(type);
        for (const record of records) {
          this.#cacheLatestTargetedRecord(
            type,
            existingLatest.get(record.record_id) ?? record,
            finalFileSize,
          );
        }
      }
      return records.map((record) => {
        const existing = existingLatest.get(record.record_id);
        return {
          inserted: !existing,
          record: existing ?? record,
        };
      });
    });
    this.#appendChain = this.#appendChain.then(operation, operation);
    return this.#appendChain;
  }

  async append(record) {
    this.#assertWritable("append");
    const operation = async () => {
      assertCanonicalRecord(record);
      const type = record.record_type;
      if (!CANONICAL_RECORD_TYPES.includes(type)) {
        throw new TypeError(`Unsupported canonical record type: ${type}`);
      }
      const latestMap = await this.#loadLatestRecordsMap(type);
      const currentLatest = latestMap.get(record.record_id) ?? null;
      if (currentLatest) {
        if (record.revision <= currentLatest.revision) {
          let exact = null;
          if (record.revision === currentLatest.revision) {
            exact = currentLatest;
          } else {
            const fullyLoaded = this.#recordsCache.get(type);
            if (fullyLoaded) {
              exact = fullyLoaded.find(
                (item) => item.record_id === record.record_id && item.revision === record.revision,
              ) ?? null;
            } else {
              await this.#withTypeScan(type, async () => {
                await this.#scanFile(type, (item) => {
                  if (item.record_id === record.record_id && item.revision === record.revision) {
                    exact = item;
                  }
                });
              });
            }
          }
          if (exact) {
            if (JSON.stringify(exact) !== JSON.stringify(record)) {
              throw new Error(`Conflicting immutable revision ${record.record_id}@${record.revision}`);
            }
            return { inserted: false, record: exact };
          }
          if (record.revision === 1) {
            throw new Error(`Record ${record.record_id} already exists`);
          }
          throw new Error(`Revision ${record.record_id}@${record.revision} is not consecutive`);
        }
        if (record.revision !== currentLatest.revision + 1) {
          throw new Error(`Revision ${record.record_id}@${record.revision} is not consecutive`);
        }
        const supersedes = record.supersedes;
        if (
          supersedes?.record_id !== currentLatest.record_id ||
          supersedes?.revision !== currentLatest.revision
        ) {
          throw new Error(`Revision ${record.record_id}@${record.revision} must supersede the exact prior revision`);
        }
      } else if (record.revision > 1) {
        throw new Error(`Revision ${record.record_id}@${record.revision} is not consecutive`);
      }
      await fs.mkdir(this.recordsDir, { recursive: true });
      await fs.appendFile(this.recordPath(type), `${JSON.stringify(record)}\n`, "utf8");
      latestMap.set(record.record_id, record);
      const fullyLoaded = this.#recordsCache.get(type);
      if (fullyLoaded) fullyLoaded.push(record);
      this.#cacheTargetedRecord(type, record);
      return { inserted: true, record };
    };
    this.#appendChain = this.#appendChain.then(operation, operation);
    return this.#appendChain;
  }

  async appendMany(records) {
    const results = [];
    for (const record of records) results.push(await this.append(record));
    return results;
  }

  async writeBlob(namespace, id, payload) {
    this.#assertWritable("writeBlob");
    const safeNamespace = String(namespace).replace(/[^a-zA-Z0-9_-]/g, "_");
    const safeId = sha256(String(id));
    const directory = path.join(this.blobsDir, safeNamespace);
    await fs.mkdir(directory, { recursive: true });
    const filePath = path.join(directory, `${safeId}.json`);
    const serialized = `${JSON.stringify(payload)}\n`;
    try {
      await fs.writeFile(filePath, serialized, { encoding: "utf8", flag: "wx" });
    } catch (error) {
      if (error.code !== "EEXIST") throw error;
      let existing;
      try {
        existing = await fs.readFile(filePath, "utf8");
      } catch (readError) {
        throw new Error(`Existing immutable blob cannot be verified: ${readError.message}`);
      }
      let existingPayload;
      try {
        existingPayload = JSON.parse(existing);
      } catch (parseError) {
        throw new Error(`Existing immutable blob cannot be parsed: ${parseError.message}`);
      }
      if (
        sha256(stableStringify(existingPayload)) !==
        sha256(stableStringify(payload))
      ) {
        throw new Error(
          `Immutable blob collision or corruption at blob://${safeNamespace}/${safeId}.json`,
        );
      }
    }
    return `blob://${safeNamespace}/${safeId}.json`;
  }

  async readBlob(reference) {
    const match = String(reference).match(/^blob:\/\/([a-zA-Z0-9_-]+)\/([a-f0-9]{64}\.json)$/);
    if (!match) throw new TypeError(`Invalid blob reference: ${reference}`);
    return JSON.parse(await fs.readFile(path.join(this.blobsDir, match[1], match[2]), "utf8"));
  }

  async allAudit(type) {
    const filePath = this.auditPath(type);
    const opened = await this.#openReadStreamRange(filePath);
    if (!opened || opened.empty) return [];
    const loaded = [];
    const input = opened.stream;
    const lines = createInterface({ input, crlfDelay: Infinity });
    let lineNumber = 0;
    try {
      for await (const line of lines) {
        lineNumber += 1;
        if (!line) continue;
        try {
          loaded.push(JSON.parse(line));
        } catch (error) {
          throw new Error(`${type}.jsonl:${lineNumber}: ${error.message}`);
        }
      }
    } finally {
      lines.close();
      input.destroy();
    }
    return loaded;
  }

  async appendAudit(type, event) {
    this.#assertWritable("appendAudit");
    const operation = async () => {
      const events = await this.allAudit(type);
      const identity = event.assertion_id ?? event.event_id;
      if (!identity || !Number.isInteger(event.revision) || event.revision < 1) {
        throw new TypeError("Audit event requires an assertion_id/event_id and positive revision");
      }
      const exact = events.find((item) =>
        (item.assertion_id ?? item.event_id) === identity &&
        item.revision === event.revision
      );
      if (exact) {
        if (JSON.stringify(exact) !== JSON.stringify(event)) {
          throw new Error(`Conflicting immutable audit revision ${identity}@${event.revision}`);
        }
        return { inserted: false, event: exact };
      }
      const previous = events
        .filter((item) => (item.assertion_id ?? item.event_id) === identity)
        .sort((left, right) => left.revision - right.revision)
        .at(-1);
      if (event.revision === 1 && previous) {
        throw new Error(`Audit event ${identity} already exists`);
      }
      if (event.revision > 1) {
        if (!previous || previous.revision !== event.revision - 1) {
          throw new Error(`Audit revision ${identity}@${event.revision} is not consecutive`);
        }
        if (
          event.supersedes?.assertion_id !== identity ||
          event.supersedes?.revision !== previous.revision
        ) {
          throw new Error(`Audit revision ${identity}@${event.revision} must supersede the exact prior revision`);
        }
      }
      await fs.mkdir(this.auditDir, { recursive: true });
      await fs.appendFile(this.auditPath(type), `${JSON.stringify(event)}\n`, "utf8");
      return { inserted: true, event };
    };
    this.#appendChain = this.#appendChain.then(operation, operation);
    return this.#appendChain;
  }

  async readState(name, fallback = {}) {
    try {
      return JSON.parse(await fs.readFile(path.join(this.stateDir, `${name}.json`), "utf8"));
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
      return JSON.parse(await fs.readFile(this.publishedPath(normalized), "utf8"));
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
      throw new TypeError("Model artifact_hash must be a lowercase SHA-256 digest");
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
      throw new TypeError("Active bundle pointer requires a lowercase SHA-256 artifact_hash");
    }
    await this.#writeJsonAtomically(this.activeBundlePointerPath(), pointer);
  }

  async writeVersionedBundle(artifactHash, {
    manifest = null,
    model,
    evaluationSummary = null,
    calibrationProfiles = null,
  }) {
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
      await this.#writeJsonAtomically(path.join(bundleDir, "manifest.json"), manifest);
    }
    return bundleDir;
  }

  async readVersionedBundleFile(artifactHash, fileName, fallback = null) {
    const bundleDir = this.modelBundleDir(artifactHash);
    try {
      return JSON.parse(await fs.readFile(path.join(bundleDir, fileName), "utf8"));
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
      const existingPointer = await this.readActiveBundlePointer().catch(() => null);
      if (existingPointer && existingPointer.artifact_hash !== model?.artifact_hash) {
        await fs.rm(this.activeBundlePointerPath(), { force: true });
      }
    }
  }

  async writeModelArtifact(artifactHash, model) {
    this.#assertWritable("writeModelArtifact");
    if (!/^[a-f0-9]{64}$/.test(String(artifactHash))) {
      throw new TypeError("Model artifact_hash must be a lowercase SHA-256 digest");
    }
    const immutableArtifact = immutableModelPayload(model);
    if (sha256(stableStringify(immutableArtifact)) !== artifactHash) {
      throw new Error("Model artifact hash does not match the immutable fitted artifact");
    }
    await fs.mkdir(this.modelArtifactsDir, { recursive: true });
    const artifactRecord = {
      ...immutableArtifact,
      artifact_hash: artifactHash,
    };
    const artifactPath = path.join(this.modelArtifactsDir, `${artifactHash}.json`);
    const serialized = `${JSON.stringify(artifactRecord, null, 2)}\n`;
    try {
      await fs.writeFile(artifactPath, serialized, { encoding: "utf8", flag: "wx" });
    } catch (error) {
      if (error.code !== "EEXIST") throw error;
      const existingParsed = JSON.parse(await fs.readFile(artifactPath, "utf8"));
      if (stableStringify(existingParsed) !== stableStringify(artifactRecord)) {
        throw new Error(`Conflicting immutable model artifact ${artifactHash}`);
      }
    }
    return artifactPath;
  }

  async readModel(name = "active-model", { invalidAsNull = false } = {}) {
    try {
      return assertStoredModelArtifact(
        JSON.parse(await fs.readFile(path.join(this.modelsDir, `${name}.json`), "utf8")),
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
        throw new TypeError("Model artifact_hash must be a lowercase SHA-256 digest");
      }
      const immutableArtifact = immutableModelPayload(model);
      if (sha256(stableStringify(immutableArtifact)) !== model.artifact_hash) {
        throw new Error("Model artifact hash does not match the immutable fitted artifact");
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
        await fs.writeFile(artifactPath, serialized, { encoding: "utf8", flag: "wx" });
      } catch (error) {
        if (error.code !== "EEXIST") throw error;
        const existingParsed = JSON.parse(await fs.readFile(artifactPath, "utf8"));
        if (stableStringify(existingParsed) !== stableStringify(artifactRecord)) {
          throw new Error(`Conflicting immutable model artifact ${model.artifact_hash}`);
        }
      }
    }
    await this.#writeJsonAtomically(path.join(this.modelsDir, `${name}.json`), model);
  }

  async readModelArtifact(artifactHash) {
    if (!/^[a-f0-9]{64}$/.test(String(artifactHash))) {
      throw new TypeError("Model artifact hash must be a lowercase SHA-256 digest");
    }
    try {
      const artifact = assertStoredModelArtifact(
        JSON.parse(
          await fs.readFile(path.join(this.modelArtifactsDir, `${artifactHash}.json`), "utf8"),
        ),
      );
      if (artifact.artifact_hash !== artifactHash) {
        throw new Error("Stored model artifact path does not match its artifact_hash");
      }
      return artifact;
    } catch (error) {
      if (error.code === "ENOENT") return null;
      throw error;
    }
  }
}
