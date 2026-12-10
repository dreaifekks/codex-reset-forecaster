import fs from "node:fs/promises";
import path from "node:path";

export const OWNED_DATA_TEMP_PREFIXES = Object.freeze([
  ".tmp-tar-",
  ".tmp-s3-sqlite-backup-",
  ".tmp-s3-model-pull-",
  ".s3-restore-staging-",
]);

export const DEFAULT_STALE_TEMP_MAX_AGE_MS = 30 * 60_000;

const IGNORABLE_FS_ERROR_CODES = new Set([
  "ENOENT",
  "ENOTDIR",
  "EACCES",
  "EPERM",
  "EROFS",
]);

export function isOwnedDataTempEntryName(
  name,
  prefixes = OWNED_DATA_TEMP_PREFIXES,
) {
  if (typeof name !== "string" || name.length === 0) return false;
  return prefixes.some(
    (prefix) => name.startsWith(prefix) && name.length > prefix.length,
  );
}

async function latestEntryMtimeMs(fullPath, entryStat) {
  let latest = entryStat.mtimeMs;
  if (!entryStat.isDirectory()) return latest;
  let children;
  try {
    children = await fs.readdir(fullPath);
  } catch {
    return latest;
  }
  for (const child of children) {
    try {
      const childStat = await fs.lstat(path.join(fullPath, child));
      if (childStat.mtimeMs > latest) {
        latest = childStat.mtimeMs;
      }
    } catch {
      // Ignore child entries that vanished concurrently.
    }
  }
  return latest;
}

/**
 * Best-effort cleanup of stale repository-owned temporary directories/files
 * at the top level of `dirPath` (e.g. `.tmp-tar-*`, `.tmp-s3-sqlite-backup-*`,
 * `.tmp-s3-model-pull-*`, `.s3-restore-staging-*`). Intentionally excludes
 * `.s3-restore-rollback-*` so an operator's pre-restore rollback copy is never
 * auto-deleted after a mid-restore crash.
 *
 * Safety boundaries:
 * - Only removes entries matching `prefixes` (never touches business dirs).
 * - Uses `lstat` and skips symlinks / special files.
 * - Uses an mtime age threshold (checking both the entry and immediate children)
 *   so active concurrent operations (e.g. `deploy.sh` `batch s3-backup` or an
 *   in-flight `s3-restore`) are never deleted.
 * - Silently tolerates missing or read-only directories (`ENOENT`/`EROFS`/`EACCES`).
 */
export async function cleanupStaleTempEntries(
  dirPath,
  {
    maxAgeMs = DEFAULT_STALE_TEMP_MAX_AGE_MS,
    nowMs = Date.now(),
    prefixes = OWNED_DATA_TEMP_PREFIXES,
    logger = console,
  } = {},
) {
  const result = { removed: [], skipped: [], errors: [] };
  if (typeof dirPath !== "string" || dirPath.trim().length === 0) {
    return result;
  }
  const absDir = path.resolve(dirPath);
  const effectiveMaxAgeMs =
    Number.isFinite(maxAgeMs) && maxAgeMs >= 0
      ? maxAgeMs
      : DEFAULT_STALE_TEMP_MAX_AGE_MS;
  const effectiveNowMs = Number.isFinite(nowMs) ? nowMs : Date.now();

  let entries;
  try {
    entries = await fs.readdir(absDir, { withFileTypes: true });
  } catch (error) {
    if (IGNORABLE_FS_ERROR_CODES.has(error?.code)) {
      return result;
    }
    logger?.warn?.(`[temp-gc] unable to scan ${absDir}: ${error.message}`);
    result.errors.push({
      name: null,
      code: error?.code ?? null,
      message: error.message,
    });
    return result;
  }

  for (const entry of entries) {
    if (!isOwnedDataTempEntryName(entry.name, prefixes)) continue;
    const fullPath = path.join(absDir, entry.name);
    let stat;
    try {
      stat = await fs.lstat(fullPath);
    } catch (error) {
      if (error?.code === "ENOENT") continue;
      result.errors.push({
        name: entry.name,
        code: error?.code ?? null,
        message: error.message,
      });
      continue;
    }
    if (stat.isSymbolicLink() || (!stat.isDirectory() && !stat.isFile())) {
      result.skipped.push(entry.name);
      continue;
    }
    const latestMtimeMs = await latestEntryMtimeMs(fullPath, stat);
    const ageMs = effectiveNowMs - latestMtimeMs;
    if (ageMs < effectiveMaxAgeMs) {
      result.skipped.push(entry.name);
      continue;
    }
    try {
      await fs.rm(fullPath, { recursive: true, force: true });
      result.removed.push(entry.name);
    } catch (error) {
      if (error?.code === "ENOENT") continue;
      if (IGNORABLE_FS_ERROR_CODES.has(error?.code)) {
        result.skipped.push(entry.name);
        continue;
      }
      result.errors.push({
        name: entry.name,
        code: error?.code ?? null,
        message: error.message,
      });
      logger?.warn?.(
        `[temp-gc] failed to remove stale temp entry ${entry.name} in ${absDir}: ${error.message}`,
      );
    }
  }

  if (result.removed.length > 0) {
    const preview = result.removed.slice(0, 5).join(", ");
    const extra =
      result.removed.length > 5 ? ` (+${result.removed.length - 5} more)` : "";
    logger?.info?.(
      `[temp-gc] removed ${result.removed.length} stale temp ` +
      `entr${result.removed.length === 1 ? "y" : "ies"} in ${absDir}: ${preview}${extra}`,
    );
  }
  return result;
}
