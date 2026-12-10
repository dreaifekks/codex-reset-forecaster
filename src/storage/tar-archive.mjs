import { execFile } from "node:child_process";
import fs from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { promisify } from "node:util";

const execFileAsync = promisify(execFile);

export const DEFAULT_MAX_FILES = 250_000;
export const DEFAULT_MAX_TOTAL_BYTES = 4 * 1024 * 1024 * 1024; // 4 GiB
const TAR_MAX_BUFFER = 64 * 1024 * 1024;

export function sanitizeArchiveEntryPath(rawPath) {
  if (typeof rawPath !== "string" || rawPath.length === 0) {
    throw new Error("Tar archive contains an empty entry path");
  }
  if (rawPath.includes("\0") || rawPath.includes("\r") || rawPath.includes("\n")) {
    throw new Error("Tar archive entry path contains control character");
  }
  if (rawPath.includes("\\")) {
    throw new Error(`Tar archive entry path contains unsafe backslash: ${rawPath}`);
  }
  if (rawPath.startsWith("/") || /^[a-zA-Z]:/.test(rawPath)) {
    throw new Error(`Tar archive contains disallowed absolute path: ${rawPath}`);
  }
  let cleaned = rawPath;
  while (cleaned.startsWith("./")) {
    cleaned = cleaned.slice(2);
  }
  cleaned = cleaned.replace(/\/+$/, "");
  if (cleaned === "" || cleaned === ".") {
    return "";
  }
  const segments = cleaned.split("/");
  const safeSegments = [];
  for (const segment of segments) {
    if (segment === "" || segment === ".") continue;
    if (segment === "..") {
      throw new Error(`Tar archive contains disallowed path traversal: ${rawPath}`);
    }
    safeSegments.push(segment);
  }
  return safeSegments.join("/");
}

async function runTar(args) {
  const env = { ...process.env };
  const locale = String(env.LC_ALL || env.LC_CTYPE || env.LANG || "").toLowerCase();
  if (!locale.includes("utf")) {
    env.LC_ALL = process.platform === "darwin" ? "en_US.UTF-8" : "C.UTF-8";
  }
  try {
    return await execFileAsync("tar", args, {
      encoding: "utf8",
      maxBuffer: TAR_MAX_BUFFER,
      env,
    });
  } catch (error) {
    const stderr = String(error?.stderr ?? "").trim();
    throw new Error(
      `tar ${args[0]} failed: ${stderr || error.message}`,
      { cause: error },
    );
  }
}

async function makeTempWorkDir(tempParentDir = null) {
  if (tempParentDir) {
    try {
      return await fs.mkdtemp(path.join(path.resolve(tempParentDir), ".tmp-tar-"));
    } catch (error) {
      if (!["EROFS", "EACCES", "EPERM", "ENOENT", "ENOTDIR"].includes(error.code)) {
        throw error;
      }
    }
  }
  return fs.mkdtemp(path.join(os.tmpdir(), "reset-tar-"));
}

/**
 * Stages selected files/directories into a temporary tree in deterministic
 * caller order and invokes system `tar -czf` to produce a .tar.gz buffer.
 */
export function createTarGzPacker({
  maxFiles = DEFAULT_MAX_FILES,
  maxTotalBytes = DEFAULT_MAX_TOTAL_BYTES,
  tempParentDir = null,
} = {}) {
  let workDirPromise = null;
  let cleanupPromise = null;
  let workDirPath = null;
  let stagingDirPath = null;
  let finished = false;
  let files = 0;
  let directories = 0;
  let uncompressedBytes = 0;
  const stagedDirs = new Set();
  const stagedInodes = new Set();
  const orderedDepth1 = [];
  const seenDepth1 = new Set();
  const orderedDepth2 = [];
  const seenDepth2 = new Set();

  function recordMemberOrder(safeArchivePath) {
    const parts = safeArchivePath.split("/");
    const d1 = parts[0];
    if (d1 && !seenDepth1.has(d1)) {
      seenDepth1.add(d1);
      orderedDepth1.push(d1);
    }
    const d2 = parts.length >= 2 ? `${parts[0]}/${parts[1]}` : d1;
    if (d2 && !seenDepth2.has(d2)) {
      seenDepth2.add(d2);
      orderedDepth2.push(d2);
    }
  }

  async function ensureStagingDir() {
    if (!workDirPromise) {
      workDirPromise = (async () => {
        workDirPath = await makeTempWorkDir(tempParentDir);
        stagingDirPath = path.join(workDirPath, "stage");
        await fs.mkdir(stagingDirPath, { recursive: true });
        return stagingDirPath;
      })();
    }
    return workDirPromise;
  }

  async function cleanup() {
    if (!cleanupPromise) {
      cleanupPromise = (async () => {
        if (workDirPromise) {
          await workDirPromise.catch(() => {});
        }
        const dir = workDirPath;
        workDirPath = null;
        stagingDirPath = null;
        if (dir) {
          await fs.rm(dir, { recursive: true, force: true }).catch(() => {});
        }
      })();
    }
    return cleanupPromise;
  }

  async function ensureDir(archiveDirPath) {
    const safeDir = sanitizeArchiveEntryPath(archiveDirPath);
    if (!safeDir || stagedDirs.has(safeDir)) return;
    const staging = await ensureStagingDir();
    const segments = safeDir.split("/");
    let current = "";
    for (const seg of segments) {
      current = current ? `${current}/${seg}` : seg;
      if (!stagedDirs.has(current)) {
        stagedDirs.add(current);
        directories += 1;
      }
    }
    await fs.mkdir(path.join(staging, safeDir), { recursive: true });
  }

  async function stageFile(fullPath, safeArchivePath) {
    let stats;
    try {
      stats = await fs.stat(fullPath);
    } catch (error) {
      if (error.code === "ENOENT") return 0;
      throw error;
    }
    if (!stats.isFile()) return 0;
    if (files + 1 > maxFiles) {
      throw new Error(`Tar archive exceeds maximum file count (${maxFiles})`);
    }
    if (uncompressedBytes + stats.size > maxTotalBytes) {
      throw new Error(`Tar archive exceeds maximum total bytes (${maxTotalBytes})`);
    }
    const staging = await ensureStagingDir();
    const parent = path.posix.dirname(safeArchivePath);
    if (parent && parent !== ".") {
      await ensureDir(parent);
    }
    const destPath = path.join(staging, safeArchivePath);
    const inodeKey = `${stats.dev}:${stats.ino}`;
    const canHardLink =
      /^(?:canonical\/|blobs\/|models\/)/.test(safeArchivePath) &&
      !safeArchivePath.endsWith(".jsonl");
    let linked = false;
    if (canHardLink && !stagedInodes.has(inodeKey)) {
      try {
        await fs.link(fullPath, destPath);
        stagedInodes.add(inodeKey);
        linked = true;
      } catch {
        // Cross-device (EXDEV) or unsupported filesystem: fall back to copyFile.
      }
    }
    if (!linked) {
      await fs.copyFile(fullPath, destPath);
      await fs.chmod(destPath, (stats.mode & 0o777) || 0o644).catch(() => {});
    }
    recordMemberOrder(safeArchivePath);
    files += 1;
    uncompressedBytes += stats.size;
    return 1;
  }

  async function addFile(fullPath, archivePath) {
    if (finished) throw new Error("Tar packer has already finished");
    const safeArchivePath = sanitizeArchiveEntryPath(archivePath);
    if (!safeArchivePath) {
      throw new Error(`Invalid tar archive file path: ${archivePath}`);
    }
    const startBytes = uncompressedBytes;
    const added = await stageFile(fullPath, safeArchivePath);
    return {
      files: added,
      uncompressedBytes: uncompressedBytes - startBytes,
    };
  }

  async function addDirectory(
    sourceDir,
    { archivePrefix = "", filter = null, topLevelOrder = null } = {},
  ) {
    if (finished) throw new Error("Tar packer has already finished");
    const startFiles = files;
    const startBytes = uncompressedBytes;
    const absSource = path.resolve(sourceDir);
    const normalizedPrefix = archivePrefix
      ? sanitizeArchiveEntryPath(archivePrefix)
      : "";
    const orderRank = Array.isArray(topLevelOrder)
      ? new Map(topLevelOrder.map((name, idx) => [name, idx]))
      : null;

    if (normalizedPrefix) {
      await ensureDir(normalizedPrefix);
    }

    async function walk(currentDir, relPrefix) {
      const entries = await fs.readdir(currentDir, { withFileTypes: true });
      if (relPrefix === "" && orderRank) {
        entries.sort((left, right) => {
          const leftRank = orderRank.has(left.name)
            ? orderRank.get(left.name)
            : Number.MAX_SAFE_INTEGER;
          const rightRank = orderRank.has(right.name)
            ? orderRank.get(right.name)
            : Number.MAX_SAFE_INTEGER;
          if (leftRank !== rightRank) return leftRank - rightRank;
          return left.name.localeCompare(right.name);
        });
      } else {
        entries.sort((left, right) => left.name.localeCompare(right.name));
      }

      for (const entry of entries) {
        const relPath = relPrefix ? `${relPrefix}/${entry.name}` : entry.name;
        const fullPath = path.join(currentDir, entry.name);
        if (filter && !filter(relPath, entry)) continue;
        const archivePath = normalizedPrefix
          ? `${normalizedPrefix}/${relPath}`
          : relPath;
        if (entry.isDirectory()) {
          await ensureDir(archivePath);
          await walk(fullPath, relPath);
        } else if (entry.isFile()) {
          await stageFile(fullPath, sanitizeArchiveEntryPath(archivePath));
        }
      }
    }

    await walk(absSource, "");
    return {
      files: files - startFiles,
      uncompressedBytes: uncompressedBytes - startBytes,
    };
  }

  async function buildArchiveFile() {
    const staging = await ensureStagingDir();
    const archivePath = path.join(workDirPath, "archive.tar.gz");
    let tarMembers;
    if (orderedDepth2.length > 0 && orderedDepth2.length <= 500) {
      tarMembers = orderedDepth2;
    } else if (orderedDepth1.length > 0) {
      tarMembers = orderedDepth1;
    } else {
      const topEntries = (await fs.readdir(staging)).sort();
      tarMembers = topEntries.length > 0 ? topEntries : ["."];
    }
    await runTar(["-czf", archivePath, "-C", staging, ...tarMembers]);
    if (stagingDirPath) {
      const toRemove = stagingDirPath;
      stagingDirPath = null;
      await fs.rm(toRemove, { recursive: true, force: true }).catch(() => {});
    }
    const stat = await fs.stat(archivePath);
    return { archivePath, size: stat.size };
  }

  async function finishToFile() {
    if (finished) throw new Error("Tar packer finish() already called");
    finished = true;
    try {
      const { archivePath, size } = await buildArchiveFile();
      return {
        archivePath,
        size,
        files,
        directories,
        uncompressedBytes,
        cleanup,
      };
    } catch (error) {
      await cleanup();
      throw error;
    }
  }

  async function finish() {
    if (finished) throw new Error("Tar packer finish() already called");
    finished = true;
    try {
      const { archivePath } = await buildArchiveFile();
      const buffer = await fs.readFile(archivePath);
      return {
        buffer,
        files,
        directories,
        uncompressedBytes,
      };
    } finally {
      await cleanup();
    }
  }

  function abort() {
    finished = true;
    return cleanup();
  }

  return {
    addDirectory,
    addFile,
    finish,
    finishToFile,
    abort,
    get stats() {
      return { files, directories, uncompressedBytes };
    },
  };
}

export async function packDirectoryToTarGzFile(
  sourceDir,
  {
    filter = null,
    topLevelOrder = null,
    maxFiles = DEFAULT_MAX_FILES,
    maxTotalBytes = DEFAULT_MAX_TOTAL_BYTES,
    tempParentDir = null,
  } = {},
) {
  const packer = createTarGzPacker({ maxFiles, maxTotalBytes, tempParentDir });
  try {
    await packer.addDirectory(sourceDir, { filter, topLevelOrder });
    return await packer.finishToFile();
  } catch (error) {
    await packer.abort();
    throw error;
  }
}

export async function packDirectoryToTarGz(
  sourceDir,
  {
    filter = null,
    topLevelOrder = null,
    maxFiles = DEFAULT_MAX_FILES,
    maxTotalBytes = DEFAULT_MAX_TOTAL_BYTES,
    tempParentDir = null,
  } = {},
) {
  const packer = createTarGzPacker({ maxFiles, maxTotalBytes, tempParentDir });
  try {
    await packer.addDirectory(sourceDir, { filter, topLevelOrder });
    const result = await packer.finish();
    return result.buffer;
  } catch (error) {
    await packer.abort();
    throw error;
  }
}

function parseVerboseSize(line) {
  const tokens = line.trim().split(/\s+/);
  if (tokens.length < 6) return 0;
  // GNU tar: `-rw-r--r-- owner/group 1234 2026-01-01 00:00 name`
  // BSD tar: `-rw-r--r-- 0 owner group 1234 Jan 1 00:00 name`
  const raw = tokens[1].includes("/") ? tokens[2] : tokens[4];
  const size = Number(raw);
  return Number.isFinite(size) && size >= 0 ? size : 0;
}

/**
 * Safely extracts a .tar.gz buffer into `targetDir` using system `tar`.
 * Pre-validates archive entries via `tar -ztf` and `tar -ztvf` to reject
 * path traversal, absolute paths, symlinks, hardlinks, and special files.
 */
export async function extractTarGzToDirectory(
  gzipBuffer,
  targetDir,
  {
    maxFiles = DEFAULT_MAX_FILES,
    maxTotalBytes = DEFAULT_MAX_TOTAL_BYTES,
    tempParentDir = null,
  } = {},
) {
  const absTarget = path.resolve(targetDir);
  const buf = Buffer.from(gzipBuffer);
  if (buf.length === 0) {
    throw new Error("Empty tar.gz archive");
  }

  const workDir = await makeTempWorkDir(tempParentDir);
  const archivePath = path.join(workDir, "archive.tar.gz");
  try {
    await fs.writeFile(archivePath, buf);

    const [{ stdout: listOut }, { stdout: verboseOut }] = await Promise.all([
      runTar(["-ztf", archivePath]),
      runTar(["-ztvf", archivePath]),
    ]);

    const nameLines = listOut.split("\n").filter((line) => line.length > 0);
    const verboseLines = verboseOut.split("\n").filter((line) => line.length > 0);
    if (nameLines.length === 0 || nameLines.length !== verboseLines.length) {
      throw new Error("Empty or malformed tar archive listing");
    }

    let fileCount = 0;
    let dirCount = 0;
    let declaredBytes = 0;
    const extractedPaths = [];

    for (let i = 0; i < nameLines.length; i += 1) {
      const rawName = nameLines[i];
      const vLine = verboseLines[i];
      const typeChar = vLine[0];
      if (typeChar !== "-" && typeChar !== "d") {
        throw new Error(
          `Tar archive contains disallowed entry type '${typeChar}' for '${rawName}'`,
        );
      }
      const safeRel = sanitizeArchiveEntryPath(rawName);
      if (!safeRel) {
        if (typeChar === "d") continue;
        throw new Error(`Tar archive contains invalid file path: '${rawName}'`);
      }
      const destPath = path.resolve(absTarget, safeRel);
      if (destPath !== absTarget && !destPath.startsWith(`${absTarget}${path.sep}`)) {
        throw new Error(`Tar archive entry escapes target directory: '${rawName}'`);
      }
      if (typeChar === "d") {
        dirCount += 1;
        continue;
      }
      fileCount += 1;
      if (fileCount > maxFiles) {
        throw new Error(`Tar archive exceeds maximum file count (${maxFiles})`);
      }
      declaredBytes += parseVerboseSize(vLine);
      if (declaredBytes > maxTotalBytes) {
        throw new Error(`Tar archive exceeds maximum total bytes (${maxTotalBytes})`);
      }
      extractedPaths.push(safeRel);
    }

    await fs.mkdir(absTarget, { recursive: true });
    await runTar(["-xzf", archivePath, "-C", absTarget]);

    // Verify extracted file permissions/sizes and guarantee zero symlinks/special files.
    let actualBytes = 0;
    for (const relPath of extractedPaths) {
      const fullPath = path.join(absTarget, relPath);
      const lstat = await fs.lstat(fullPath);
      if (!lstat.isFile()) {
        throw new Error(`Extracted tar entry is not a regular file: ${relPath}`);
      }
      actualBytes += lstat.size;
      if (actualBytes > maxTotalBytes) {
        throw new Error(`Tar archive exceeds maximum total bytes (${maxTotalBytes})`);
      }
    }

    return {
      files: fileCount,
      directories: dirCount,
      bytes: actualBytes,
      paths: extractedPaths,
    };
  } finally {
    await fs.rm(workDir, { recursive: true, force: true }).catch(() => {});
  }
}
