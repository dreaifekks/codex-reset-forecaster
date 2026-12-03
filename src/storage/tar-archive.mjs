import { once } from "node:events";
import fs from "node:fs/promises";
import path from "node:path";
import { Readable } from "node:stream";
import zlib from "node:zlib";

const BLOCK_SIZE = 512;
const ZERO_BLOCK = Buffer.alloc(BLOCK_SIZE);
const END_OF_ARCHIVE_ZEROS = Buffer.alloc(BLOCK_SIZE * 2);
const READ_CHUNK_BYTES = 64 * 1024;
const MAX_META_PAYLOAD_BYTES = 1024 * 1024; // 1 MiB cap for PAX/GNU long-name headers

export const DEFAULT_MAX_FILES = 250_000;
export const DEFAULT_MAX_TOTAL_BYTES = 4 * 1024 * 1024 * 1024; // 4 GiB

function isAscii(text) {
  for (let i = 0; i < text.length; i += 1) {
    if (text.charCodeAt(i) > 0x7f) return false;
  }
  return true;
}

function writeOctal(buffer, offset, length, value) {
  const numeric = Math.max(0, Math.floor(Number(value) || 0));
  const oct = numeric.toString(8);
  const digits = length - 1;
  if (oct.length > digits) {
    // Base-256 big-endian encoding with high bit set (POSIX/GNU extension)
    buffer[offset] = 0x80;
    let remaining = BigInt(numeric);
    for (let i = length - 1; i >= 1; i -= 1) {
      buffer[offset + i] = Number(remaining & 0xffn);
      remaining >>= 8n;
    }
    return;
  }
  const padded = oct.padStart(digits, "0");
  buffer.write(padded, offset, digits, "ascii");
  buffer[offset + digits] = 0;
}

function parseOctalOrBase256(buffer, offset, length) {
  const first = buffer[offset];
  if (first & 0x80) {
    let value = BigInt(first & 0x7f);
    for (let i = 1; i < length; i += 1) {
      value = (value << 8n) | BigInt(buffer[offset + i]);
    }
    const asNumber = Number(value);
    if (!Number.isSafeInteger(asNumber) || asNumber < 0) {
      throw new Error("Tar header integer exceeds safe range");
    }
    return asNumber;
  }
  const raw = readNullTerminated(buffer, offset, length).trim();
  if (!raw) return 0;
  if (!/^[0-7]+$/.test(raw)) {
    throw new Error(`Invalid octal tar header field: ${raw}`);
  }
  return Number.parseInt(raw, 8);
}

function readNullTerminated(buffer, offset, length) {
  let end = offset;
  const max = offset + length;
  while (end < max && buffer[end] !== 0) {
    end += 1;
  }
  return buffer.subarray(offset, end).toString("utf8");
}

function computeHeaderChecksums(header) {
  let unsignedSum = 0;
  let signedSum = 0;
  for (let i = 0; i < BLOCK_SIZE; i += 1) {
    const byte = i >= 148 && i < 156 ? 0x20 : header[i];
    unsignedSum += byte;
    signedSum += byte > 127 ? byte - 256 : byte;
  }
  return { unsignedSum, signedSum };
}

function finalizeHeader(header) {
  header.fill(0x20, 148, 156);
  const { unsignedSum } = computeHeaderChecksums(header);
  const oct = unsignedSum.toString(8).padStart(6, "0");
  header.write(oct, 148, 6, "ascii");
  header[154] = 0;
  header[155] = 0x20;
  return header;
}

function encodePaxRecord(keyword, value) {
  const suffix = Buffer.from(` ${keyword}=${value}\n`, "utf8");
  let total = suffix.length + 1;
  while (true) {
    const lenPrefix = Buffer.from(String(total), "ascii");
    const candidate = lenPrefix.length + suffix.length;
    if (candidate === total) {
      return Buffer.concat([lenPrefix, suffix]);
    }
    total = candidate;
  }
}

function parsePaxRecords(buf) {
  const records = {};
  let offset = 0;
  while (offset < buf.length) {
    const spaceIdx = buf.indexOf(0x20, offset);
    if (spaceIdx === -1) break;
    const lenStr = buf.subarray(offset, spaceIdx).toString("ascii");
    if (!/^\d+$/.test(lenStr)) {
      throw new Error("Malformed PAX header record length");
    }
    const len = Number.parseInt(lenStr, 10);
    if (!Number.isInteger(len) || len <= 0 || offset + len > buf.length) {
      throw new Error("Invalid PAX header record length");
    }
    const recordEnd = offset + len;
    const lineEnd = buf[recordEnd - 1] === 0x0a ? recordEnd - 1 : recordEnd;
    const eqIdx = buf.indexOf(0x3d, spaceIdx + 1);
    if (eqIdx !== -1 && eqIdx < lineEnd) {
      const key = buf.subarray(spaceIdx + 1, eqIdx).toString("utf8");
      const val = buf.subarray(eqIdx + 1, lineEnd).toString("utf8");
      records[key] = val;
    }
    offset = recordEnd;
  }
  return records;
}

function splitUstarPath(entryPath) {
  if (!isAscii(entryPath)) return null;
  if (entryPath.length <= 100) {
    return { prefix: "", name: entryPath };
  }
  if (entryPath.length > 256) return null;
  const maxPrefix = Math.min(155, entryPath.length - 1);
  for (let idx = maxPrefix; idx > 0; idx -= 1) {
    if (entryPath[idx] !== "/") continue;
    const prefix = entryPath.slice(0, idx);
    const name = entryPath.slice(idx + 1);
    if (prefix.length <= 155 && name.length > 0 && name.length <= 100) {
      return { prefix, name };
    }
  }
  return null;
}

function buildHeaderBlock({ name, prefix = "", mode, size, mtime, typeflag }) {
  const header = Buffer.alloc(BLOCK_SIZE);
  header.write(name, 0, 100, "utf8");
  writeOctal(header, 100, 8, mode);
  writeOctal(header, 108, 8, 0);
  writeOctal(header, 116, 8, 0);
  writeOctal(header, 124, 12, size);
  writeOctal(header, 136, 12, mtime);
  header[156] = typeflag.charCodeAt(0);
  header.write("ustar", 257, 5, "ascii");
  header[262] = 0;
  header.write("00", 263, 2, "ascii");
  if (prefix) {
    header.write(prefix, 345, 155, "utf8");
  }
  return finalizeHeader(header);
}

function padBlockSize(byteLength) {
  const remainder = byteLength % BLOCK_SIZE;
  return remainder === 0 ? 0 : BLOCK_SIZE - remainder;
}

function buildHeaderChunks({ entryPath, typeflag, mode, mtime, size }) {
  const chunks = [];
  const split = splitUstarPath(entryPath);
  const needsPaxPath = split === null;
  const needsPaxSize = size >= 0o77777777777;

  if (needsPaxPath || needsPaxSize) {
    const paxParts = [];
    if (needsPaxPath) paxParts.push(encodePaxRecord("path", entryPath));
    if (needsPaxSize) paxParts.push(encodePaxRecord("size", String(size)));
    const paxPayload = Buffer.concat(paxParts);
    const fallbackName = `PaxHeader/${path.posix.basename(entryPath).slice(0, 80)}`;
    chunks.push(
      buildHeaderBlock({
        name: fallbackName,
        mode: 0o644,
        size: paxPayload.length,
        mtime,
        typeflag: "x",
      }),
    );
    chunks.push(paxPayload);
    const paxPad = padBlockSize(paxPayload.length);
    if (paxPad > 0) chunks.push(ZERO_BLOCK.subarray(0, paxPad));
  }

  const ustarName = split
    ? split.name
    : entryPath.replace(/[^\x20-\x7e]/g, "_").slice(0, 99);
  const ustarPrefix = split ? split.prefix : "";
  chunks.push(
    buildHeaderBlock({
      name: ustarName,
      prefix: ustarPrefix,
      mode,
      size,
      mtime,
      typeflag,
    }),
  );
  return chunks;
}

function isAllZeroBlock(buffer, offset = 0) {
  const end = offset + BLOCK_SIZE;
  for (let i = offset; i < end; i += 1) {
    if (buffer[i] !== 0) return false;
  }
  return true;
}

export function sanitizeArchiveEntryPath(rawPath) {
  if (typeof rawPath !== "string" || rawPath.length === 0) {
    throw new Error("Tar archive contains an empty entry path");
  }
  if (rawPath.includes("\0")) {
    throw new Error("Tar archive entry path contains NUL byte");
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

/**
 * Streaming POSIX USTAR/PAX .tar.gz packer.
 * Reads files in bounded 64 KiB chunks directly into zlib.createGzip() so
 * peak memory stays bounded by the compressed output rather than 2x raw data.
 */
export function createTarGzPacker({
  compressionLevel = 6,
  maxFiles = DEFAULT_MAX_FILES,
  maxTotalBytes = DEFAULT_MAX_TOTAL_BYTES,
} = {}) {
  const gzip = zlib.createGzip({ level: compressionLevel });
  const compressedChunks = [];
  let streamError = null;
  let finished = false;
  let files = 0;
  let directories = 0;
  let uncompressedBytes = 0;
  const emittedDirs = new Set();
  const readBuffer = Buffer.allocUnsafe(READ_CHUNK_BYTES);

  const endPromise = new Promise((resolve, reject) => {
    gzip.on("data", (chunk) => compressedChunks.push(chunk));
    gzip.on("error", (error) => {
      streamError = error;
      reject(error);
    });
    gzip.on("end", () => resolve());
  });

  async function writeChunk(buf) {
    if (streamError) throw streamError;
    if (!buf || buf.length === 0) return;
    if (!gzip.write(buf)) {
      await once(gzip, "drain");
    }
  }

  async function emitDirHeader(dirArchivePath, mtimeSec) {
    const normalized = sanitizeArchiveEntryPath(dirArchivePath);
    if (!normalized || emittedDirs.has(normalized)) return;
    emittedDirs.add(normalized);
    const headers = buildHeaderChunks({
      entryPath: `${normalized}/`,
      typeflag: "5",
      mode: 0o755,
      mtime: mtimeSec,
      size: 0,
    });
    for (const chunk of headers) {
      await writeChunk(chunk);
    }
    directories += 1;
  }

  async function emitPrefixDirs(prefixPath, mtimeSec) {
    if (!prefixPath) return;
    const segments = prefixPath.split("/");
    let current = "";
    for (const seg of segments) {
      current = current ? `${current}/${seg}` : seg;
      await emitDirHeader(current, mtimeSec);
    }
  }

  async function addFile(fullPath, archivePath) {
    let handle;
    try {
      handle = await fs.open(fullPath, "r");
    } catch (error) {
      if (error.code === "ENOENT") return false;
      throw error;
    }
    try {
      const stats = await handle.stat();
      if (!stats.isFile()) return false;
      const fileSize = stats.size;
      if (files + 1 > maxFiles) {
        throw new Error(`Tar archive exceeds maximum file count (${maxFiles})`);
      }
      if (uncompressedBytes + fileSize > maxTotalBytes) {
        throw new Error(`Tar archive exceeds maximum total bytes (${maxTotalBytes})`);
      }
      const headers = buildHeaderChunks({
        entryPath: archivePath,
        typeflag: "0",
        mode: (stats.mode & 0o777) || 0o644,
        mtime: Math.floor(stats.mtimeMs / 1000),
        size: fileSize,
      });
      for (const chunk of headers) {
        await writeChunk(chunk);
      }

      let offset = 0;
      while (offset < fileSize) {
        const toRead = Math.min(readBuffer.length, fileSize - offset);
        const { bytesRead } = await handle.read(readBuffer, 0, toRead, offset);
        if (bytesRead === 0) {
          throw new Error(`File truncated while packing tar archive: ${archivePath}`);
        }
        // Copy out before the next handle.read reuses readBuffer while gzip holds a reference.
        await writeChunk(Buffer.from(readBuffer.subarray(0, bytesRead)));
        offset += bytesRead;
      }

      const pad = padBlockSize(fileSize);
      if (pad > 0) {
        await writeChunk(ZERO_BLOCK.subarray(0, pad));
      }
      files += 1;
      uncompressedBytes += fileSize;
      return true;
    } finally {
      await handle.close();
    }
  }

  async function addDirectory(
    sourceDir,
    { archivePrefix = "", filter = null, topLevelOrder = null } = {},
  ) {
    if (finished) {
      throw new Error("Tar packer has already finished");
    }
    const startFiles = files;
    const startUncompressedBytes = uncompressedBytes;
    const absSource = path.resolve(sourceDir);
    const normalizedPrefix = archivePrefix
      ? sanitizeArchiveEntryPath(archivePrefix)
      : "";
    const orderRank = Array.isArray(topLevelOrder)
      ? new Map(topLevelOrder.map((name, idx) => [name, idx]))
      : null;

    if (normalizedPrefix) {
      const rootStats = await fs.stat(absSource);
      await emitPrefixDirs(normalizedPrefix, Math.floor(rootStats.mtimeMs / 1000));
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
          const stats = await fs.stat(fullPath).catch((error) => {
            if (error.code === "ENOENT") return null;
            throw error;
          });
          if (!stats) continue;
          await emitDirHeader(archivePath, Math.floor(stats.mtimeMs / 1000));
          await walk(fullPath, relPath);
        } else if (entry.isFile()) {
          await addFile(fullPath, archivePath);
        }
        // Symlinks, sockets, and special files are deliberately omitted.
      }
    }

    await walk(absSource, "");
    return {
      files: files - startFiles,
      uncompressedBytes: uncompressedBytes - startUncompressedBytes,
    };
  }

  async function finish() {
    if (finished) {
      throw new Error("Tar packer finish() already called");
    }
    finished = true;
    await writeChunk(END_OF_ARCHIVE_ZEROS);
    gzip.end();
    await endPromise;
    return {
      buffer: Buffer.concat(compressedChunks),
      files,
      directories,
      uncompressedBytes,
    };
  }

  function abort() {
    if (!finished) {
      finished = true;
      gzip.destroy();
      endPromise.catch(() => {});
    }
  }

  async function addSingleFile(fullPath, archivePath) {
    if (finished) {
      throw new Error("Tar packer has already finished");
    }
    const safeArchivePath = sanitizeArchiveEntryPath(archivePath);
    if (!safeArchivePath) {
      throw new Error(`Invalid tar archive file path: ${archivePath}`);
    }
    const stats = await fs.stat(fullPath).catch((error) => {
      if (error.code === "ENOENT") return null;
      throw error;
    });
    if (!stats || !stats.isFile()) {
      return { files: 0, uncompressedBytes: 0 };
    }
    const parentDir = path.posix.dirname(safeArchivePath);
    if (parentDir && parentDir !== ".") {
      await emitPrefixDirs(parentDir, Math.floor(stats.mtimeMs / 1000));
    }
    const startFiles = files;
    const startBytes = uncompressedBytes;
    await addFile(fullPath, safeArchivePath);
    return {
      files: files - startFiles,
      uncompressedBytes: uncompressedBytes - startBytes,
    };
  }

  return {
    addDirectory,
    addFile: addSingleFile,
    finish,
    abort,
    get stats() {
      return { files, directories, uncompressedBytes };
    },
  };
}

/**
 * Packs a directory into a POSIX USTAR/PAX .tar.gz buffer using streaming gzip.
 * Compatible with Python 3.8+ `tarfile.open(..., "r:gz")`.
 */
export async function packDirectoryToTarGz(
  sourceDir,
  {
    filter = null,
    compressionLevel = 6,
    topLevelOrder = null,
    maxFiles = DEFAULT_MAX_FILES,
    maxTotalBytes = DEFAULT_MAX_TOTAL_BYTES,
  } = {},
) {
  const packer = createTarGzPacker({
    compressionLevel,
    maxFiles,
    maxTotalBytes,
  });
  try {
    await packer.addDirectory(sourceDir, { filter, topLevelOrder });
    const result = await packer.finish();
    return result.buffer;
  } catch (error) {
    packer.abort();
    throw error;
  }
}

class ByteQueue {
  #chunks = [];
  #headOffset = 0;
  #length = 0;

  get length() {
    return this.#length;
  }

  push(chunk) {
    if (!chunk || chunk.length === 0) return;
    this.#chunks.push(chunk);
    this.#length += chunk.length;
  }

  take(byteCount) {
    if (byteCount <= 0) return Buffer.alloc(0);
    if (byteCount > this.#length) {
      throw new RangeError("ByteQueue underflow");
    }
    const first = this.#chunks[0];
    const firstAvail = first.length - this.#headOffset;
    if (byteCount <= firstAvail) {
      const slice = first.subarray(this.#headOffset, this.#headOffset + byteCount);
      this.#headOffset += byteCount;
      this.#length -= byteCount;
      if (this.#headOffset === first.length) {
        this.#chunks.shift();
        this.#headOffset = 0;
      }
      return slice;
    }
    const out = Buffer.allocUnsafe(byteCount);
    let written = 0;
    while (written < byteCount) {
      const head = this.#chunks[0];
      const avail = head.length - this.#headOffset;
      const toCopy = Math.min(avail, byteCount - written);
      head.copy(out, written, this.#headOffset, this.#headOffset + toCopy);
      written += toCopy;
      this.#headOffset += toCopy;
      this.#length -= toCopy;
      if (this.#headOffset === head.length) {
        this.#chunks.shift();
        this.#headOffset = 0;
      }
    }
    return out;
  }

  discard(byteCount) {
    let remaining = Math.min(byteCount, this.#length);
    let discarded = 0;
    while (remaining > 0) {
      const head = this.#chunks[0];
      const avail = head.length - this.#headOffset;
      const step = Math.min(avail, remaining);
      this.#headOffset += step;
      this.#length -= step;
      remaining -= step;
      discarded += step;
      if (this.#headOffset === head.length) {
        this.#chunks.shift();
        this.#headOffset = 0;
      }
    }
    return discarded;
  }
}

/**
 * Streaming USTAR / PAX (POSIX.1-2001, incl. Python tarfile) .tar.gz extractor.
 * Rejects path traversal, absolute paths, symlinks, hardlinks, and special
 * device entries without buffering the full decompressed tar in RAM.
 */
export async function extractTarGzToDirectory(
  gzipBuffer,
  targetDir,
  {
    maxFiles = DEFAULT_MAX_FILES,
    maxTotalBytes = DEFAULT_MAX_TOTAL_BYTES,
  } = {},
) {
  const absTarget = path.resolve(targetDir);
  await fs.mkdir(absTarget, { recursive: true });

  const gunzip = zlib.createGunzip();
  const source = Readable.from([Buffer.from(gzipBuffer)]);
  source.pipe(gunzip);

  const queue = new ByteQueue();
  let state = "header"; // "header" | "meta" | "file" | "skip"
  let blocksRead = 0;
  let globalPax = {};
  let nextPax = null;
  let nextGnuLongName = null;
  let metaType = null;
  let metaSize = 0;
  let metaPad = 0;
  let fileHandle = null;
  let fileDestPath = null;
  let fileMode = 0o644;
  let fileRemaining = 0;
  let skipRemaining = 0;

  let fileCount = 0;
  let dirCount = 0;
  let totalBytes = 0;
  const extractedPaths = [];

  try {
    for await (const chunk of gunzip) {
      queue.push(chunk);

      while (true) {
        if (state === "header") {
          if (queue.length < BLOCK_SIZE) break;
          const header = queue.take(BLOCK_SIZE);
          blocksRead += 1;
          if (isAllZeroBlock(header, 0)) {
            continue;
          }

          const storedChecksum = parseOctalOrBase256(header, 148, 8);
          const { unsignedSum, signedSum } = computeHeaderChecksums(header);
          if (storedChecksum !== unsignedSum && storedChecksum !== signedSum) {
            throw new Error("Tar header checksum mismatch");
          }

          const typeByte = header[156];
          const typeflag = typeByte === 0 ? "0" : String.fromCharCode(typeByte);
          const headerSize = parseOctalOrBase256(header, 124, 12);
          const paxMerged = nextPax ? { ...globalPax, ...nextPax } : globalPax;
          const rawSize = paxMerged.size !== undefined && typeflag !== "x" && typeflag !== "g"
            ? Number.parseInt(paxMerged.size, 10)
            : headerSize;
          if (!Number.isSafeInteger(rawSize) || rawSize < 0) {
            throw new Error("Invalid tar entry size");
          }
          const padLen = padBlockSize(rawSize);

          if (typeflag === "x" || typeflag === "g" || typeflag === "L") {
            if (rawSize > MAX_META_PAYLOAD_BYTES) {
              throw new Error(`Tar metadata header exceeds limit (${MAX_META_PAYLOAD_BYTES} bytes)`);
            }
            metaType = typeflag;
            metaSize = rawSize;
            metaPad = padLen;
            state = "meta";
            continue;
          }

          const ustarName = readNullTerminated(header, 0, 100);
          const ustarPrefix = readNullTerminated(header, 345, 155);
          const fallbackPath = ustarPrefix ? `${ustarPrefix}/${ustarName}` : ustarName;
          const rawPath = nextGnuLongName ?? paxMerged.path ?? fallbackPath;
          nextPax = null;
          nextGnuLongName = null;

          if (typeflag !== "0" && typeflag !== "5") {
            throw new Error(
              `Tar archive contains disallowed entry type '${typeflag}' for '${rawPath}'`,
            );
          }

          const safeRel = sanitizeArchiveEntryPath(rawPath);
          if (!safeRel) {
            if (typeflag === "5") {
              skipRemaining = rawSize + padLen;
              state = skipRemaining > 0 ? "skip" : "header";
              continue;
            }
            throw new Error(`Tar archive contains invalid file path: '${rawPath}'`);
          }

          const destPath = path.resolve(absTarget, safeRel);
          if (destPath !== absTarget && !destPath.startsWith(`${absTarget}${path.sep}`)) {
            throw new Error(`Tar archive entry escapes target directory: '${rawPath}'`);
          }

          if (typeflag === "5") {
            await fs.mkdir(destPath, { recursive: true });
            dirCount += 1;
            skipRemaining = rawSize + padLen;
            state = skipRemaining > 0 ? "skip" : "header";
            continue;
          }

          fileCount += 1;
          if (fileCount > maxFiles) {
            throw new Error(`Tar archive exceeds maximum file count (${maxFiles})`);
          }
          totalBytes += rawSize;
          if (totalBytes > maxTotalBytes) {
            throw new Error(`Tar archive exceeds maximum total bytes (${maxTotalBytes})`);
          }

          const rawMode = parseOctalOrBase256(header, 100, 8);
          fileMode = rawMode > 0 ? ((rawMode & 0o666) | 0o600) : 0o644;
          await fs.mkdir(path.dirname(destPath), { recursive: true });
          fileHandle = await fs.open(destPath, "w", fileMode);
          fileDestPath = destPath;
          extractedPaths.push(safeRel);
          fileRemaining = rawSize;
          skipRemaining = padLen;
          if (fileRemaining === 0) {
            await fileHandle.close();
            fileHandle = null;
            await fs.chmod(fileDestPath, fileMode).catch(() => {});
            fileDestPath = null;
            state = skipRemaining > 0 ? "skip" : "header";
          } else {
            state = "file";
          }
          continue;
        }

        if (state === "meta") {
          const needed = metaSize + metaPad;
          if (queue.length < needed) break;
          const payload = queue.take(metaSize);
          if (metaPad > 0) queue.discard(metaPad);
          if (metaType === "x") {
            nextPax = parsePaxRecords(payload);
          } else if (metaType === "g") {
            globalPax = { ...globalPax, ...parsePaxRecords(payload) };
          } else if (metaType === "L") {
            const end = payload.indexOf(0);
            nextGnuLongName = (end === -1 ? payload : payload.subarray(0, end)).toString("utf8");
          }
          state = "header";
          continue;
        }

        if (state === "file") {
          if (queue.length === 0) break;
          const toWrite = Math.min(fileRemaining, queue.length);
          const slice = queue.take(toWrite);
          let written = 0;
          while (written < slice.length) {
            const res = await fileHandle.write(slice, written, slice.length - written);
            written += res.bytesWritten;
          }
          fileRemaining -= toWrite;
          if (fileRemaining === 0) {
            await fileHandle.close();
            fileHandle = null;
            await fs.chmod(fileDestPath, fileMode).catch(() => {});
            fileDestPath = null;
            state = skipRemaining > 0 ? "skip" : "header";
          }
          continue;
        }

        if (state === "skip") {
          if (queue.length === 0) break;
          const discarded = queue.discard(skipRemaining);
          skipRemaining -= discarded;
          if (skipRemaining === 0) {
            state = "header";
          }
          continue;
        }
      }
    }

    if (blocksRead === 0 || state !== "header" || queue.length > 0) {
      throw new Error("Truncated or empty tar archive");
    }

    return {
      files: fileCount,
      directories: dirCount,
      bytes: totalBytes,
      paths: extractedPaths,
    };
  } catch (error) {
    source.destroy();
    gunzip.destroy();
    throw error;
  } finally {
    if (fileHandle) {
      await fileHandle.close().catch(() => {});
      fileHandle = null;
    }
  }
}
