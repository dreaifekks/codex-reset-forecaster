import fs from "node:fs/promises";
import path from "node:path";
import { promisify } from "node:util";
import zlib from "node:zlib";

const gzipAsync = promisify(zlib.gzip);
const gunzipAsync = promisify(zlib.gunzip);

const BLOCK_SIZE = 512;
const END_OF_ARCHIVE_ZEROS = Buffer.alloc(BLOCK_SIZE * 2);
const DEFAULT_MAX_FILES = 100_000;
const DEFAULT_MAX_TOTAL_BYTES = 1024 * 1024 * 1024; // 1 GiB safety cap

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
    // Base-256 big-endian unsigned integer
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
  // Find a '/' split where prefix <= 155 and name <= 100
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

function buildEntryChunks({ entryPath, typeflag, mode, mtime, content = null }) {
  const chunks = [];
  const data = content ?? Buffer.alloc(0);
  const split = splitUstarPath(entryPath);
  const needsPaxPath = split === null;
  const needsPaxSize = data.length >= 0o77777777777;

  if (needsPaxPath || needsPaxSize) {
    const paxParts = [];
    if (needsPaxPath) paxParts.push(encodePaxRecord("path", entryPath));
    if (needsPaxSize) paxParts.push(encodePaxRecord("size", String(data.length)));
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
    if (paxPad > 0) chunks.push(Buffer.alloc(paxPad));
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
      size: data.length,
      mtime,
      typeflag,
    }),
  );
  if (data.length > 0) {
    chunks.push(data);
    const dataPad = padBlockSize(data.length);
    if (dataPad > 0) chunks.push(Buffer.alloc(dataPad));
  }
  return chunks;
}

function isAllZeroBlock(buffer, offset) {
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
 * Packs a directory into a POSIX USTAR/PAX .tar.gz buffer using Node built-ins only.
 * Compatible with Python 3.8+ `tarfile.open(..., "r:gz")`.
 */
export async function packDirectoryToTarGz(
  sourceDir,
  {
    filter = null,
    compressionLevel = 6,
  } = {},
) {
  const absSource = path.resolve(sourceDir);
  const chunks = [];

  async function walk(currentDir, relPrefix) {
    const entries = await fs.readdir(currentDir, { withFileTypes: true });
    entries.sort((left, right) => left.name.localeCompare(right.name));

    for (const entry of entries) {
      const relPath = relPrefix ? `${relPrefix}/${entry.name}` : entry.name;
      const fullPath = path.join(currentDir, entry.name);
      if (filter && !filter(relPath, entry)) continue;

      if (entry.isDirectory()) {
        const stats = await fs.stat(fullPath).catch((error) => {
          if (error.code === "ENOENT") return null;
          throw error;
        });
        if (!stats) continue;
        chunks.push(
          ...buildEntryChunks({
            entryPath: `${relPath}/`,
            typeflag: "5",
            mode: 0o755,
            mtime: Math.floor(stats.mtimeMs / 1000),
          }),
        );
        await walk(fullPath, relPath);
      } else if (entry.isFile()) {
        let content;
        let stats;
        try {
          [content, stats] = await Promise.all([
            fs.readFile(fullPath),
            fs.stat(fullPath),
          ]);
        } catch (error) {
          if (error.code === "ENOENT") continue;
          throw error;
        }
        chunks.push(
          ...buildEntryChunks({
            entryPath: relPath,
            typeflag: "0",
            mode: (stats.mode & 0o777) || 0o644,
            mtime: Math.floor(stats.mtimeMs / 1000),
            content,
          }),
        );
      }
      // Symlinks, sockets, and special files are deliberately omitted.
    }
  }

  await walk(absSource, "");
  chunks.push(END_OF_ARCHIVE_ZEROS);
  const tarBuffer = Buffer.concat(chunks);
  return gzipAsync(tarBuffer, { level: compressionLevel });
}

/**
 * Unpacks a USTAR / PAX (POSIX.1-2001, incl. Python tarfile) .tar.gz buffer
 * into `targetDir`. Rejects path traversal, absolute paths, symlinks, hardlinks,
 * and special device entries.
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
  const tarBuffer = await gunzipAsync(Buffer.from(gzipBuffer));
  if (tarBuffer.length < BLOCK_SIZE) {
    throw new Error("Truncated or empty tar archive");
  }

  await fs.mkdir(absTarget, { recursive: true });

  let offset = 0;
  let globalPax = {};
  let nextPax = null;
  let nextGnuLongName = null;
  let fileCount = 0;
  let dirCount = 0;
  let totalBytes = 0;
  const extractedPaths = [];

  while (offset + BLOCK_SIZE <= tarBuffer.length) {
    if (isAllZeroBlock(tarBuffer, offset)) {
      offset += BLOCK_SIZE;
      continue;
    }

    const header = tarBuffer.subarray(offset, offset + BLOCK_SIZE);
    offset += BLOCK_SIZE;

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

    const paddedSize = Math.ceil(rawSize / BLOCK_SIZE) * BLOCK_SIZE;
    if (offset + paddedSize > tarBuffer.length) {
      throw new Error("Truncated tar archive payload");
    }
    const payload = tarBuffer.subarray(offset, offset + rawSize);
    offset += paddedSize;

    if (typeflag === "x") {
      nextPax = parsePaxRecords(payload);
      continue;
    }
    if (typeflag === "g") {
      globalPax = { ...globalPax, ...parsePaxRecords(payload) };
      continue;
    }
    if (typeflag === "L") {
      const end = payload.indexOf(0);
      nextGnuLongName = (end === -1 ? payload : payload.subarray(0, end)).toString("utf8");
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
      if (typeflag === "5") continue;
      throw new Error(`Tar archive contains invalid file path: '${rawPath}'`);
    }

    const destPath = path.resolve(absTarget, safeRel);
    if (destPath !== absTarget && !destPath.startsWith(`${absTarget}${path.sep}`)) {
      throw new Error(`Tar archive entry escapes target directory: '${rawPath}'`);
    }

    if (typeflag === "5") {
      await fs.mkdir(destPath, { recursive: true });
      dirCount += 1;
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
    const fileMode = rawMode > 0 ? ((rawMode & 0o666) | 0o600) : 0o644;
    await fs.mkdir(path.dirname(destPath), { recursive: true });
    await fs.writeFile(destPath, payload, { mode: fileMode });
    await fs.chmod(destPath, fileMode).catch(() => {});
    extractedPaths.push(safeRel);
  }

  return {
    files: fileCount,
    directories: dirCount,
    bytes: totalBytes,
    paths: extractedPaths,
  };
}
