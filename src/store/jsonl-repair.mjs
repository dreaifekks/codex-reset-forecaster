import fs from "node:fs/promises";
import path from "node:path";

const CHUNK_BYTES = 65_536;

function backupTimestamp(now = new Date()) {
  const date = now instanceof Date ? now : new Date(now);
  return date.toISOString().replace(/[:.]/g, "-");
}

async function lastNewlineOffset(handle, fileSize) {
  const buffer = Buffer.allocUnsafe(Math.min(CHUNK_BYTES, fileSize));
  let end = fileSize;
  while (end > 0) {
    const start = Math.max(0, end - buffer.length);
    const length = end - start;
    let offset = 0;
    while (offset < length) {
      const { bytesRead } = await handle.read(
        buffer,
        offset,
        length - offset,
        start + offset,
      );
      if (bytesRead === 0) break;
      offset += bytesRead;
    }
    const newline = buffer.subarray(0, offset).lastIndexOf(0x0a);
    if (newline !== -1) return start + newline;
    end = start;
  }
  return -1;
}

async function readRange(handle, start, length) {
  const buffer = Buffer.allocUnsafe(length);
  let offset = 0;
  while (offset < length) {
    const { bytesRead } = await handle.read(
      buffer,
      offset,
      length - offset,
      start + offset,
    );
    if (bytesRead === 0) break;
    offset += bytesRead;
  }
  return buffer.subarray(0, offset);
}

/**
 * Crash self-healing for append-only JSONL files.
 * Checks if the final byte is 0x0a ('\n'). If not (e.g. partial record or
 * zero-filled tail after sudden power loss), backs up the incomplete trailing
 * bytes to <backupDir>/<filename>.<timestamp>.bak, then ftruncates and fsyncs
 * the file back to the last complete newline boundary.
 */
export async function repairJsonlTail(filePath, {
  backupDir,
  now = () => new Date(),
  logger = console,
} = {}) {
  let stats;
  try {
    stats = await fs.stat(filePath);
  } catch (error) {
    if (error.code === "ENOENT") {
      return {
        repaired: false,
        filePath,
        truncatedBytes: 0,
        validBytes: 0,
        backupPath: null,
      };
    }
    throw error;
  }
  if (!stats.isFile() || stats.size === 0) {
    return {
      repaired: false,
      filePath,
      truncatedBytes: 0,
      validBytes: stats.size,
      backupPath: null,
    };
  }

  const handle = await fs.open(filePath, "r+");
  try {
    const tailByte = Buffer.allocUnsafe(1);
    const { bytesRead } = await handle.read(tailByte, 0, 1, stats.size - 1);
    if (bytesRead === 1 && tailByte[0] === 0x0a) {
      return {
        repaired: false,
        filePath,
        truncatedBytes: 0,
        validBytes: stats.size,
        backupPath: null,
      };
    }

    const lastNewline = await lastNewlineOffset(handle, stats.size);
    const validBytes = lastNewline === -1 ? 0 : lastNewline + 1;
    const truncatedBytes = stats.size - validBytes;
    const corruptTail = await readRange(handle, validBytes, truncatedBytes);

    let backupPath = null;
    if (backupDir) {
      await fs.mkdir(backupDir, { recursive: true });
      const baseName = path.basename(filePath);
      const stamp = backupTimestamp(now());
      backupPath = path.join(backupDir, `${baseName}.${stamp}.bak`);
      let suffix = 1;
      while (true) {
        try {
          await fs.writeFile(backupPath, corruptTail, { flag: "wx", mode: 0o600 });
          break;
        } catch (error) {
          if (error.code !== "EEXIST") throw error;
          backupPath = path.join(backupDir, `${baseName}.${stamp}-${suffix}.bak`);
          suffix += 1;
        }
      }
    }

    await handle.truncate(validBytes);
    await handle.sync();

    logger?.warn?.(
      `[jsonl-repair] Truncated ${truncatedBytes} incomplete trailing byte(s) from ${filePath}` +
      ` (valid prefix ${validBytes} bytes${backupPath ? `, backup: ${backupPath}` : ""})`,
    );

    return {
      repaired: true,
      filePath,
      truncatedBytes,
      validBytes,
      backupPath,
    };
  } finally {
    await handle.close();
  }
}

export async function inspectJsonlTail(filePath) {
  let stats;
  try {
    stats = await fs.stat(filePath);
  } catch (error) {
    if (error.code === "ENOENT") {
      return { exists: false, filePath, size: 0, validBytes: 0, truncatedBytes: 0 };
    }
    throw error;
  }
  if (!stats.isFile() || stats.size === 0) {
    return {
      exists: true,
      filePath,
      size: stats.size,
      validBytes: stats.size,
      truncatedBytes: 0,
    };
  }
  const handle = await fs.open(filePath, "r");
  try {
    const tailByte = Buffer.allocUnsafe(1);
    const { bytesRead } = await handle.read(tailByte, 0, 1, stats.size - 1);
    if (bytesRead === 1 && tailByte[0] === 0x0a) {
      return {
        exists: true,
        filePath,
        size: stats.size,
        validBytes: stats.size,
        truncatedBytes: 0,
      };
    }
    const lastNewline = await lastNewlineOffset(handle, stats.size);
    const validBytes = lastNewline === -1 ? 0 : lastNewline + 1;
    const truncatedBytes = stats.size - validBytes;
    const trailing = await readRange(handle, validBytes, truncatedBytes);
    const trailingText = trailing.toString("utf8").trim();
    if (trailingText.length > 0 && !trailing.includes(0x00)) {
      try {
        JSON.parse(trailingText);
        return {
          exists: true,
          filePath,
          size: stats.size,
          validBytes: stats.size,
          truncatedBytes: 0,
        };
      } catch {
        // Incomplete or corrupt trailing line without newline.
      }
    }
    return {
      exists: true,
      filePath,
      size: stats.size,
      validBytes,
      truncatedBytes,
    };
  } finally {
    await handle.close();
  }
}

export async function repairJsonlDirectory(directory, options = {}) {
  let entries;
  try {
    entries = await fs.readdir(directory, { withFileTypes: true });
  } catch (error) {
    if (error.code === "ENOENT") return [];
    throw error;
  }
  const results = [];
  for (const entry of entries) {
    if (!entry.isFile() || !entry.name.endsWith(".jsonl")) continue;
    const result = await repairJsonlTail(
      path.join(directory, entry.name),
      options,
    );
    if (result.repaired) results.push(result);
  }
  return results;
}
