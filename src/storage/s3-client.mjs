import crypto from "node:crypto";
import fsSync from "node:fs";
import fs from "node:fs/promises";
import path from "node:path";
import { Readable } from "node:stream";

const EMPTY_SHA256 =
  "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";
const DEFAULT_REQUEST_TIMEOUT_MS = 60_000;
const S3_SERVICE = "s3";

export class S3Error extends Error {
  constructor(
    message,
    {
      status = null,
      code = "S3_ERROR",
      key = null,
      transient = false,
      cause = undefined,
    } = {},
  ) {
    super(message, cause !== undefined ? { cause } : undefined);
    this.name = "S3Error";
    this.status = status;
    this.code = code;
    this.key = key;
    this.transient = Boolean(transient);
  }
}

export function encodeRfc3986(value) {
  return encodeURIComponent(String(value)).replace(
    /[!'()*]/g,
    (char) => `%${char.charCodeAt(0).toString(16).toUpperCase()}`,
  );
}

export function normalizeAndValidateS3Prefix(prefix) {
  if (prefix === null || prefix === undefined) return "";
  if (typeof prefix !== "string") {
    throw new S3Error("S3 prefix must be a string", { code: "S3_PREFIX_INVALID" });
  }
  const trimmed = prefix.trim();
  if (!trimmed) return "";
  if (trimmed.includes("\\") || trimmed.includes("\0")) {
    throw new S3Error(`Invalid S3 prefix (contains '\\' or NUL): ${prefix}`, {
      code: "S3_PREFIX_INVALID",
    });
  }
  const stripped = trimmed.replace(/^\/+/, "").replace(/\/+$/, "");
  if (!stripped) return "";
  const segments = stripped.split("/");
  for (const seg of segments) {
    if (seg === "" || seg === "." || seg === "..") {
      throw new S3Error(
        `Invalid S3 prefix (disallowed path segment '${seg}'): ${prefix}`,
        { code: "S3_PREFIX_INVALID" },
      );
    }
  }
  return `${segments.join("/")}/`;
}

export function canonicalUriPath(pathname) {
  const raw = String(pathname || "/");
  const prefixed = raw.startsWith("/") ? raw : `/${raw}`;
  return prefixed
    .split("/")
    .map((segment) => {
      if (!segment) return "";
      let decoded;
      try {
        decoded = decodeURIComponent(segment);
      } catch {
        decoded = segment;
      }
      return encodeRfc3986(decoded);
    })
    .join("/");
}

function canonicalQueryString(searchParams) {
  const pairs = [];
  for (const [key, value] of searchParams.entries()) {
    pairs.push([encodeRfc3986(key), encodeRfc3986(value)]);
  }
  pairs.sort((left, right) => {
    if (left[0] < right[0]) return -1;
    if (left[0] > right[0]) return 1;
    if (left[1] < right[1]) return -1;
    if (left[1] > right[1]) return 1;
    return 0;
  });
  return pairs.map(([k, v]) => `${k}=${v}`).join("&");
}

function sha256Hex(data) {
  return crypto.createHash("sha256").update(data).digest("hex");
}

async function closeReadStream(stream) {
  if (!stream) return;
  if (!stream.destroyed) {
    stream.destroy();
  }
  if (!stream.closed) {
    await new Promise((resolve) => {
      if (stream.closed) return resolve();
      stream.once("close", resolve);
    });
  }
}

export async function hashFileSha256(filePath) {
  if (typeof filePath !== "string" || filePath.trim().length === 0) {
    throw new S3Error("S3 upload filePath must be a non-empty string", {
      code: "S3_UPLOAD_SOURCE_INVALID",
    });
  }
  const absPath = path.resolve(filePath);
  const stats = await fs.stat(absPath);
  if (!stats.isFile()) {
    throw new S3Error(`S3 upload source is not a regular file: ${absPath}`, {
      code: "S3_UPLOAD_SOURCE_INVALID",
    });
  }
  const hash = crypto.createHash("sha256");
  let size = 0;
  const stream = fsSync.createReadStream(absPath);
  try {
    for await (const chunk of stream) {
      hash.update(chunk);
      size += chunk.length;
    }
  } finally {
    await closeReadStream(stream);
  }
  if (size !== stats.size) {
    throw new S3Error(
      `S3 upload source size changed while hashing (${absPath}): expected ${stats.size}, read ${size}`,
      {
        code: "S3_UPLOAD_SOURCE_CHANGED",
        transient: true,
      },
    );
  }
  return {
    filePath: absPath,
    size,
    sha256Hex: hash.digest("hex"),
  };
}

function hmacSha256(key, data) {
  return crypto.createHmac("sha256", key).update(data).digest();
}

function formatAmzDate(date) {
  const d = date instanceof Date ? date : new Date(date);
  if (Number.isNaN(d.getTime())) {
    throw new TypeError("Invalid timestamp for SigV4 signing");
  }
  const iso = d.toISOString(); // YYYY-MM-DDTHH:MM:SS.sssZ
  const dateStamp = `${iso.slice(0, 4)}${iso.slice(5, 7)}${iso.slice(8, 10)}`;
  const timeStamp = `${iso.slice(11, 13)}${iso.slice(14, 16)}${iso.slice(17, 19)}`;
  return {
    dateStamp,
    amzDate: `${dateStamp}T${timeStamp}Z`,
  };
}

function normalizeEtag(raw) {
  if (typeof raw !== "string") return null;
  let trimmed = raw.trim();
  if (!trimmed) return null;
  if (trimmed.startsWith("W/")) trimmed = trimmed.slice(2).trim();
  if (trimmed.startsWith('"') && trimmed.endsWith('"') && trimmed.length >= 2) {
    trimmed = trimmed.slice(1, -1);
  }
  return trimmed || null;
}

function extractUserMetadata(headers) {
  const metadata = {};
  for (const [key, value] of headers.entries()) {
    const lower = key.toLowerCase();
    if (lower.startsWith("x-amz-meta-")) {
      metadata[lower.slice("x-amz-meta-".length)] = value;
    }
  }
  return metadata;
}

function stripOuterQuotes(raw) {
  const value = raw.trim();
  if (
    value.length >= 2 &&
    ((value.startsWith('"') && value.endsWith('"')) ||
      (value.startsWith("'") && value.endsWith("'")))
  ) {
    return value.slice(1, -1);
  }
  return value;
}

function parseCredentialsContent(content, filePath) {
  const trimmed = content.trim();
  if (!trimmed) {
    throw new S3Error(`S3 credentials file is empty: ${filePath}`, {
      code: "S3_CREDENTIALS_EMPTY",
    });
  }
  let accessKeyId = null;
  let secretAccessKey = null;
  let sessionToken = null;

  if (trimmed.startsWith("{")) {
    let parsed;
    try {
      parsed = JSON.parse(trimmed);
    } catch (error) {
      throw new S3Error(
        `S3 credentials file is not valid JSON (${filePath}): ${error.message}`,
        { code: "S3_CREDENTIALS_INVALID" },
      );
    }
    if (!parsed || typeof parsed !== "object" || Array.isArray(parsed)) {
      throw new S3Error(`S3 credentials JSON must be an object: ${filePath}`, {
        code: "S3_CREDENTIALS_INVALID",
      });
    }
    accessKeyId =
      parsed.access_key_id ??
      parsed.accessKeyId ??
      parsed.S3_ACCESS_KEY_ID ??
      parsed.AWS_ACCESS_KEY_ID ??
      null;
    secretAccessKey =
      parsed.secret_access_key ??
      parsed.secretAccessKey ??
      parsed.S3_SECRET_ACCESS_KEY ??
      parsed.AWS_SECRET_ACCESS_KEY ??
      null;
    sessionToken =
      parsed.session_token ??
      parsed.sessionToken ??
      parsed.S3_SESSION_TOKEN ??
      parsed.AWS_SESSION_TOKEN ??
      null;
  } else {
    const map = new Map();
    for (const rawLine of trimmed.split(/\r?\n/)) {
      const line = rawLine.trim();
      if (!line || line.startsWith("#")) continue;
      const cleaned = line.startsWith("export ") ? line.slice(7).trim() : line;
      const eqIndex = cleaned.indexOf("=");
      if (eqIndex <= 0) continue;
      const key = cleaned.slice(0, eqIndex).trim().toLowerCase();
      const value = stripOuterQuotes(cleaned.slice(eqIndex + 1));
      map.set(key, value);
    }
    accessKeyId =
      map.get("access_key_id") ??
      map.get("s3_access_key_id") ??
      map.get("aws_access_key_id") ??
      null;
    secretAccessKey =
      map.get("secret_access_key") ??
      map.get("s3_secret_access_key") ??
      map.get("aws_secret_access_key") ??
      null;
    sessionToken =
      map.get("session_token") ??
      map.get("s3_session_token") ??
      map.get("aws_session_token") ??
      null;
  }

  accessKeyId = typeof accessKeyId === "string" ? accessKeyId.trim() : "";
  secretAccessKey = typeof secretAccessKey === "string" ? secretAccessKey.trim() : "";
  sessionToken = typeof sessionToken === "string" && sessionToken.trim().length > 0
    ? sessionToken.trim()
    : null;

  if (!accessKeyId || !secretAccessKey) {
    throw new S3Error(
      `S3 credentials file (${filePath}) is missing access_key_id or secret_access_key`,
      { code: "S3_CREDENTIALS_INCOMPLETE" },
    );
  }

  return { accessKeyId, secretAccessKey, sessionToken };
}

export async function loadS3Credentials({
  credentialsFile = null,
  env = process.env,
} = {}) {
  const effectiveFile =
    typeof credentialsFile === "string" && credentialsFile.trim().length > 0
      ? credentialsFile.trim()
      : typeof env?.S3_CREDENTIALS_FILE === "string" &&
          env.S3_CREDENTIALS_FILE.trim().length > 0
        ? env.S3_CREDENTIALS_FILE.trim()
        : null;

  if (effectiveFile) {
    const resolved = path.resolve(effectiveFile);
    let content;
    try {
      content = await fs.readFile(resolved, "utf8");
    } catch (error) {
      throw new S3Error(
        `Failed to read S3 credentials file (${resolved}): ${error.message}`,
        { code: "S3_CREDENTIALS_UNREADABLE", cause: error },
      );
    }
    return parseCredentialsContent(content, resolved);
  }

  const accessKeyId = typeof env?.S3_ACCESS_KEY_ID === "string"
    ? env.S3_ACCESS_KEY_ID.trim()
    : "";
  const secretAccessKey = typeof env?.S3_SECRET_ACCESS_KEY === "string"
    ? env.S3_SECRET_ACCESS_KEY.trim()
    : "";
  const sessionToken =
    typeof env?.S3_SESSION_TOKEN === "string" &&
      env.S3_SESSION_TOKEN.trim().length > 0
      ? env.S3_SESSION_TOKEN.trim()
      : null;

  if (!accessKeyId || !secretAccessKey) {
    throw new S3Error(
      "S3 credentials are not configured: set S3_CREDENTIALS_FILE or S3_ACCESS_KEY_ID and S3_SECRET_ACCESS_KEY",
      { code: "S3_CREDENTIALS_MISSING" },
    );
  }

  return { accessKeyId, secretAccessKey, sessionToken };
}

export function buildS3ObjectUrl({
  endpoint,
  bucket,
  key,
  forcePathStyle = true,
}) {
  if (typeof endpoint !== "string" || endpoint.trim().length === 0) {
    throw new S3Error("S3 endpoint is required", { code: "S3_CONFIG_INVALID" });
  }
  if (typeof bucket !== "string" || bucket.trim().length === 0) {
    throw new S3Error("S3 bucket is required", { code: "S3_CONFIG_INVALID" });
  }
  const cleanBucket = bucket.trim();
  if (cleanBucket.includes("/")) {
    throw new S3Error("S3 bucket name must not contain '/'", {
      code: "S3_CONFIG_INVALID",
    });
  }
  const rawKey = String(key ?? "");
  if (rawKey.includes("\\") || rawKey.includes("\0")) {
    throw new S3Error(`S3 object key contains disallowed character: ${rawKey}`, {
      code: "S3_KEY_INVALID",
    });
  }
  const cleanKey = rawKey.replace(/^\/+/, "");
  if (!cleanKey) {
    throw new S3Error("S3 object key must be non-empty", {
      code: "S3_KEY_INVALID",
    });
  }
  const keySegments = cleanKey.split("/");
  if (keySegments.some((segment) => segment === "" || segment === "." || segment === "..")) {
    throw new S3Error(`S3 object key contains disallowed path segment: ${rawKey}`, {
      code: "S3_KEY_INVALID",
    });
  }

  let baseUrl;
  try {
    baseUrl = new URL(endpoint.trim());
  } catch (error) {
    throw new S3Error(`Invalid S3 endpoint URL: ${endpoint}`, {
      code: "S3_CONFIG_INVALID",
      cause: error,
    });
  }
  if (!["http:", "https:"].includes(baseUrl.protocol)) {
    throw new S3Error("S3 endpoint must use http:// or https://", {
      code: "S3_CONFIG_INVALID",
    });
  }

  const basePath = baseUrl.pathname.replace(/\/+$/, "");
  const encodedKey = cleanKey
    .split("/")
    .map((segment) => encodeRfc3986(segment))
    .join("/");

  const target = new URL(baseUrl.origin);
  if (forcePathStyle) {
    target.pathname = `${basePath}/${encodeRfc3986(cleanBucket)}/${encodedKey}`;
  } else {
    target.hostname = `${cleanBucket}.${baseUrl.hostname}`;
    target.pathname = `${basePath}/${encodedKey}`;
  }
  return target;
}

export function signS3Request({
  method,
  url,
  headers = {},
  payloadHash = EMPTY_SHA256,
  accessKeyId,
  secretAccessKey,
  sessionToken = null,
  region = "auto",
  now = new Date(),
}) {
  const targetUrl = url instanceof URL ? url : new URL(String(url));
  const upperMethod = String(method).toUpperCase();
  const { dateStamp, amzDate } = formatAmzDate(now);
  const effectiveRegion = String(region || "auto").trim() || "auto";

  const signedHeaderMap = new Map();
  for (const [rawKey, rawVal] of Object.entries(headers)) {
    if (rawVal === undefined || rawVal === null) continue;
    const key = rawKey.toLowerCase().trim();
    if (!key) continue;
    signedHeaderMap.set(key, String(rawVal).trim().replace(/\s+/g, " "));
  }
  signedHeaderMap.set("host", targetUrl.host);
  signedHeaderMap.set("x-amz-content-sha256", payloadHash);
  signedHeaderMap.set("x-amz-date", amzDate);
  if (sessionToken) {
    signedHeaderMap.set("x-amz-security-token", sessionToken);
  }

  const sortedNames = [...signedHeaderMap.keys()].sort();
  const canonicalHeaders = sortedNames
    .map((name) => `${name}:${signedHeaderMap.get(name)}\n`)
    .join("");
  const signedHeaders = sortedNames.join(";");
  const canonicalUri = canonicalUriPath(targetUrl.pathname);
  const canonicalQuery = canonicalQueryString(targetUrl.searchParams);

  const canonicalRequest = [
    upperMethod,
    canonicalUri,
    canonicalQuery,
    canonicalHeaders,
    signedHeaders,
    payloadHash,
  ].join("\n");

  const credentialScope = `${dateStamp}/${effectiveRegion}/${S3_SERVICE}/aws4_request`;
  const stringToSign = [
    "AWS4-HMAC-SHA256",
    amzDate,
    credentialScope,
    sha256Hex(canonicalRequest),
  ].join("\n");

  const kDate = hmacSha256(`AWS4${secretAccessKey}`, dateStamp);
  const kRegion = hmacSha256(kDate, effectiveRegion);
  const kService = hmacSha256(kRegion, S3_SERVICE);
  const kSigning = hmacSha256(kService, "aws4_request");
  const signature = crypto
    .createHmac("sha256", kSigning)
    .update(stringToSign)
    .digest("hex");

  const authorization =
    `AWS4-HMAC-SHA256 Credential=${accessKeyId}/${credentialScope}, ` +
    `SignedHeaders=${signedHeaders}, Signature=${signature}`;

  const requestHeaders = {};
  for (const [name, value] of signedHeaderMap.entries()) {
    if (name === "host") continue;
    requestHeaders[name] = value;
  }
  requestHeaders.authorization = authorization;

  return {
    headers: requestHeaders,
    authorization,
    amzDate,
    dateStamp,
    signedHeaders,
    canonicalRequest,
    stringToSign,
    signature,
  };
}

function isTransientStatus(status) {
  return status === 408 || status === 429 || (status >= 500 && status <= 599);
}

export function createS3Client({
  endpoint,
  region = "auto",
  bucket,
  forcePathStyle = true,
  credentialsFile = null,
  credentials = null,
  requestTimeoutMs = DEFAULT_REQUEST_TIMEOUT_MS,
  fetchFn = fetch,
  env = process.env,
  now = () => new Date(),
} = {}) {
  const timeoutMs = Number.isInteger(requestTimeoutMs) && requestTimeoutMs >= 100
    ? requestTimeoutMs
    : DEFAULT_REQUEST_TIMEOUT_MS;
  const effectiveRegion = typeof region === "string" && region.trim().length > 0
    ? region.trim()
    : "auto";

  async function resolveCredentials() {
    if (credentials) {
      const accessKeyId = String(credentials.accessKeyId ?? credentials.access_key_id ?? "").trim();
      const secretAccessKey = String(
        credentials.secretAccessKey ?? credentials.secret_access_key ?? "",
      ).trim();
      const sessionToken = credentials.sessionToken ?? credentials.session_token ?? null;
      if (!accessKeyId || !secretAccessKey) {
        throw new S3Error("S3 credentials missing accessKeyId or secretAccessKey", {
          code: "S3_CREDENTIALS_INCOMPLETE",
        });
      }
      return { accessKeyId, secretAccessKey, sessionToken };
    }
    return loadS3Credentials({ credentialsFile, env });
  }

  function buildPutHeaders({
    contentType = "application/octet-stream",
    metadata = {},
    contentLength = null,
  } = {}) {
    const extraHeaders = {};
    if (contentType) {
      extraHeaders["content-type"] = contentType;
    }
    if (contentLength !== null && contentLength !== undefined) {
      extraHeaders["content-length"] = String(contentLength);
    }
    if (metadata && typeof metadata === "object") {
      for (const [rawKey, rawVal] of Object.entries(metadata)) {
        if (rawVal === undefined || rawVal === null) continue;
        const safeMetaKey = String(rawKey)
          .toLowerCase()
          .replace(/[^a-z0-9_-]/g, "-");
        if (!safeMetaKey) continue;
        extraHeaders[`x-amz-meta-${safeMetaKey}`] = String(rawVal).trim();
      }
    }
    return extraHeaders;
  }

  async function sendSignedRequest(
    method,
    key,
    {
      body = undefined,
      createBody = null,
      payloadHash = EMPTY_SHA256,
      duplex = undefined,
      extraHeaders = {},
    } = {},
  ) {
    const creds = await resolveCredentials();
    const url = buildS3ObjectUrl({
      endpoint,
      bucket,
      key,
      forcePathStyle,
    });
    const signed = signS3Request({
      method,
      url,
      headers: extraHeaders,
      payloadHash,
      accessKeyId: creds.accessKeyId,
      secretAccessKey: creds.secretAccessKey,
      sessionToken: creds.sessionToken,
      region: effectiveRegion,
      now: now(),
    });

    const requestBody = typeof createBody === "function" ? createBody() : body;
    let response;
    try {
      response = await fetchFn(url, {
        method,
        headers: signed.headers,
        ...(requestBody !== undefined ? { body: requestBody } : {}),
        ...(duplex ? { duplex } : {}),
        signal: AbortSignal.timeout(timeoutMs),
      });
    } catch (error) {
      const isTimeout =
        error?.name === "TimeoutError" || error?.name === "AbortError";
      throw new S3Error(
        `S3 ${method} ${key} ${isTimeout ? `timed out after ${timeoutMs}ms` : `network error: ${error.message}`}`,
        {
          code: isTimeout ? "S3_TIMEOUT" : "S3_NETWORK_ERROR",
          key,
          transient: true,
          cause: error,
        },
      );
    }
    return response;
  }

  async function sendRequest(method, key, { body = null, extraHeaders = {} } = {}) {
    const bodyBuffer = body === null || body === undefined
      ? null
      : Buffer.isBuffer(body)
        ? body
        : Buffer.from(body);
    const payloadHash = bodyBuffer ? sha256Hex(bodyBuffer) : EMPTY_SHA256;
    return sendSignedRequest(method, key, {
      body: bodyBuffer ?? undefined,
      payloadHash,
      extraHeaders,
    });
  }

  async function headObject(key) {
    const response = await sendRequest("HEAD", key);
    if (response.status === 404) {
      await response.body?.cancel?.().catch(() => {});
      return {
        exists: false,
        key,
        etag: null,
        contentLength: null,
        contentType: null,
        lastModified: null,
        metadata: {},
        status: 404,
      };
    }
    if (!response.ok) {
      await response.body?.cancel?.().catch(() => {});
      throw new S3Error(`S3 HEAD ${key} failed with HTTP ${response.status}`, {
        status: response.status,
        code: `S3_HTTP_${response.status}`,
        key,
        transient: isTransientStatus(response.status),
      });
    }
    const rawLength = response.headers.get("content-length");
    const contentLength = rawLength !== null && /^\d+$/.test(rawLength.trim())
      ? Number(rawLength.trim())
      : null;
    await response.body?.cancel?.().catch(() => {});
    return {
      exists: true,
      key,
      etag: normalizeEtag(response.headers.get("etag")),
      contentLength,
      contentType: response.headers.get("content-type"),
      lastModified: response.headers.get("last-modified"),
      metadata: extractUserMetadata(response.headers),
      status: response.status,
    };
  }

  async function getObject(key) {
    const response = await sendRequest("GET", key);
    if (response.status === 404) {
      throw new S3Error(`S3 object not found: ${key}`, {
        status: 404,
        code: "S3_NOT_FOUND",
        key,
        transient: false,
      });
    }
    if (!response.ok) {
      const snippet = await response.text().catch(() => "");
      const detail = snippet ? `: ${snippet.slice(0, 200).replace(/\s+/g, " ").trim()}` : "";
      throw new S3Error(`S3 GET ${key} failed with HTTP ${response.status}${detail}`, {
        status: response.status,
        code: `S3_HTTP_${response.status}`,
        key,
        transient: isTransientStatus(response.status),
      });
    }
    let body;
    try {
      body = Buffer.from(await response.arrayBuffer());
    } catch (error) {
      throw new S3Error(`S3 GET ${key} body read interrupted: ${error.message}`, {
        status: response.status,
        code: "S3_STREAM_ERROR",
        key,
        transient: true,
        cause: error,
      });
    }
    const rawLength = response.headers.get("content-length");
    if (rawLength !== null && /^\d+$/.test(rawLength.trim())) {
      const expectedLength = Number(rawLength.trim());
      if (body.length !== expectedLength) {
        throw new S3Error(
          `S3 GET ${key} truncated transfer: received ${body.length} of ${expectedLength} bytes`,
          {
            status: response.status,
            code: "S3_TRUNCATED_BODY",
            key,
            transient: true,
          },
        );
      }
    }
    return {
      exists: true,
      key,
      body,
      etag: normalizeEtag(response.headers.get("etag")),
      contentLength: body.length,
      contentType: response.headers.get("content-type"),
      lastModified: response.headers.get("last-modified"),
      metadata: extractUserMetadata(response.headers),
      status: response.status,
    };
  }

  async function handlePutResponse(key, size, response) {
    if (!response.ok) {
      const snippet = await response.text().catch(() => "");
      const detail = snippet ? `: ${snippet.slice(0, 200).replace(/\s+/g, " ").trim()}` : "";
      throw new S3Error(`S3 PUT ${key} failed with HTTP ${response.status}${detail}`, {
        status: response.status,
        code: `S3_HTTP_${response.status}`,
        key,
        transient: isTransientStatus(response.status),
      });
    }
    await response.body?.cancel?.().catch(() => {});
    return {
      key,
      etag: normalizeEtag(response.headers.get("etag")),
      size,
      status: response.status,
    };
  }

  async function putObjectFromFile(
    key,
    filePath,
    { contentType = "application/octet-stream", metadata = {} } = {},
  ) {
    const { filePath: absPath, size, sha256Hex: payloadHash } =
      await hashFileSha256(filePath);
    const extraHeaders = buildPutHeaders({
      contentType,
      metadata,
      contentLength: size,
    });
    let fileStream = null;
    const createBody = size === 0
      ? () => Buffer.alloc(0)
      : () => {
          fileStream = fsSync.createReadStream(absPath);
          return Readable.toWeb(fileStream);
        };
    const duplex = size === 0 ? undefined : "half";
    try {
      const response = await sendSignedRequest("PUT", key, {
        createBody,
        payloadHash,
        duplex,
        extraHeaders,
      });
      return await handlePutResponse(key, size, response);
    } finally {
      await closeReadStream(fileStream);
    }
  }

  async function putObject(
    key,
    buffer,
    { contentType = "application/octet-stream", metadata = {} } = {},
  ) {
    if (
      buffer &&
      typeof buffer === "object" &&
      !Buffer.isBuffer(buffer) &&
      !ArrayBuffer.isView(buffer) &&
      !(buffer instanceof ArrayBuffer) &&
      typeof buffer.filePath === "string"
    ) {
      return putObjectFromFile(key, buffer.filePath, { contentType, metadata });
    }
    const payload = Buffer.isBuffer(buffer) ? buffer : Buffer.from(buffer);
    const extraHeaders = buildPutHeaders({ contentType, metadata });
    const response = await sendSignedRequest("PUT", key, {
      body: payload,
      payloadHash: sha256Hex(payload),
      extraHeaders,
    });
    return handlePutResponse(key, payload.length, response);
  }

  return {
    endpoint,
    region: effectiveRegion,
    bucket,
    forcePathStyle: Boolean(forcePathStyle),
    headObject,
    getObject,
    putObject,
    putObjectFromFile,
  };
}
