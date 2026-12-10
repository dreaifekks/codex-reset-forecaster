import assert from "node:assert/strict";
import { execFile } from "node:child_process";
import crypto from "node:crypto";
import fs from "node:fs/promises";
import http from "node:http";
import os from "node:os";
import path from "node:path";
import test from "node:test";
import { promisify } from "node:util";
import { loadConfig, projectRoot } from "../src/core/config.mjs";
import { servingSnapshotConfig } from "../src/core/serving-snapshot-contract.mjs";
import { addHours } from "../src/core/time.mjs";
import { generateDemoHistory } from "../src/demo/history.mjs";
import { exportTrainingBundle } from "../src/model/dataset-export.mjs";
import { trainModelBundleFromDataset } from "../src/model/batch-train.mjs";
import { publishModelBundle } from "../src/model/batch-publish.mjs";
import { RIDGE_ARCHITECTURE } from "../src/model/portable-model.mjs";
import {
  collectAndProject,
  createActiveModelLoader,
} from "../src/pipeline/collect-and-project.mjs";
import { startScheduler } from "../src/runtime/scheduler.mjs";
import { createForecastInputStream } from "../src/notifications/forecast-input.mjs";
import { processRecords } from "../src/pipeline/run.mjs";
import { FixtureProvider } from "../src/providers/fixture-provider.mjs";
import { rawObservationFromItem } from "../src/providers/raw.mjs";
import { DeliveryStore } from "../src/store/delivery-store.mjs";
import { DatabaseSync } from "../src/store/node-sqlite.mjs";
import { SqliteStore } from "../src/store/sqlite-store.mjs";
import { createPublishedReader } from "../src/store/published-reader.mjs";
import { createRequestHandler } from "../src/web/app.mjs";
import {
  buildS3ObjectUrl,
  canonicalUriPath,
  createS3Client,
  encodeRfc3986,
  hashFileSha256,
  loadS3Credentials,
  normalizeAndValidateS3Prefix,
} from "../src/storage/s3-client.mjs";
import {
  createTarGzPacker,
  extractTarGzToDirectory,
  packDirectoryToTarGz,
  packDirectoryToTarGzFile,
} from "../src/storage/tar-archive.mjs";
import {
  backupSnapshotToS3,
  optimizeViaS3,
  pullAndPublishModelFromS3,
  pushDatasetToS3,
  restoreSnapshotFromS3,
  syncS3AfterCollectorRound,
  syncS3ModelPull,
} from "../src/storage/s3-sync.mjs";
import {
  cleanupStaleTempEntries,
  DEFAULT_STALE_TEMP_MAX_AGE_MS,
} from "../src/storage/temp-cleanup.mjs";
import {
  createPublicationLedger,
  publicationDeliveryKey,
} from "../src/notifications/ledger.mjs";
import { TelegramStateStore } from "../src/telegram/state-store.mjs";
import { ForecasterClient } from "../src/telegram/client.mjs";
import { TelegramBotRuntime } from "../src/telegram/runtime.mjs";

const execFileAsync = promisify(execFile);

function sha256Hex(data) {
  return crypto.createHash("sha256").update(data).digest("hex");
}

function hmacSha256(key, data) {
  return crypto.createHmac("sha256", key).update(data).digest();
}

function md5Hex(data) {
  return crypto.createHash("md5").update(data).digest("hex");
}

function silentLogger() {
  return { info() {}, warn() {}, error() {} };
}

/**
 * In-process Mock S3 server with real AWS Signature Version 4 verification,
 * x-amz-content-sha256 checking, ETag generation, and fault injection.
 */
async function startMockS3Server({
  accessKeyId = "AKIA_TEST_KEY",
  secretAccessKey = "SECRET_TEST_KEY_0123456789",
  sessionToken = null,
  expectedRegion = "auto",
} = {}) {
  const objects = new Map(); // `${bucket}/${key}` -> { body, etag, contentType, metadata, lastModified }
  const requests = [];
  let failMode = null; // null | "503" | "truncate_get"

  function verifySigV4(req, bodyBuffer, parsedUrl) {
    const auth = req.headers.authorization;
    if (!auth || typeof auth !== "string") {
      return { ok: false, status: 403, code: "AccessDenied", message: "Missing Authorization header" };
    }
    const match = auth.match(
      /^AWS4-HMAC-SHA256\s+Credential=([^/]+)\/(\d{8})\/([^/]+)\/s3\/aws4_request,\s*SignedHeaders=([^,]+),\s*Signature=([a-f0-9]{64})$/,
    );
    if (!match) {
      return { ok: false, status: 403, code: "AuthorizationHeaderMalformed", message: "Malformed SigV4 header" };
    }
    const [, reqKeyId, dateStamp, region, signedHeadersRaw, providedSig] = match;
    if (reqKeyId !== accessKeyId) {
      return { ok: false, status: 403, code: "InvalidAccessKeyId", message: "Unknown access key" };
    }
    if (expectedRegion && region !== expectedRegion) {
      return { ok: false, status: 403, code: "AuthorizationHeaderMalformed", message: `Unexpected region ${region}` };
    }
    const amzDate = req.headers["x-amz-date"];
    if (typeof amzDate !== "string" || !amzDate.startsWith(dateStamp)) {
      return { ok: false, status: 403, code: "AccessDenied", message: "Missing or mismatched x-amz-date" };
    }
    if (sessionToken !== null) {
      if (req.headers["x-amz-security-token"] !== sessionToken) {
        return { ok: false, status: 403, code: "InvalidToken", message: "Missing or mismatched x-amz-security-token" };
      }
    }
    const providedPayloadHash = req.headers["x-amz-content-sha256"];
    const actualPayloadHash = sha256Hex(bodyBuffer);
    if (providedPayloadHash !== actualPayloadHash) {
      return {
        ok: false,
        status: 400,
        code: "XAmzContentSHA256Mismatch",
        message: "x-amz-content-sha256 mismatch",
      };
    }

    const signedHeaderNames = signedHeadersRaw.split(";").map((h) => h.trim().toLowerCase());
    const canonicalHeaders = signedHeaderNames
      .map((name) => {
        const rawVal = req.headers[name];
        const value = Array.isArray(rawVal)
          ? rawVal.join(",")
          : String(rawVal ?? "");
        return `${name}:${value.trim().replace(/\s+/g, " ")}\n`;
      })
      .join("");
    const canonicalUri = canonicalUriPath(parsedUrl.pathname);
    const queryPairs = [];
    for (const [k, v] of parsedUrl.searchParams.entries()) {
      queryPairs.push([encodeRfc3986(k), encodeRfc3986(v)]);
    }
    queryPairs.sort((a, b) => (a[0] < b[0] ? -1 : a[0] > b[0] ? 1 : a[1] < b[1] ? -1 : a[1] > b[1] ? 1 : 0));
    const canonicalQuery = queryPairs.map(([k, v]) => `${k}=${v}`).join("&");

    const canonicalRequest = [
      req.method.toUpperCase(),
      canonicalUri,
      canonicalQuery,
      canonicalHeaders,
      signedHeaderNames.join(";"),
      actualPayloadHash,
    ].join("\n");

    const scope = `${dateStamp}/${region}/s3/aws4_request`;
    const stringToSign = [
      "AWS4-HMAC-SHA256",
      amzDate,
      scope,
      sha256Hex(canonicalRequest),
    ].join("\n");

    const kDate = hmacSha256(`AWS4${secretAccessKey}`, dateStamp);
    const kRegion = hmacSha256(kDate, region);
    const kService = hmacSha256(kRegion, "s3");
    const kSigning = hmacSha256(kService, "aws4_request");
    const expectedSig = crypto
      .createHmac("sha256", kSigning)
      .update(stringToSign)
      .digest("hex");

    const matchSig = crypto.timingSafeEqual(
      Buffer.from(expectedSig, "hex"),
      Buffer.from(providedSig, "hex"),
    );
    if (!matchSig) {
      return { ok: false, status: 403, code: "SignatureDoesNotMatch", message: "SigV4 signature mismatch" };
    }
    return { ok: true, signedHeaders: signedHeaderNames };
  }

  const server = http.createServer(async (req, res) => {
    const chunks = [];
    for await (const chunk of req) chunks.push(chunk);
    const bodyBuffer = Buffer.concat(chunks);
    const parsedUrl = new URL(req.url, `http://${req.headers.host}`);

    const pathSegments = parsedUrl.pathname.replace(/^\/+/, "").split("/").map((s) => decodeURIComponent(s));
    const bucket = pathSegments[0] ?? "";
    const key = pathSegments.slice(1).join("/");
    const objectId = `${bucket}/${key}`;

    if (failMode === "503") {
      requests.push({ method: req.method, bucket, key, status: 503, etag: null });
      res.writeHead(503, { "content-type": "text/plain" });
      res.end("Service Unavailable");
      return;
    }

    const verified = verifySigV4(req, bodyBuffer, parsedUrl);
    if (!verified.ok) {
      requests.push({ method: req.method, bucket, key, status: verified.status, code: verified.code });
      res.writeHead(verified.status, { "content-type": "application/xml" });
      res.end(`<Error><Code>${verified.code}</Code><Message>${verified.message}</Message></Error>`);
      return;
    }

    if (req.method === "PUT") {
      const etag = `"${md5Hex(bodyBuffer)}"`;
      const metadata = {};
      for (const [k, v] of Object.entries(req.headers)) {
        if (k.startsWith("x-amz-meta-")) {
          metadata[k] = String(v);
        }
      }
      objects.set(objectId, {
        body: bodyBuffer,
        etag,
        contentType: String(req.headers["content-type"] ?? "application/octet-stream"),
        metadata,
        lastModified: new Date().toUTCString(),
      });
      requests.push({ method: "PUT", bucket, key, status: 200, etag });
      res.writeHead(200, { etag });
      res.end();
      return;
    }

    if (req.method === "HEAD") {
      const obj = objects.get(objectId);
      if (!obj) {
        requests.push({ method: "HEAD", bucket, key, status: 404, etag: null });
        res.writeHead(404);
        res.end();
        return;
      }
      requests.push({ method: "HEAD", bucket, key, status: 200, etag: obj.etag });
      res.writeHead(200, {
        etag: obj.etag,
        "content-length": String(obj.body.length),
        "content-type": obj.contentType,
        "last-modified": obj.lastModified,
        ...obj.metadata,
      });
      res.end();
      return;
    }

    if (req.method === "GET") {
      const obj = objects.get(objectId);
      if (!obj) {
        requests.push({ method: "GET", bucket, key, status: 404, etag: null });
        res.writeHead(404, { "content-type": "application/xml" });
        res.end("<Error><Code>NoSuchKey</Code></Error>");
        return;
      }
      if (failMode === "truncate_get") {
        requests.push({ method: "GET", bucket, key, status: 200, etag: obj.etag, truncated: true });
        res.writeHead(200, {
          etag: obj.etag,
          "content-length": String(obj.body.length),
          "content-type": obj.contentType,
        });
        res.write(obj.body.subarray(0, Math.max(1, Math.floor(obj.body.length / 3))));
        res.destroy();
        return;
      }
      requests.push({ method: "GET", bucket, key, status: 200, etag: obj.etag });
      res.writeHead(200, {
        etag: obj.etag,
        "content-length": String(obj.body.length),
        "content-type": obj.contentType,
        "last-modified": obj.lastModified,
        ...obj.metadata,
      });
      res.end(obj.body);
      return;
    }

    res.writeHead(405);
    res.end();
  });

  await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
  const port = server.address().port;
  const endpoint = `http://127.0.0.1:${port}`;

  return {
    endpoint,
    objects,
    requests,
    setFailMode(mode) {
      failMode = mode;
    },
    putRaw(bucket, key, buffer, contentType = "application/gzip") {
      const body = Buffer.from(buffer);
      const etag = `"${md5Hex(body)}"`;
      objects.set(`${bucket}/${key}`, {
        body,
        etag,
        contentType,
        metadata: {},
        lastModified: new Date().toUTCString(),
      });
      return etag.slice(1, -1);
    },
    async close() {
      await new Promise((resolve) => server.close(resolve));
    },
  };
}

test("collector with S3 sync enabled and web without S3 produce identical config_hash and serving_config_hash", async () => {
  const webConfig = await loadConfig({
    overrides: {
      runtime: {
        s3_sync: { enabled: false },
      },
    },
  });
  const collectorConfig = await loadConfig({
    overrides: {
      runtime: {
        s3_sync: {
          enabled: true,
          endpoint: "https://example.r2.cloudflarestorage.com",
          region: "auto",
          bucket: "reset-forecaster-prod",
          prefix: "crf/",
          force_path_style: true,
          credentials_file: "/run/secrets/s3-credentials",
          request_timeout_ms: 45_000,
          model_pull_enabled: true,
          allow_provisional_promotion: true,
          dataset_push_interval_minutes: 180,
          snapshot_push_interval_minutes: 360,
        },
      },
    },
  });

  assert.equal(collectorConfig.config_hash, webConfig.config_hash);
  assert.equal(
    servingSnapshotConfig(collectorConfig).serving_config_hash,
    servingSnapshotConfig(webConfig).serving_config_hash,
  );
  assert.equal(
    Object.hasOwn(servingSnapshotConfig(collectorConfig).runtime, "s3_sync"),
    false,
  );
});

test("S3 SigV4 client verifies signatures, credentials file formats, session token, and virtual-hosted URLs", async (t) => {
  const dir = await fs.mkdtemp(path.join(os.tmpdir(), "reset-s3-creds-"));
  t.after(() => fs.rm(dir, { recursive: true, force: true }));

  const mock = await startMockS3Server({
    accessKeyId: "AKIA_SESSION",
    secretAccessKey: "SUPER_SECRET_VALUE_999",
    sessionToken: "TEMP_SESSION_TOKEN_ABC",
    expectedRegion: "auto",
  });
  t.after(() => mock.close());

  // 1. JSON credentials file
  const jsonCredsPath = path.join(dir, "creds.json");
  await fs.writeFile(
    jsonCredsPath,
    JSON.stringify({
      access_key_id: "AKIA_SESSION",
      secret_access_key: "SUPER_SECRET_VALUE_999",
      session_token: "TEMP_SESSION_TOKEN_ABC",
    }),
    "utf8",
  );
  const loadedJson = await loadS3Credentials({ credentialsFile: jsonCredsPath, env: {} });
  assert.equal(loadedJson.accessKeyId, "AKIA_SESSION");
  assert.equal(loadedJson.secretAccessKey, "SUPER_SECRET_VALUE_999");
  assert.equal(loadedJson.sessionToken, "TEMP_SESSION_TOKEN_ABC");

  // 2. KEY=VALUE credentials file
  const kvCredsPath = path.join(dir, "creds.env");
  await fs.writeFile(
    kvCredsPath,
    [
      "# S3 credentials",
      'export S3_ACCESS_KEY_ID="AKIA_SESSION"',
      "S3_SECRET_ACCESS_KEY='SUPER_SECRET_VALUE_999'",
      "S3_SESSION_TOKEN=TEMP_SESSION_TOKEN_ABC",
    ].join("\n"),
    "utf8",
  );
  const loadedKv = await loadS3Credentials({ credentialsFile: kvCredsPath, env: {} });
  assert.deepEqual(loadedKv, loadedJson);

  // 3. Missing credentials fails clearly without leaking secrets
  await assert.rejects(
    () => loadS3Credentials({ credentialsFile: null, env: {} }),
    /S3 credentials are not configured/,
  );

  // 4. HEAD 404 -> PUT -> HEAD 200 -> GET 200 with real SigV4 + session token
  const client = createS3Client({
    endpoint: mock.endpoint,
    region: "auto",
    bucket: "my-bucket",
    forcePathStyle: true,
    credentialsFile: kvCredsPath,
  });
  const missing = await client.headObject("prefix/test file.txt");
  assert.equal(missing.exists, false);
  assert.equal(missing.status, 404);

  const put = await client.putObject("prefix/test file.txt", Buffer.from("hello-sigv4"), {
    contentType: "text/plain",
    metadata: { source: "unit-test" },
  });
  assert.ok(put.etag);

  const head = await client.headObject("prefix/test file.txt");
  assert.equal(head.exists, true);
  assert.equal(head.etag, put.etag);
  assert.equal(head.contentLength, 11);
  assert.equal(head.metadata.source, "unit-test");

  const got = await client.getObject("prefix/test file.txt");
  assert.equal(got.body.toString("utf8"), "hello-sigv4");
  assert.equal(got.etag, put.etag);

  // 5. Wrong secret is rejected with 403 by real SigV4 verification
  const badClient = createS3Client({
    endpoint: mock.endpoint,
    region: "auto",
    bucket: "my-bucket",
    credentials: {
      accessKeyId: "AKIA_SESSION",
      secretAccessKey: "WRONG_SECRET",
      sessionToken: "TEMP_SESSION_TOKEN_ABC",
    },
  });
  await assert.rejects(() => badClient.headObject("prefix/test file.txt"), /HTTP 403/);

  // 6. Virtual-hosted-style URL formatting
  const vhostUrl = buildS3ObjectUrl({
    endpoint: "https://s3.us-east-1.amazonaws.com",
    bucket: "my-bucket",
    key: "crf/models/latest.tar.gz",
    forcePathStyle: false,
  });
  assert.equal(
    vhostUrl.toString(),
    "https://my-bucket.s3.us-east-1.amazonaws.com/crf/models/latest.tar.gz",
  );
});

test("tar-archive achieves lossless Node <-> Python PAX/USTAR interop and rejects traversal/symlinks", async (t) => {
  const dir = await fs.mkdtemp(path.join(os.tmpdir(), "reset-tar-interop-"));
  t.after(() => fs.rm(dir, { recursive: true, force: true }));

  const srcDir = path.join(dir, "src");
  const deepDir = path.join(
    srcDir,
    "canonical",
    "blobs",
    "historical_monitor",
    "nested_directory_segment_to_exceed_100_bytes_limit_for_pax_header_validation",
  );
  await fs.mkdir(deepDir, { recursive: true });
  const longRel =
    "canonical/blobs/historical_monitor/" +
    "nested_directory_segment_to_exceed_100_bytes_limit_for_pax_header_validation/" +
    "a".repeat(64) +
    ".json";
  await fs.writeFile(path.join(srcDir, "manifest.json"), '{"ok":true}\n', "utf8");
  await fs.writeFile(path.join(srcDir, longRel), '{"long_path":true}\n', "utf8");

  // Node packs -> Python extracts
  const nodeTarGz = await packDirectoryToTarGz(srcDir);
  const nodeTarPath = path.join(dir, "node.tar.gz");
  const pyExtractDir = path.join(dir, "py-extracted");
  await fs.writeFile(nodeTarPath, nodeTarGz);

  await execFileAsync("python3", [
    "-c",
    [
      "import sys, tarfile",
      "with tarfile.open(sys.argv[1], 'r:gz') as tf:",
      "    tf.extractall(sys.argv[2])",
    ].join("\n"),
    nodeTarPath,
    pyExtractDir,
  ]);
  assert.equal(
    await fs.readFile(path.join(pyExtractDir, "manifest.json"), "utf8"),
    '{"ok":true}\n',
  );
  assert.equal(
    await fs.readFile(path.join(pyExtractDir, longRel), "utf8"),
    '{"long_path":true}\n',
  );

  // Python PAX_FORMAT packs (with float mtime + >120-char path + UTF-8 filename) -> Node extracts
  const pyTarPath = path.join(dir, "python-pax.tar.gz");
  const utf8Rel = "notes/中文-模型-说明.txt";
  await execFileAsync("python3", [
    "-c",
    [
      "import io, sys, tarfile",
      "with tarfile.open(sys.argv[1], 'w:gz', format=tarfile.PAX_FORMAT) as tf:",
      "    for name, body in [(sys.argv[2], b'{\"from\":\"python-pax\"}\\n'), (sys.argv[3], '你好 PAX'.encode('utf-8'))]:",
      "        info = tarfile.TarInfo(name=name)",
      "        info.size = len(body)",
      "        info.mtime = 1769104800.123456",
      "        tf.addfile(info, io.BytesIO(body))",
    ].join("\n"),
    pyTarPath,
    longRel,
    utf8Rel,
  ]);
  const nodeExtractDir = path.join(dir, "node-extracted");
  const extracted = await extractTarGzToDirectory(
    await fs.readFile(pyTarPath),
    nodeExtractDir,
  );
  assert.equal(extracted.files, 2);
  assert.equal(
    await fs.readFile(path.join(nodeExtractDir, longRel), "utf8"),
    '{"from":"python-pax"}\n',
  );
  assert.equal(
    await fs.readFile(path.join(nodeExtractDir, utf8Rel), "utf8"),
    "你好 PAX",
  );

  // Malicious archives: ../evil, /abs/evil, symlink, hardlink must all be rejected
  for (const [label, pySnippet] of [
    [
      "path_traversal",
      "info = tarfile.TarInfo(name='../evil.txt'); info.size = 4; tf.addfile(info, io.BytesIO(b'evil'))",
    ],
    [
      "absolute_path",
      "info = tarfile.TarInfo(name='/tmp/evil-abs.txt'); info.size = 4; tf.addfile(info, io.BytesIO(b'evil'))",
    ],
    [
      "symlink",
      "info = tarfile.TarInfo(name='link'); info.type = tarfile.SYMTYPE; info.linkname = '/etc/passwd'; tf.addfile(info)",
    ],
    [
      "hardlink",
      "info = tarfile.TarInfo(name='hard'); info.type = tarfile.LNKTYPE; info.linkname = 'manifest.json'; tf.addfile(info)",
    ],
  ]) {
    const evilTarPath = path.join(dir, `evil-${label}.tar.gz`);
    await execFileAsync("python3", [
      "-c",
      `import io, sys, tarfile\nwith tarfile.open(sys.argv[1], 'w:gz', format=tarfile.PAX_FORMAT) as tf:\n    ${pySnippet}\n`,
      evilTarPath,
    ]);
    const targetSub = path.join(dir, `safe-${label}`);
    const evilBuf = await fs.readFile(evilTarPath);
    await assert.rejects(
      () => extractTarGzToDirectory(evilBuf, targetSub),
      /disallowed|escapes/,
      `Expected malicious archive (${label}) to be rejected`,
    );
    await assert.rejects(() => fs.stat(path.join(dir, "evil.txt")));
  }
});

test("End-to-end S3 loop: VPS A auto-push -> Node batch s3-optimize -> VPS A hot-reload, bad-model loop guard, 503 resilience, and VPS B restore with zero duplicate alerts", async (t) => {
  const rootTmp = await fs.mkdtemp(path.join(os.tmpdir(), "reset-s3-e2e-"));
  t.after(() => fs.rm(rootTmp, { recursive: true, force: true }));

  const vpsADir = path.join(rootTmp, "vps-a");
  const vpsBDir = path.join(rootTmp, "vps-b");
  const nonEmptyDir = path.join(rootTmp, "non-empty");
  const vpsBNoSnapDir = path.join(rootTmp, "vps-b-nosnap");
  const cliDatasetDir = path.join(rootTmp, "cli-pulled-dataset");
  const credsFile = path.join(rootTmp, "s3-creds.json");

  const accessKeyId = "AKIA_E2E_DEMO";
  const secretAccessKey = "E2E_SECRET_9876543210";
  const bucket = "codex-reset-sync";
  const prefix = "crf/";

  await fs.writeFile(
    credsFile,
    JSON.stringify({ access_key_id: accessKeyId, secret_access_key: secretAccessKey }),
    { mode: 0o600 },
  );

  const mock = await startMockS3Server({
    accessKeyId,
    secretAccessKey,
    expectedRegion: "auto",
  });
  t.after(() => mock.close());

  const baseNow = new Date("2026-07-22T18:00:00.000Z");
  const makeConfig = async (dataDir, extraS3 = {}) =>
    loadConfig({
      overrides: {
        runtime: {
          data_dir: dataDir,
          scheduler_interval_minutes: 10,
          provisional_bootstrap: { enabled: true, minimum_outcomes: 3 },
          publication: { enabled: true },
          s3_sync: {
            enabled: true,
            endpoint: mock.endpoint,
            region: "auto",
            bucket,
            prefix,
            force_path_style: true,
            credentials_file: credsFile,
            request_timeout_ms: 15_000,
            model_pull_enabled: true,
            allow_provisional_promotion: true,
            dataset_push_interval_minutes: 360,
            snapshot_push_interval_minutes: 720,
            ...extraS3,
          },
        },
        model: {
          max_iterations: 450,
          minimum_outcomes: 3,
          outcome_coverage_providers: ["demo"],
        },
      },
    });

  // 1. Seed VPS A (demo history + initial ridge model)
  const vpsAConfig = await makeConfig(vpsADir);
  const storeA = await new SqliteStore(vpsADir).init();
  await new FixtureProvider({
    items: generateDemoHistory({ now: baseNow, days: 42 }),
    name: "demo",
    now: () => baseNow,
  }).collect(storeA);
  await processRecords(storeA, vpsAConfig, { now: baseNow });

  const seedWork = path.join(rootTmp, "seed-work");
  await exportTrainingBundle(storeA, vpsAConfig, {
    outputDir: path.join(seedWork, "ds"),
    now: baseNow,
  });
  await trainModelBundleFromDataset({
    datasetDir: path.join(seedWork, "ds"),
    outputDir: path.join(seedWork, "bundle"),
    now: baseNow,
  });
  const initialPub = await publishModelBundle(storeA, vpsAConfig, {
    bundleDir: path.join(seedWork, "bundle"),
    forceProvisional: true,
    skipLiveGuard: true,
    now: baseNow,
  });
  assert.equal(initialPub.published, true);

  // Write delivery/custom-state.json AND a temp file to ensure temp files are excluded from backup
  const deliveryA = await new DeliveryStore(vpsADir).init();
  await deliveryA.writeState("custom-state", {
    schema_version: 1,
    marker: "vps-a-delivery-preserved",
  });
  await fs.writeFile(path.join(vpsADir, "state", "ephemeral.1234.tmp"), "ignore-me", "utf8");

  const logger = silentLogger();
  const modelLoaderA = createActiveModelLoader(storeA);

  // 2. VPS A collector round 1 -> automatically pushes datasets/latest.tar.gz & snapshots/state-latest.tar.gz
  const round1 = await collectAndProject(storeA, vpsAConfig, {
    now: baseNow,
    collect: false,
    process: false,
    projectNotifications: true,
    modelLoader: modelLoaderA,
    logger,
  });
  assert.equal(round1.status, "completed");
  assert.equal(round1.s3_sync.model_pull.status, "not_found");
  assert.equal(round1.s3_sync.dataset.status, "pushed");
  assert.equal(round1.s3_sync.dataset.key, "crf/datasets/latest.tar.gz");
  assert.equal(round1.s3_sync.snapshot.status, "pushed");
  assert.equal(round1.s3_sync.snapshot.key, "crf/snapshots/state-latest.tar.gz");
  assert.ok(mock.objects.has(`${bucket}/crf/datasets/latest.tar.gz`));
  assert.ok(mock.objects.has(`${bucket}/crf/snapshots/state-latest.tar.gz`));

  // Round 2 (+10m): within intervals and no new outcomes -> dataset & snapshot skipped
  const round2 = await collectAndProject(storeA, vpsAConfig, {
    now: addHours(baseNow, 1 / 6),
    collect: false,
    process: false,
    projectNotifications: true,
    modelLoader: modelLoaderA,
    logger,
  });
  assert.equal(round2.s3_sync.dataset.status, "skipped");
  assert.equal(round2.s3_sync.snapshot.status, "skipped");

  // Append a new confirmed reset_outcome -> triggers immediate dataset push even within interval
  const outcomeTime = addHours(baseNow, 0.25);
  await new FixtureProvider({
    items: [
      {
        provider_item_id: "demo-new-reset-s3-trigger",
        canonical_url: "https://example.invalid/demo/demo-new-reset-s3-trigger",
        published_at: outcomeTime.toISOString(),
        first_seen_at: outcomeTime.toISOString(),
        fetched_at: outcomeTime.toISOString(),
        author: {
          provider_author_id: "thsottiaux",
          identity_id: "person_tibo_sottiaux",
          display_handle: "@thsottiaux",
        },
        native_relations: [],
        content: {
          media_type: "text/plain",
          text: "We have now fully reset Codex usage limits across all paid plans. Enjoy!",
          language: "en",
        },
      },
    ],
    name: "demo",
    now: () => outcomeTime,
  }).collect(storeA);
  await processRecords(storeA, vpsAConfig, { now: outcomeTime });

  const round3 = await collectAndProject(storeA, vpsAConfig, {
    now: addHours(baseNow, 0.3),
    collect: false,
    process: false,
    projectNotifications: true,
    modelLoader: modelLoaderA,
    logger,
  });
  assert.equal(round3.s3_sync.dataset.status, "pushed");
  assert.equal(round3.s3_sync.dataset.reason, "outcomes_changed");
  assert.equal(round3.s3_sync.snapshot.status, "skipped");

  // 3. Pure-Node remote trainer (`batch s3-optimize`) against Mock S3 without local /data store
  const cliConfigPath = path.join(rootTmp, "test-config.json");
  await fs.writeFile(
    cliConfigPath,
    JSON.stringify({
      runtime: {
        provisional_bootstrap: { enabled: true, minimum_outcomes: 3 },
        publication: { enabled: true },
      },
      model: {
        max_iterations: 450,
        minimum_outcomes: 3,
        outcome_coverage_providers: ["demo"],
      },
    }),
    "utf8",
  );
  const reqCountBeforeOpt = mock.requests.length;
  const { stdout: optStdout } = await execFileAsync(
    "node",
    [
      "--disable-warning=ExperimentalWarning",
      path.join(projectRoot, "src", "cli.mjs"),
      "batch",
      "s3-optimize",
      "--now",
      addHours(baseNow, 0.4).toISOString(),
    ],
    {
      env: {
        ...process.env,
        RESET_CONFIG: cliConfigPath,
        RESET_DATA_DIR: path.join(rootTmp, "non-existent-s3-opt-data"),
        S3_ENDPOINT: mock.endpoint,
        S3_BUCKET: bucket,
        S3_REGION: "auto",
        S3_PREFIX: prefix,
        S3_FORCE_PATH_STYLE: "true",
        S3_CREDENTIALS_FILE: credsFile,
      },
      timeout: 120_000,
    },
  );
  const optResult = JSON.parse(optStdout);
  assert.equal(optResult.ok, true);
  assert.equal(optResult.architecture, RIDGE_ARCHITECTURE);
  assert.equal(optResult.dataset.key, "crf/datasets/latest.tar.gz");
  assert.equal(optResult.pushed.key, "crf/models/latest.tar.gz");
  assert.ok(optResult.pushed.etag);
  assert.notEqual(optResult.artifact_hash, initialPub.model.artifact_hash);
  await assert.rejects(() => fs.stat(path.join(rootTmp, "non-existent-s3-opt-data")));

  const optRequests = mock.requests.slice(reqCountBeforeOpt);
  assert.ok(
    optRequests.some((r) => r.method === "GET" && r.key === "crf/datasets/latest.tar.gz" && r.status === 200),
    "batch s3-optimize must GET datasets/latest.tar.gz with valid SigV4",
  );
  assert.ok(
    optRequests.some((r) => r.method === "PUT" && r.key === "crf/models/latest.tar.gz" && r.status === 200),
    "batch s3-optimize must PUT models/latest.tar.gz with valid SigV4",
  );

  // 4. VPS A collector round 4 -> HEAD detects new ETag, pulls & activates retrained ridge model, refreshes serving-snapshot
  const round4 = await collectAndProject(storeA, vpsAConfig, {
    now: addHours(baseNow, 0.5),
    collect: false,
    process: false,
    projectNotifications: true,
    modelLoader: modelLoaderA,
    logger,
  });
  assert.equal(round4.status, "completed");
  assert.equal(round4.s3_sync.model_pull.status, "published");
  assert.equal(round4.s3_sync.model_pull.architecture, RIDGE_ARCHITECTURE);
  assert.equal(round4.model_reloaded, true);
  assert.equal(round4.forecast.prediction.data.model.architecture, RIDGE_ARCHITECTURE);
  const snapAfterOptimize = await storeA.readPublishedJson("serving-snapshot", null);
  assert.equal(snapAfterOptimize.prediction.data.model.architecture, RIDGE_ARCHITECTURE);
  assert.equal(snapAfterOptimize.active_model_artifact_hash, optResult.artifact_hash);

  // Round 5 (unchanged ETag) -> ONLY HEAD, ZERO GET for models/latest.tar.gz
  const reqCountBeforeUnchanged = mock.requests.length;
  const round5 = await collectAndProject(storeA, vpsAConfig, {
    now: addHours(baseNow, 0.7),
    collect: false,
    process: false,
    projectNotifications: true,
    modelLoader: modelLoaderA,
    logger,
  });
  assert.equal(round5.s3_sync.model_pull.status, "unchanged");
  assert.equal(round5.model_reloaded, false);
  const unchangedReqs = mock.requests
    .slice(reqCountBeforeUnchanged)
    .filter((r) => r.key === "crf/models/latest.tar.gz");
  assert.equal(unchangedReqs.length, 1);
  assert.equal(unchangedReqs[0].method, "HEAD");

  // 5a. Corrupt model archive uploaded -> rejected once, recorded in state/s3-sync.json, NO infinite re-download loop
  const badEtag = mock.putRaw(bucket, "crf/models/latest.tar.gz", Buffer.from("not-a-valid-gzip-archive"));
  const reqCountBeforeBad1 = mock.requests.length;
  const roundBad1 = await collectAndProject(storeA, vpsAConfig, {
    now: addHours(baseNow, 0.9),
    collect: false,
    process: false,
    projectNotifications: true,
    modelLoader: modelLoaderA,
    logger,
  });
  assert.equal(roundBad1.status, "completed");
  assert.equal(roundBad1.s3_sync.model_pull.status, "invalid_bundle");
  assert.equal(roundBad1.forecast.prediction.data.model.architecture, RIDGE_ARCHITECTURE);
  const syncStateAfterBad = await storeA.readState("s3-sync", null);
  assert.equal(syncStateAfterBad.last_processed_model_etag, badEtag);
  assert.equal(syncStateAfterBad.last_model_pull_status, "invalid_bundle");
  assert.ok(syncStateAfterBad.last_error);
  assert.ok(
    mock.requests
      .slice(reqCountBeforeBad1)
      .some((r) => r.method === "GET" && r.key === "crf/models/latest.tar.gz"),
  );

  const reqCountBeforeBad2 = mock.requests.length;
  const roundBad2 = await collectAndProject(storeA, vpsAConfig, {
    now: addHours(baseNow, 1.1),
    collect: false,
    process: false,
    projectNotifications: true,
    modelLoader: modelLoaderA,
    logger,
  });
  assert.equal(roundBad2.status, "completed");
  assert.equal(roundBad2.s3_sync.model_pull.status, "unchanged");
  const bad2Reqs = mock.requests
    .slice(reqCountBeforeBad2)
    .filter((r) => r.key === "crf/models/latest.tar.gz");
  assert.deepEqual(
    bad2Reqs.map((r) => r.method),
    ["HEAD"],
    "Rejected bad model ETag must not trigger repeated GET downloads",
  );

  // 5b. Transient download truncation -> does NOT mark ETag processed, retries and succeeds next round
  const validRidgeTar = await packDirectoryToTarGz(path.join(seedWork, "bundle"));
  const retryEtag = mock.putRaw(bucket, "crf/models/latest.tar.gz", validRidgeTar);
  mock.setFailMode("truncate_get");
  const roundTrunc = await collectAndProject(storeA, vpsAConfig, {
    now: addHours(baseNow, 1.2),
    collect: false,
    process: false,
    projectNotifications: true,
    modelLoader: modelLoaderA,
    logger,
  });
  assert.equal(roundTrunc.status, "completed");
  assert.equal(roundTrunc.s3_sync.model_pull.status, "download_error");
  const stateAfterTrunc = await storeA.readState("s3-sync", null);
  assert.notEqual(
    stateAfterTrunc.last_processed_model_etag,
    retryEtag,
    "Transient truncated download must NOT mark ETag as processed",
  );

  // Mock S3 recovers -> next round retries the same ETag and succeeds
  mock.setFailMode(null);
  const roundRecovered = await collectAndProject(storeA, vpsAConfig, {
    now: addHours(baseNow, 1.3),
    collect: false,
    process: false,
    projectNotifications: true,
    modelLoader: modelLoaderA,
    logger,
  });
  assert.equal(roundRecovered.status, "completed");
  assert.equal(roundRecovered.s3_sync.model_pull.status, "published");
  assert.equal(roundRecovered.forecast.prediction.data.model.architecture, "ridge_logistic_hazard/1");

  // 5c. Mock S3 returning 503 -> collector still completes local prediction projection cleanly
  mock.setFailMode("503");
  const round503 = await collectAndProject(storeA, vpsAConfig, {
    now: addHours(baseNow, 1.5),
    collect: false,
    process: false,
    projectNotifications: true,
    modelLoader: modelLoaderA,
    logger,
  });
  assert.equal(round503.status, "completed");
  assert.equal(round503.s3_sync.model_pull.status, "transient_error");
  assert.ok(round503.forecast?.prediction?.record_id);
  const stateAfter503 = await storeA.readState("s3-sync", null);
  assert.equal(stateAfter503.last_error?.status, 503);
  mock.setFailMode(null);

  // 6. Append forecast-input records so both publication-events and forecast-inputs have non-zero cursors,
  //    then backup VPS A snapshot & restore on fresh VPS B via CLI, verifying cursors & zero duplicate alerts
  const backupNow = addHours(baseNow, 1.6);
  const inputStreamA = createForecastInputStream(storeA, {
    clock: () => backupNow,
  });
  const currentGateA = await inputStreamA.currentOutcomeRevisionGate();
  const sampleProbs = Array.from({ length: 168 }, (_, i) => Math.min(0.95, (i + 1) / 200));
  for (let i = 0; i < 3; i += 1) {
    const issued = addHours(baseNow, 0.1 * i).toISOString();
    const expires = addHours(baseNow, 1 + 0.1 * i).toISOString();
    const hexId = (i + 10).toString(16).padStart(64, "0");
    await inputStreamA.append({
      schema_version: "notification-forecast-input/2",
      input_id: `forecast_input_${hexId}`,
      emitted_at: issued,
      expires_at: expires,
      prediction_ref: { record_id: `pred_s3_${i}`, revision: 1 },
      prediction_hash: `sha256:${hexId}`,
      issued_at: issued,
      knowledge_cutoff: issued,
      horizon: { start: "2026-07-22T19:00:00.000Z", end: "2026-07-29T19:00:00.000Z" },
      serving_stage: "provisional",
      probabilities: sampleProbs,
      outcome_revision_gate: currentGateA,
    });
  }
  const backupRes = await backupSnapshotToS3(vpsADir, vpsAConfig, { now: backupNow });
  assert.equal(backupRes.ok, true);

  // Verify temp files were excluded from snapshot archive
  const snapInspectDir = path.join(rootTmp, "snap-inspect");
  await extractTarGzToDirectory(
    mock.objects.get(`${bucket}/crf/snapshots/state-latest.tar.gz`).body,
    snapInspectDir,
  );
  await assert.rejects(() => fs.stat(path.join(snapInspectDir, "state", "ephemeral.1234.tmp")));

  // Record exact VPS A cursors before restore
  const pubMetaA = JSON.parse(
    await fs.readFile(path.join(vpsADir, "published", "publication-events-meta.json"), "utf8"),
  );
  const inputMetaA = JSON.parse(
    await fs.readFile(path.join(vpsADir, "published", "forecast-inputs-meta.json"), "utf8"),
  );
  const pubProjA = JSON.parse(
    await fs.readFile(path.join(vpsADir, "state", "publication-projection.json"), "utf8"),
  );
  assert.ok(pubMetaA.cursor >= 1, "VPS A must have recorded publication events before restore");
  assert.ok(inputMetaA.tail_sequence >= 1, "VPS A must have recorded forecast inputs before restore");

  // Non-empty target without --force MUST be rejected
  await fs.mkdir(nonEmptyDir, { recursive: true });
  await fs.writeFile(path.join(nonEmptyDir, "keep.txt"), "do-not-overwrite", "utf8");
  const cliEnv = {
    ...process.env,
    RESET_CONFIG: cliConfigPath,
    RESET_DATA_DIR: vpsADir,
    S3_ENDPOINT: mock.endpoint,
    S3_BUCKET: bucket,
    S3_REGION: "auto",
    S3_PREFIX: prefix,
    S3_FORCE_PATH_STYLE: "true",
    S3_CREDENTIALS_FILE: credsFile,
  };

  await assert.rejects(
    () =>
      execFileAsync(
        "node",
        [path.join(projectRoot, "src", "cli.mjs"), "batch", "s3-restore", "--target", nonEmptyDir],
        { env: cliEnv },
      ),
    /not empty/,
  );
  assert.equal(await fs.readFile(path.join(nonEmptyDir, "keep.txt"), "utf8"), "do-not-overwrite");

  // With --force, non-empty target is atomically replaced
  const { stdout: forceRestoreStdout } = await execFileAsync(
    "node",
    [
      path.join(projectRoot, "src", "cli.mjs"),
      "batch",
      "s3-restore",
      "--target",
      nonEmptyDir,
      "--force",
      "--now",
      backupNow.toISOString(),
    ],
    { env: cliEnv },
  );
  assert.equal(JSON.parse(forceRestoreStdout).ok, true);
  await assert.rejects(() => fs.stat(path.join(nonEmptyDir, "keep.txt")));
  assert.ok(await fs.stat(path.join(nonEmptyDir, "published", "serving-snapshot.json")));

  // Restore onto clean VPS B directory via CLI
  const { stdout: restoreStdout } = await execFileAsync(
    "node",
    [
      path.join(projectRoot, "src", "cli.mjs"),
      "batch",
      "s3-restore",
      "--target",
      vpsBDir,
      "--now",
      backupNow.toISOString(),
    ],
    { env: cliEnv },
  );
  const restoreReport = JSON.parse(restoreStdout);
  assert.equal(restoreReport.ok, true);
  assert.equal(restoreReport.publication_cursor, pubMetaA.cursor);
  assert.equal(restoreReport.forecast_input_next_sequence, inputMetaA.next_sequence);
  assert.equal(restoreReport.forecast_input_tail_sequence, inputMetaA.tail_sequence);

  // Verify delivery/ and state/publication-projection.json survived intact
  const restoredDelivery = JSON.parse(
    await fs.readFile(path.join(vpsBDir, "delivery", "custom-state.json"), "utf8"),
  );
  assert.equal(restoredDelivery.marker, "vps-a-delivery-preserved");
  const restoredPubProj = JSON.parse(
    await fs.readFile(path.join(vpsBDir, "state", "publication-projection.json"), "utf8"),
  );
  assert.deepEqual(restoredPubProj, pubProjA);

  // Mount forecaster-web on VPS B -> immediate 200 OK on public & notification routes
  const vpsBConfig = await makeConfig(vpsBDir, { enabled: false });
  const webServer = http.createServer(
    createRequestHandler({
      publishedReader: createPublishedReader(vpsBDir),
      config: vpsBConfig,
      now: () => backupNow,
    }),
  );
  await new Promise((resolve) => webServer.listen(0, "127.0.0.1", resolve));
  t.after(() => new Promise((resolve) => webServer.close(resolve)));
  const webBase = `http://127.0.0.1:${webServer.address().port}`;

  const [healthRes, readyRes, forecastRes, eventsRes, inputsRes, calRes] = await Promise.all([
    fetch(`${webBase}/api/health`),
    fetch(`${webBase}/api/readiness`),
    fetch(`${webBase}/api/forecast/current`),
    fetch(`${webBase}/api/notifications/events`),
    fetch(`${webBase}/api/notifications/forecast-inputs`),
    fetch(`${webBase}/api/notification-preferences/calibration?horizon_hours=4`),
  ]);
  assert.equal(healthRes.status, 200);
  assert.equal(readyRes.status, 200);
  assert.equal(forecastRes.status, 200);
  assert.equal(eventsRes.status, 200);
  assert.equal(inputsRes.status, 200);
  assert.equal(calRes.status, 200);
  const eventsTail = await eventsRes.json();
  assert.equal(eventsTail.cursor, pubMetaA.cursor);
  const inputsTail = await inputsRes.json();
  assert.equal(inputsTail.cursor, inputMetaA.tail_sequence);

  // Subsequent collector tick on VPS B produces ZERO duplicate historical publication events
  const storeB = await new SqliteStore(vpsBDir).init();
  const vpsBRound = await collectAndProject(storeB, vpsBConfig, {
    now: addHours(backupNow, 1 / 6),
    collect: false,
    process: false,
    projectNotifications: true,
    logger,
  });
  assert.equal(vpsBRound.status, "completed");
  assert.equal(vpsBRound.notifications.events.length, 0);
  assert.equal(vpsBRound.notifications.cursor, pubMetaA.cursor);
  const pubMetaBAfter = JSON.parse(
    await fs.readFile(path.join(vpsBDir, "published", "publication-events-meta.json"), "utf8"),
  );
  assert.equal(pubMetaBAfter.cursor, pubMetaA.cursor);

  // Restore snapshot missing published/serving-snapshot.json -> triggers offline projection, keeps cursors intact
  await fs.rm(path.join(snapInspectDir, "published", "serving-snapshot.json"));
  const noSnapTar = await packDirectoryToTarGz(snapInspectDir);
  mock.putRaw(bucket, "crf/snapshots/state-latest.tar.gz", noSnapTar);
  const noSnapRestore = await restoreSnapshotFromS3(vpsBConfig, {
    targetDir: vpsBNoSnapDir,
    now: backupNow,
    logger,
  });
  assert.equal(noSnapRestore.ok, true);
  assert.equal(noSnapRestore.offline_projected, true);
  assert.equal(noSnapRestore.serving_snapshot_present, true);
  assert.equal(noSnapRestore.publication_cursor, pubMetaA.cursor);
  assert.equal(noSnapRestore.forecast_input_next_sequence, inputMetaA.next_sequence);

  // Verify CLI batch s3-pull-dataset works without local /data store
  const { stdout: pullDsOut } = await execFileAsync(
    "node",
    [
      path.join(projectRoot, "src", "cli.mjs"),
      "batch",
      "s3-pull-dataset",
      "--output",
      cliDatasetDir,
    ],
    {
      env: {
        ...cliEnv,
        RESET_DATA_DIR: path.join(rootTmp, "non-existent-data-dir"),
      },
    },
  );
  const pullDsReport = JSON.parse(pullDsOut);
  assert.equal(pullDsReport.ok, true);
  assert.equal(pullDsReport.manifest.schema_version, "training-bundle/1");
  await assert.rejects(() => fs.stat(path.join(rootTmp, "non-existent-data-dir")));

  // Verify CLI batch s3-push-model (storeless) & batch s3-pull-model & batch s3-push-dataset & batch s3-backup
  const { stdout: pushModelOut } = await execFileAsync(
    "node",
    [
      path.join(projectRoot, "src", "cli.mjs"),
      "batch",
      "s3-push-model",
      "--bundle",
      path.join(seedWork, "bundle"),
    ],
    {
      env: {
        ...cliEnv,
        RESET_DATA_DIR: path.join(rootTmp, "non-existent-data-dir"),
      },
    },
  );
  const pushModelReport = JSON.parse(pushModelOut);
  assert.equal(pushModelReport.ok, true);
  assert.equal(pushModelReport.key, "crf/models/latest.tar.gz");
  await assert.rejects(() => fs.stat(path.join(rootTmp, "non-existent-data-dir")));

  const { stdout: pullModelOut } = await execFileAsync(
    "node",
    [
      path.join(projectRoot, "src", "cli.mjs"),
      "batch",
      "s3-pull-model",
      "--force-provisional",
      "--now",
      addHours(backupNow, 0.3).toISOString(),
    ],
    {
      env: {
        ...cliEnv,
        RESET_DATA_DIR: vpsBDir,
      },
    },
  );
  const pullModelReport = JSON.parse(pullModelOut);
  assert.equal(pullModelReport.ok, true);
  assert.equal(pullModelReport.published, true);
  assert.equal(pullModelReport.artifact_hash, pushModelReport.artifact_hash);

  const { stdout: pushDsOut } = await execFileAsync(
    "node",
    [
      path.join(projectRoot, "src", "cli.mjs"),
      "batch",
      "s3-push-dataset",
      "--now",
      addHours(backupNow, 0.35).toISOString(),
    ],
    { env: { ...cliEnv, RESET_DATA_DIR: vpsBDir } },
  );
  assert.equal(JSON.parse(pushDsOut).ok, true);

  const { stdout: cliBackupOut } = await execFileAsync(
    "node",
    [
      path.join(projectRoot, "src", "cli.mjs"),
      "batch",
      "s3-backup",
      "--now",
      addHours(backupNow, 0.4).toISOString(),
    ],
    { env: { ...cliEnv, RESET_DATA_DIR: vpsBDir } },
  );
  assert.equal(JSON.parse(cliBackupOut).ok, true);

  // Verify contract-mismatched model rejection records ETag and avoids infinite re-download loop
  const strictConfig = await loadConfig({
    overrides: {
      runtime: {
        data_dir: vpsBDir,
        publication: { enabled: true },
        s3_sync: {
          enabled: true,
          endpoint: mock.endpoint,
          region: "auto",
          bucket,
          prefix,
          force_path_style: true,
          credentials_file: credsFile,
          request_timeout_ms: 15_000,
          model_pull_enabled: true,
          dataset_push_interval_minutes: 0,
          snapshot_push_interval_minutes: 0,
        },
      },
      model: {
        max_iterations: 450,
        minimum_outcomes: 999,
        outcome_coverage_providers: ["demo"],
      },
    },
  });
  const strictStore = await new SqliteStore(vpsBDir).init();
  const distinctBundleDir = path.join(seedWork, "bundle-strict");
  await trainModelBundleFromDataset({
    datasetDir: path.join(seedWork, "ds"),
    outputDir: distinctBundleDir,
    now: addHours(backupNow, 0.45),
  });
  const distinctTar = await packDirectoryToTarGz(distinctBundleDir);
  const strictEtag = mock.putRaw(bucket, "crf/models/latest.tar.gz", distinctTar);
  const strictRound1 = await collectAndProject(strictStore, strictConfig, {
    now: addHours(backupNow, 0.5),
    collect: false,
    process: false,
    projectNotifications: false,
    logger,
  });
  assert.equal(strictRound1.status, "completed");
  assert.equal(strictRound1.s3_sync.model_pull.status, "invalid_bundle");
  assert.match(strictRound1.s3_sync.model_pull.error, /model_contract_hash|contract/i);
  const strictState = await strictStore.readState("s3-sync", null);
  assert.equal(strictState.last_processed_model_etag, strictEtag);
});

test("S3 hardening: streaming tar order, non-empty backup guard, S3_PREFIX validation, mountpoint staging, dual Bot backup/restore, local transient/live-guard retry, and publication 105->100->101 cursor self-healing", async (t) => {
  const rootTmp = await fs.mkdtemp(path.join(os.tmpdir(), "reset-s3-hardening-"));
  const roParent = path.join(rootTmp, "ro-parent");
  t.after(async () => {
    await fs.chmod(roParent, 0o755).catch(() => {});
    await fs.rm(rootTmp, { recursive: true, force: true });
  });

  const accessKeyId = "AKIA_HARDEN";
  const secretAccessKey = "HARDEN_SECRET_9876543210";
  const bucket = "reset-hardening";
  const credsFile = path.join(rootTmp, "creds.json");
  await fs.writeFile(
    credsFile,
    JSON.stringify({ access_key_id: accessKeyId, secret_access_key: secretAccessKey }),
    { mode: 0o600 },
  );

  const mock = await startMockS3Server({
    accessKeyId,
    secretAccessKey,
    expectedRegion: "auto",
  });
  t.after(() => mock.close());

  // 1. Strict S3_PREFIX validation in Node (config & s3-client)
  for (const badPrefix of ["./crf", "crf/../other", "crf\\sub", "a//b", "..", "."]) {
    assert.throws(
      () => normalizeAndValidateS3Prefix(badPrefix),
      /Invalid S3 prefix/,
      `normalizeAndValidateS3Prefix must reject ${badPrefix}`,
    );
    await assert.rejects(
      () =>
        loadConfig({
          overrides: {
            runtime: {
              s3_sync: {
                enabled: true,
                endpoint: mock.endpoint,
                bucket,
                prefix: badPrefix,
              },
            },
          },
        }),
      /runtime\.s3_sync\.prefix/,
      `loadConfig must reject bad S3 prefix ${badPrefix}`,
    );
  }

  // 2. Pre-backup recoverability check: empty or core-missing source must fail BEFORE calling PUT
  const emptyDir = path.join(rootTmp, "empty-data");
  await fs.mkdir(emptyDir, { recursive: true });
  const emptyCoreDir = path.join(rootTmp, "empty-core-data");
  await fs.mkdir(path.join(emptyCoreDir, "state"), { recursive: true });

  const baseConfig = await loadConfig({
    overrides: {
      runtime: {
        data_dir: emptyDir,
        provisional_bootstrap: { enabled: true, minimum_outcomes: 3 },
        publication: { enabled: true },
        s3_sync: {
          enabled: true,
          endpoint: mock.endpoint,
          region: "auto",
          bucket,
          prefix: "prod/",
          credentials_file: credsFile,
          dataset_push_interval_minutes: 0,
          snapshot_push_interval_minutes: 0,
        },
      },
      model: {
        max_iterations: 450,
        minimum_outcomes: 3,
        outcome_coverage_providers: ["demo"],
      },
    },
  });
  const reqBeforeEmpty = mock.requests.length;
  await assert.rejects(
    () => backupSnapshotToS3(emptyDir, baseConfig),
    /Refusing to upload unrecoverable snapshot/,
  );
  await assert.rejects(
    () => backupSnapshotToS3(emptyCoreDir, baseConfig),
    /Refusing to upload empty snapshot/,
  );
  assert.equal(
    mock.requests.length,
    reqBeforeEmpty,
    "Invalid/empty backup must abort BEFORE issuing any S3 PUT",
  );

  // 3. Seed VPS A with multi-chunk file (> 256 KiB), dual Bot states (zh-CN + en), and verify
  //    hot-backup entry order (state/ -> ... -> bots/ -> published/ LAST)
  const now = new Date("2026-07-22T18:00:00.000Z");
  const vpsADir = path.join(rootTmp, "vps-a");
  const botZhSrc = path.join(rootTmp, "bot-zh-src");
  const botEnSrc = path.join(rootTmp, "bot-en-src");
  const vpsAConfig = await loadConfig({
    overrides: {
      runtime: {
        data_dir: vpsADir,
        provisional_bootstrap: { enabled: true, minimum_outcomes: 3 },
        publication: { enabled: true },
        s3_sync: {
          enabled: true,
          endpoint: mock.endpoint,
          region: "auto",
          bucket,
          prefix: "prod/",
          credentials_file: credsFile,
          dataset_push_interval_minutes: 0,
          snapshot_push_interval_minutes: 0,
          bot_zh_data_dir: botZhSrc,
          bot_en_data_dir: botEnSrc,
        },
      },
      model: {
        max_iterations: 450,
        minimum_outcomes: 3,
        outcome_coverage_providers: ["demo"],
        live_forecast_promotion_guard: { enabled: true },
      },
    },
  });

  const storeA = await new SqliteStore(vpsADir).init();
  await new FixtureProvider({
    items: generateDemoHistory({ now, days: 42 }),
    name: "demo",
    now: () => now,
  }).collect(storeA);
  await processRecords(storeA, vpsAConfig, { now });
  const seedWork = path.join(rootTmp, "seed-work");
  await exportTrainingBundle(storeA, vpsAConfig, { outputDir: path.join(seedWork, "ds"), now });
  await trainModelBundleFromDataset({
    datasetDir: path.join(seedWork, "ds"),
    outputDir: path.join(seedWork, "bundle"),
    now,
  });
  assert.equal(
    (await publishModelBundle(storeA, vpsAConfig, {
      bundleDir: path.join(seedWork, "bundle"),
      forceProvisional: true,
      skipLiveGuard: true,
      now,
    })).published,
    true,
  );
  await collectAndProject(storeA, vpsAConfig, {
    now,
    collect: false,
    process: false,
    projectNotifications: true,
    s3Sync: false,
    logger: silentLogger(),
  });
  // Add a > 256 KiB blob to exercise multi-chunk streaming gzip pack + unpack
  const bigBlobPayload = { blob: "x".repeat(300 * 1024) };
  await storeA.writeBlob("streaming_check", "large-entry", bigBlobPayload);

  // Seed both zh-CN and en Telegram bot state dirs with dynamic /watch subscribers
  const botZhStore = await new TelegramStateStore({ directory: botZhSrc, now: () => now }).init();
  await botZhStore.bindBotIdentity("10001", "zh-CN");
  await botZhStore.baselineEvents("42");
  await botZhStore.commitUpdateBatch({
    nextUpdateId: 7,
    subscriptionChanges: [
      {
        chatId: "90001",
        value: {
          probability_preferences: {
            schema_version: "notification-preferences/1",
            horizon_hours: 24,
            probability_threshold: 0.55,
          },
        },
      },
    ],
  });
  const botEnStore = await new TelegramStateStore({ directory: botEnSrc, now: () => now }).init();
  await botEnStore.bindBotIdentity("10002", "en");
  await botEnStore.baselineEvents("42");
  await botEnStore.commitUpdateBatch({
    nextUpdateId: 3,
    subscriptionChanges: [{ chatId: "90002", value: {} }],
  });

  const backupRes = await backupSnapshotToS3(vpsADir, vpsAConfig, { now });
  assert.equal(backupRes.ok, true);
  assert.deepEqual(backupRes.bots_backed_up, ["zh-CN", "en"]);
  assert.ok(backupRes.uncompressed_bytes > 300 * 1024);

  // Verify exact hot-backup order inside the streamed archive: state/ first, bots/ before published/, published/ LAST
  const snapObj = mock.objects.get(`${bucket}/prod/snapshots/state-latest.tar.gz`);
  const inspectDir = path.join(rootTmp, "order-inspect");
  const extractedOrder = await extractTarGzToDirectory(snapObj.body, inspectDir);
  const firstStateIdx = extractedOrder.paths.findIndex((p) => p.startsWith("state/"));
  const lastStateIdx = extractedOrder.paths.findLastIndex((p) => p.startsWith("state/"));
  const firstBotIdx = extractedOrder.paths.findIndex((p) => p.startsWith("bots/"));
  const firstPubIdx = extractedOrder.paths.findIndex((p) => p.startsWith("published/"));
  assert.ok(firstStateIdx >= 0 && firstBotIdx > lastStateIdx && firstPubIdx > firstBotIdx,
    `Expected state/ (${firstStateIdx}..${lastStateIdx}) -> bots/ (${firstBotIdx}) -> published/ (${firstPubIdx})`,
  );

  // 4. Mountpoint staging inside existing target dir (read-only parent simulates container / with mounted /data)
  const mountTarget = path.join(roParent, "data-mount");
  const botZhDst = path.join(rootTmp, "bot-zh-dst");
  const botEnDst = path.join(rootTmp, "bot-en-dst");
  await fs.mkdir(mountTarget, { recursive: true });
  await fs.chmod(roParent, 0o555); // Parent is NOT writable -> staging MUST happen inside mountTarget

  const restoreRes = await restoreSnapshotFromS3(vpsAConfig, {
    targetDir: mountTarget,
    botZhDir: botZhDst,
    botEnDir: botEnDst,
    now,
    logger: silentLogger(),
  });
  assert.equal(restoreRes.ok, true);
  assert.deepEqual(restoreRes.bots_restored, ["zh-CN", "en"]);
  // No leftover staging dirs and no stray bots/ folder inside /data
  const mountEntries = await fs.readdir(mountTarget);
  assert.equal(mountEntries.some((name) => name.startsWith(".s3-restore-")), false);
  assert.equal(mountEntries.includes("bots"), false);
  // Both Bot states restored with original subscribers intact
  const restoredZh = await new TelegramStateStore({ directory: botZhDst, now: () => now }).init();
  const restoredEn = await new TelegramStateStore({ directory: botEnDst, now: () => now }).init();
  assert.equal((await restoredZh.read()).event_cursor, "42");
  assert.equal((await restoredZh.read()).dynamic_subscriptions["90001"].probability_preferences.horizon_hours, 24);
  assert.equal((await restoredEn.read()).event_cursor, "42");
  assert.ok((await restoredEn.read()).dynamic_subscriptions["90002"]);

  // Non-empty bot target without --force must refuse overwrite
  const secondTarget = path.join(rootTmp, "vps-c-data");
  await assert.rejects(
    () =>
      restoreSnapshotFromS3(vpsAConfig, {
        targetDir: secondTarget,
        botZhDir: botZhDst,
        botEnDir: botEnDst,
        force: false,
        now,
        logger: silentLogger(),
      }),
    /Bot \(zh-CN\) restore target directory is not empty/,
  );

  // 5. Slow S3 must NOT shift local forecast cutoff/ceilHour, AND local ENOSPC / live_forecast_promotion_guard_blocked
  //    must NOT permanently lock last_processed_model_etag
  const validBundleTar = await packDirectoryToTarGz(path.join(seedWork, "bundle"));
  const candidateEtag = mock.putRaw(bucket, "prod/models/latest.tar.gz", validBundleTar);

  // 5a. Simulate ENOSPC on mkdtempFn -> returns local_error, does NOT lock ETag
  const enospcRes = await syncS3ModelPull(storeA, vpsAConfig, {
    now: addHours(now, 0.1),
    logger: silentLogger(),
    mkdtempFn: async () => {
      const err = new Error("ENOSPC: no space left on device");
      err.code = "ENOSPC";
      throw err;
    },
  });
  assert.equal(enospcRes.status, "local_error");
  assert.notEqual(
    (await storeA.readState("s3-sync", null))?.last_processed_model_etag,
    candidateEtag,
    "Local ENOSPC must NOT permanently lock candidate ETag",
  );

  // 5b. Simulate live_forecast_promotion_guard_blocked -> returns deferred, does NOT lock ETag
  const guardedConfig = await loadConfig({
    overrides: {
      runtime: {
        data_dir: vpsADir,
        provisional_bootstrap: { enabled: true, minimum_outcomes: 3 },
        s3_sync: {
          enabled: true,
          endpoint: mock.endpoint,
          region: "auto",
          bucket,
          prefix: "prod/",
          credentials_file: credsFile,
          dataset_push_interval_minutes: 0,
          snapshot_push_interval_minutes: 0,
        },
      },
      model: {
        max_iterations: 450,
        minimum_outcomes: 3,
        outcome_coverage_providers: ["demo"],
        live_forecast_promotion_guard: { enabled: true },
      },
    },
  });
  const blockedRes = await syncS3ModelPull(storeA, guardedConfig, {
    now: addHours(now, 0.15),
    logger: silentLogger(),
    assessPromotionGuard: () => ({
      passed: false,
      blockers: ["temporary_live_window_spike"],
    }),
  });
  assert.equal(blockedRes.status, "deferred");
  assert.equal(blockedRes.reason, "live_forecast_promotion_guard_blocked");
  assert.notEqual(
    (await storeA.readState("s3-sync", null))?.last_processed_model_etag,
    candidateEtag,
    "live_forecast_promotion_guard_blocked must NOT permanently lock candidate ETag",
  );

  // Next cycle when live guard passes -> retries the exact same ETag and publishes!
  // Also prove S3 runs AFTER local forecast using a monotonic clock that jumps across an hour boundary during S3!
  let tickClock = new Date("2026-07-22T18:59:50.000Z"); // 10s before 19:00 UTC boundary!
  let snapshotCutoffWhenS3Called = null;
  const timingClient = createS3Client({
    endpoint: mock.endpoint,
    region: "auto",
    bucket,
    credentialsFile: credsFile,
    fetchFn: async (url, init) => {
      // Capture serving-snapshot.json BEFORE S3 responds: local forecast must ALREADY be on disk at 18:59:50!
      if (!snapshotCutoffWhenS3Called) {
        const currentSnap = await storeA.readPublishedJson("serving-snapshot", null);
        snapshotCutoffWhenS3Called = currentSnap?.prediction?.data?.knowledge_cutoff ?? null;
        // Simulate 45s slow S3 pushing wall clock across 19:00 UTC boundary
        tickClock = new Date("2026-07-22T19:00:35.000Z");
      }
      return fetch(url, init);
    },
  });
  const postOrderRound = await collectAndProject(storeA, guardedConfig, {
    clock: () => new Date(tickClock),
    collect: false,
    process: false,
    projectNotifications: false,
    s3Client: timingClient,
    assessPromotionGuard: () => ({ passed: true, blockers: [] }),
    logger: silentLogger(),
  });
  assert.equal(
    snapshotCutoffWhenS3Called,
    "2026-07-22T18:59:50.000Z",
    "Local forecast MUST be written on time BEFORE S3 is contacted",
  );
  assert.equal(postOrderRound.s3_sync.model_pull.status, "published");
  assert.equal(
    (await storeA.readState("s3-sync", null))?.last_processed_model_etag,
    candidateEtag,
  );

  // 6. Publication stream 105 -> 100 -> new event 101 cursor rollback self-healing
  const pubDir = path.join(rootTmp, "pub-rollback-data");
  const pubBotDir = path.join(rootTmp, "pub-rollback-bot");
  const pubStore = await new SqliteStore(pubDir).init();
  const ledger = createPublicationLedger(pubStore);

  const makePubCandidate = (idx) => {
    const emittedAt = new Date(Date.UTC(2026, 6, 22, 18, 0, idx)).toISOString();
    const expiresAt = new Date(Date.UTC(2026, 6, 23, 18, 0, idx)).toISOString();
    const idHex = crypto.createHash("sha256").update(`rollback-ev-${idx}`).digest("hex");
    const candidate = {
      schema_version: "publication-event/1",
      event_id: `pub_${idHex}`,
      event_type: "outcome.reset_confirmed.v1",
      entity_key: `outcome:rollback-${idx}`,
      topic: "outcome",
      experimental: false,
      emitted_at: emittedAt,
      expires_at: expiresAt,
      supersedes_event_id: null,
      policy: {
        version: "publication-policy/2",
        hash: `sha256:${"a".repeat(64)}`,
      },
      source: {
        prediction_ref: null,
        signal_ref: null,
        outcome_ref: { record_id: `out_${idx}`, revision: 1 },
        verification_ref: { record_id: `obs_${idx}`, revision: 1 },
      },
      report: {
        default_delivery: true,
        serving_stage: "provisional",
        summary: `Reset #${idx} confirmed`,
      },
      title: `Codex reset confirmed #${idx}`,
      summary: `Confirmed platform reset #${idx}`,
      url: "https://codexreset.example/accuracy",
      notification: {
        title: `Codex reset confirmed #${idx}`,
        body: `Confirmed platform reset #${idx}`,
        url: "https://codexreset.example/accuracy",
        tag: `outcome-rollback-${idx}`,
      },
    };
    candidate.delivery_key = publicationDeliveryKey(candidate);
    return candidate;
  };

  for (let i = 1; i <= 100; i += 1) {
    await ledger.append(makePubCandidate(i));
  }
  assert.equal(await ledger.getCursor(), 100);

  const pubWebConfig = await loadConfig({
    overrides: { runtime: { data_dir: pubDir, public_base_url: "https://codexreset.example" } },
  });
  const pubServer = http.createServer(
    createRequestHandler({
      publishedReader: createPublishedReader(pubDir),
      config: pubWebConfig,
      now: () => new Date("2026-07-22T18:30:00.000Z"),
    }),
  );
  await new Promise((resolve) => pubServer.listen(0, "127.0.0.1", resolve));
  t.after(() => new Promise((resolve) => pubServer.close(resolve)));
  const pubBase = `http://127.0.0.1:${pubServer.address().port}`;

  // Invalid syntax still returns 400
  assert.equal((await fetch(`${pubBase}/api/notifications/events?after=-1`)).status, 400);
  assert.equal((await fetch(`${pubBase}/api/notifications/events?after=abc`)).status, 400);

  // Ahead-of-tail (105 > 100) returns explicit 409 with tail_sequence=100
  const aheadRes = await fetch(`${pubBase}/api/notifications/events?after=105`);
  assert.equal(aheadRes.status, 409);
  const aheadBody = await aheadRes.json();
  assert.equal(aheadBody.error, "publication_cursor_reset_required");
  assert.equal(aheadBody.reason, "ahead_of_tail");
  assert.equal(aheadBody.cursor, 100);
  assert.equal(aheadBody.tail_sequence, 100);
  assert.equal(aheadBody.next_cursor, "100");
  assert.equal(aheadBody.has_more, false);

  // Bot retained cursor 105 + dynamic subscriber 77777 (subscribed at 17:00Z) after /data rolled back to 100
  let botClock = new Date("2026-07-22T17:00:00.000Z");
  const pubBotState = await new TelegramStateStore({
    directory: pubBotDir,
    now: () => botClock,
  }).init();
  await pubBotState.bindBotIdentity("20001", "en");
  await pubBotState.baselineEvents("105");
  await pubBotState.commitUpdateBatch({
    nextUpdateId: 1,
    subscriptionChanges: [{ chatId: "77777", value: {} }],
  });
  botClock = new Date("2026-07-22T18:30:00.000Z");

  const botRuntime = new TelegramBotRuntime({
    config: {
      locale: "en",
      displayTimeZone: "UTC",
      forecasterPublicBaseUrl: "https://codexreset.example/en",
      adminUserIds: new Set(["1"]),
      blockedUserIds: new Set(),
      allowedGroupChatIds: new Set(),
      staticNotificationChatIds: new Set(),
      staticExperimentalChatIds: new Set(),
      commandRateLimit: 12,
      commandRateWindowSeconds: 60,
    },
    telegram: {
      async sendMessage() {
        return { message_id: 1 };
      },
    },
    forecaster: new ForecasterClient({ apiBase: pubBase }),
    stateStore: pubBotState,
    now: () => botClock,
  });

  // First poll sees 409 -> resets cursor silently to 100 while preserving subscriber 77777
  const resetPoll = await botRuntime.pollEventsOnce();
  assert.equal(resetPoll.reset, true);
  assert.equal(resetPoll.jobs, 0);
  const stateAfterReset = await pubBotState.read();
  assert.equal(stateAfterReset.event_cursor, "100");
  assert.ok(stateAfterReset.dynamic_subscriptions["77777"], "Dynamic subscribers must be preserved");

  // New event 101 arrives -> next poll delivers to subscriber 77777 and advances cursor to 101!
  await ledger.append(makePubCandidate(101));
  const nextPoll = await botRuntime.pollEventsOnce();
  assert.equal(nextPoll.baseline, false);
  assert.equal(nextPoll.events, 1);
  assert.equal(nextPoll.jobs, 1);
  const stateAfter101 = await pubBotState.read();
  assert.equal(stateAfter101.event_cursor, "101");
  assert.equal(stateAfter101.outbox.length, 1);
  assert.equal(stateAfter101.outbox[0].chat_id, "77777");
});

test("S3 final convergence: core-only non-empty backup guard, multi-target staged restore + rollback, and non-blocking single-flight background S3 scheduler", async (t) => {
  const rootTmp = await fs.mkdtemp(path.join(os.tmpdir(), "reset-s3-converge-"));
  t.after(() => fs.rm(rootTmp, { recursive: true, force: true }));

  const credentials = {
    accessKeyId: "CONVERGEKEY",
    secretAccessKey: "converge-secret-value",
  };
  const mockS3 = await startMockS3Server(credentials);
  t.after(() => mockS3.close());
  const s3Cfg = await loadConfig({
    overrides: {
      runtime: {
        data_dir: path.join(rootTmp, "core-data"),
        s3_sync: {
          enabled: true,
          endpoint: mockS3.endpoint,
          region: "auto",
          bucket: "converge-bucket",
          prefix: "cvg/",
          force_path_style: true,
        },
      },
    },
  });
  const s3Client = createS3Client({
    endpoint: mockS3.endpoint,
    region: "auto",
    bucket: "converge-bucket",
    forcePathStyle: true,
    credentials,
  });

  // 1. Core volume non-empty count: empty /data (even with empty core subdirs!)
  //    + non-empty Bot dirs MUST fail BEFORE PUT and never overwrite existing snapshot.
  const goodSnapBuf = Buffer.from("existing-good-snapshot");
  await s3Client.putObject("cvg/snapshots/state-latest.tar.gz", goodSnapBuf);

  const emptyCoreDir = path.join(rootTmp, "empty-core-with-bots");
  await fs.mkdir(path.join(emptyCoreDir, "canonical"), { recursive: true });
  await fs.mkdir(path.join(emptyCoreDir, "published"), { recursive: true });
  await fs.mkdir(path.join(emptyCoreDir, "state"), { recursive: true });
  const nonEmptyBotZh = path.join(rootTmp, "non-empty-bot-zh");
  const nonEmptyBotEn = path.join(rootTmp, "non-empty-bot-en");
  await fs.mkdir(nonEmptyBotZh, { recursive: true });
  await fs.mkdir(nonEmptyBotEn, { recursive: true });
  await fs.writeFile(path.join(nonEmptyBotZh, "state.json"), '{"locale":"zh-CN"}\n');
  await fs.writeFile(path.join(nonEmptyBotEn, "state.json"), '{"locale":"en"}\n');

  await assert.rejects(
    backupSnapshotToS3(emptyCoreDir, s3Cfg, {
      client: s3Client,
      botZhDir: nonEmptyBotZh,
      botEnDir: nonEmptyBotEn,
    }),
    /zero packable core runtime files/i,
  );
  const untouched = await s3Client.getObject("cvg/snapshots/state-latest.tar.gz");
  assert.deepEqual(untouched.body, goodSnapBuf, "Existing good snapshot must stay untouched");

  // 2. Multi-target restore: stage ALL targets before swapping + roll back siblings on failure
  const srcData = path.join(rootTmp, "src-data");
  await fs.mkdir(path.join(srcData, "state"), { recursive: true });
  await fs.mkdir(path.join(srcData, "canonical"), { recursive: true });
  await fs.mkdir(path.join(srcData, "published"), { recursive: true });
  await fs.writeFile(path.join(srcData, "state", "marker.json"), '{"version":"new-from-s3"}\n');
  await fs.writeFile(path.join(srcData, "published", "publication-events-meta.json"), '{"cursor":42}\n');
  const backupOk = await backupSnapshotToS3(srcData, s3Cfg, {
    client: s3Client,
    botZhDir: nonEmptyBotZh,
    botEnDir: nonEmptyBotEn,
  });
  assert.equal(backupOk.ok, true);
  assert.equal(backupOk.core_files, 2);
  assert.equal(backupOk.bot_files, 2);

  // Prepare pre-existing target dirs with sentinel "old-local" files
  const tgtData = path.join(rootTmp, "tgt-data");
  const tgtBotZh = path.join(rootTmp, "tgt-bot-zh");
  const tgtBotEn = path.join(rootTmp, "tgt-bot-en");
  await fs.mkdir(path.join(tgtData, "state"), { recursive: true });
  await fs.mkdir(tgtBotZh, { recursive: true });
  await fs.mkdir(tgtBotEn, { recursive: true });
  await fs.writeFile(path.join(tgtData, "state", "marker.json"), '{"version":"old-local"}\n');
  await fs.writeFile(path.join(tgtBotZh, "state.json"), '{"locale":"old-zh"}\n');
  await fs.writeFile(path.join(tgtBotEn, "state.json"), '{"locale":"old-en"}\n');

  // 2a. Read-only Bot mount fails in staging BEFORE swapping /data or zh-CN bot
  if (typeof process.getuid === "function" && process.getuid() !== 0) {
    await fs.chmod(tgtBotEn, 0o555);
    t.after(() => fs.chmod(tgtBotEn, 0o755).catch(() => {}));
    await assert.rejects(
      restoreSnapshotFromS3(s3Cfg, {
        targetDir: tgtData,
        botZhDir: tgtBotZh,
        botEnDir: tgtBotEn,
        force: true,
        client: s3Client,
      }),
      /EACCES|EROFS|permission denied/i,
    );
    await fs.chmod(tgtBotEn, 0o755);
    assert.equal(
      await fs.readFile(path.join(tgtData, "state", "marker.json"), "utf8"),
      '{"version":"old-local"}\n',
      "/data must remain completely untouched when bot-en mount is read-only",
    );
    assert.equal(
      await fs.readFile(path.join(tgtBotZh, "state.json"), "utf8"),
      '{"locale":"old-zh"}\n',
      "bot-zh must remain completely untouched when bot-en mount is read-only",
    );
  }

  // 2b. Mid-swap error on target #3 (bot:en) AFTER /data and bot:zh-CN swapped -> rolls back BOTH!
  const swapOrder = [];
  await assert.rejects(
    restoreSnapshotFromS3(s3Cfg, {
      targetDir: tgtData,
      botZhDir: tgtBotZh,
      botEnDir: tgtBotEn,
      force: true,
      client: s3Client,
      beforeSwap(plan) {
        swapOrder.push(plan.label);
        if (plan.label === "bot:en") {
          throw new Error("simulated mid-swap I/O failure on bot:en");
        }
      },
    }),
    /simulated mid-swap I\/O failure on bot:en/,
  );
  assert.deepEqual(swapOrder, ["data", "bot:zh-CN", "bot:en"]);
  assert.equal(
    await fs.readFile(path.join(tgtData, "state", "marker.json"), "utf8"),
    '{"version":"old-local"}\n',
    "/data must be rolled back after sibling swap failure",
  );
  assert.equal(
    await fs.readFile(path.join(tgtBotZh, "state.json"), "utf8"),
    '{"locale":"old-zh"}\n',
    "bot:zh-CN must be rolled back after sibling swap failure",
  );
  assert.equal(
    await fs.readFile(path.join(tgtBotEn, "state.json"), "utf8"),
    '{"locale":"old-en"}\n',
  );
  for (const checkDir of [tgtData, tgtBotZh, tgtBotEn]) {
    const leftover = (await fs.readdir(checkDir)).filter((n) => n.startsWith(".s3-restore-"));
    assert.deepEqual(leftover, [], `Zero staging/rollback leftovers in ${checkDir}`);
  }

  // 3. Scheduler: local 10m cadence never blocked by slow S3; single-flight skips
  //    overlapping S3 triggers; model activation re-projection serializes with main
  //    run; waitForIdle() waits for in-flight background S3 on SIGTERM.
  const schedStore = await new SqliteStore(path.join(rootTmp, "sched-data")).init();
  const schedConfig = await loadConfig({
    overrides: {
      runtime: {
        data_dir: schedStore.root,
        run_on_start: false,
        scheduler_interval_minutes: 10,
        s3_sync: {
          enabled: true,
          endpoint: mockS3.endpoint,
          bucket: "converge-bucket",
        },
      },
    },
  });

  let releaseSlowS3;
  const slowS3Gate = new Promise((resolve) => {
    releaseSlowS3 = resolve;
  });
  let s3Invocations = 0;
  let localRunCount = 0;
  let reprojectCount = 0;
  let activeRuns = 0;
  let maxConcurrentRuns = 0;
  let s3Done = false;

  const scheduler = startScheduler({
    store: schedStore,
    config: schedConfig,
    now: () => new Date("2026-07-22T18:30:00.000Z"),
    logger: { info() {}, warn() {}, error() {} },
    heartbeatIntervalMs: 0,
    keepAlive: false,
    run: async (_store, _cfg, opts) => {
      assert.equal(opts.s3Sync, false, "Scheduler local round must never block on inline S3");
      activeRuns += 1;
      maxConcurrentRuns = Math.max(maxConcurrentRuns, activeRuns);
      try {
        await new Promise((resolve) => setTimeout(resolve, 25));
        if (opts.collect === false && opts.process === false) {
          reprojectCount += 1;
        } else {
          localRunCount += 1;
        }
        return {
          status: "completed",
          forecast: { prediction: { record_id: `pred_${localRunCount}_${reprojectCount}` } },
          runtime_state: { last_run_duration_ms: 25, last_model_version: "v-new" },
        };
      } finally {
        activeRuns -= 1;
      }
    },
    runS3Sync: async (_store, _cfg, { onModelActivated }) => {
      s3Invocations += 1;
      await slowS3Gate;
      await onModelActivated({ status: "published" });
      s3Done = true;
      return { model_pull: { status: "published" }, dataset: { status: "skipped" }, snapshot: { status: "skipped" } };
    },
  });

  // Round 1 finishes locally without waiting on slowS3Gate and arms nextRunAt
  await scheduler.runNow();
  assert.equal(localRunCount, 1);
  assert.equal(scheduler.running, false);
  assert.ok(scheduler.nextRunAt, "Next 10-minute timer must already be scheduled");
  assert.equal(scheduler.s3SyncRunning, true, "Background S3 must be running in flight");
  assert.equal(s3Invocations, 1);

  // Round 2 runs immediately while S3 #1 is STILL blocked, and single-flight skips a 2nd S3 run
  await scheduler.runNow();
  assert.equal(localRunCount, 2);
  assert.equal(s3Invocations, 1, "Single-flight must skip launching overlapping S3 sync");
  assert.equal(s3Done, false);

  // Trigger Round 3 concurrently with releasing S3 -> onModelActivated must serialize cleanly (maxConcurrentRuns === 1)
  const round3Promise = scheduler.runNow();
  releaseSlowS3();
  await round3Promise;

  // SIGTERM path: stop() + waitForIdle() MUST wait for in-flight S3 and its re-projection to complete
  scheduler.stop();
  await scheduler.waitForIdle();
  assert.equal(s3Done, true, "waitForIdle must wait until in-flight background S3 finishes");
  assert.equal(reprojectCount, 1, "Model activation re-projection must complete cleanly");
  assert.equal(maxConcurrentRuns, 1, "Main round and model-activation re-projection must never overlap");
  assert.equal(scheduler.s3SyncRunning, false);
});

test("S3 online SQLite hot backup captures committed WAL writes cleanly with zero sidecars and restore rejects corrupt SQLite before swapping", async (t) => {
  const rootTmp = await fs.mkdtemp(path.join(os.tmpdir(), "reset-s3-sqlite-hot-"));
  t.after(() => fs.rm(rootTmp, { recursive: true, force: true }));

  const mock = await startMockS3Server();
  t.after(() => mock.close());

  const credFile = path.join(rootTmp, "s3.creds");
  await fs.writeFile(
    credFile,
    `access_key_id=AKIA_TEST_KEY\nsecret_access_key=SECRET_TEST_KEY_0123456789\n`,
    { mode: 0o600 },
  );

  const liveDir = path.join(rootTmp, "live-data");
  const restoreDir = path.join(rootTmp, "restored-data");
  const inspectDir = path.join(rootTmp, "inspect-tar");
  const now = new Date("2026-07-22T18:00:00.000Z");
  const cfg = await loadConfig({
    overrides: {
      runtime: {
        data_dir: liveDir,
        s3_sync: {
          enabled: true,
          endpoint: mock.endpoint,
          bucket: "hot-bucket",
          prefix: "crf",
          region: "auto",
          credentials_file: credFile,
          force_path_style: true,
          snapshot_push_interval_minutes: 0,
        },
      },
      model: { outcome_coverage_providers: ["demo"] },
    },
  });

  // Open a live writable SqliteStore and keep it OPEN in WAL mode while writing
  const liveStore = await new SqliteStore(liveDir, { logger: silentLogger() }).init();
  t.after(() => liveStore.close());
  await new FixtureProvider({
    items: generateDemoHistory({ now, days: 28 }),
    name: "demo",
    now: () => now,
  }).collect(liveStore);
  await processRecords(liveStore, cfg, { now });
  await liveStore.writeState("collector-runtime", {
    last_status: "completed",
    last_success_at: now.toISOString(),
  });
  await liveStore.writePublishedJson("serving-snapshot.json", {
    schema_version: "serving-snapshot/2",
    materialized_at: now.toISOString(),
  });

  // Confirm live WAL sidecar exists while writer stays open
  const liveCanonicalFiles = await fs.readdir(path.join(liveDir, "canonical"));
  assert.ok(liveCanonicalFiles.includes("canonical.sqlite"));
  assert.ok(
    liveCanonicalFiles.some((name) => name.endsWith("-wal")),
    "Active WAL writer should have a live -wal sidecar during online hot backup",
  );

  const expectedRawCount = (await liveStore.all("raw_observation", { latestOnly: false })).length;
  assert.ok(expectedRawCount > 0);

  // Trigger online backup while liveStore remains open (with concurrent read/write pressure)
  const backupResult = await backupSnapshotToS3(liveDir, cfg, {
    now,
  });
  assert.equal(backupResult.ok, true);

  // Inspect the uploaded tar.gz archive
  const archiveObj = mock.objects.get("hot-bucket/crf/snapshots/state-latest.tar.gz");
  assert.ok(archiveObj?.body);
  const extractedEntries = await extractTarGzToDirectory(archiveObj.body, inspectDir);
  const paths = extractedEntries.paths;

  assert.ok(paths.includes("canonical/canonical.sqlite"), "Archive must include canonical/canonical.sqlite");
  assert.equal(
    paths.some((p) => /-wal$|-shm$|-journal$/.test(p)),
    false,
    "Archive must contain ZERO SQLite WAL/SHM/journal sidecar files",
  );
  // Streaming order preserved: state/ before canonical/ before published/
  const firstState = paths.findIndex((p) => p.startsWith("state/"));
  const firstCanonical = paths.findIndex((p) => p.startsWith("canonical/"));
  const firstPublished = paths.findIndex((p) => p.startsWith("published/"));
  assert.ok(firstState >= 0 && firstCanonical > firstState && firstPublished > firstCanonical);

  // Extracted SQLite DB must be valid single-file DELETE-mode DB readable in 0o555 dir
  const inspectCanonicalDir = path.join(inspectDir, "canonical");
  const inspectDbPath = path.join(inspectCanonicalDir, "canonical.sqlite");
  await fs.chmod(inspectDbPath, 0o444);
  await fs.chmod(inspectCanonicalDir, 0o555);
  try {
    const inspectRo = await new SqliteStore(inspectDir, {
      readOnly: true,
      logger: silentLogger(),
    }).init();
    try {
      assert.equal(inspectRo.quickCheck().ok, true);
      assert.equal(
        (await inspectRo.all("raw_observation", { latestOnly: false })).length,
        expectedRawCount,
      );
    } finally {
      inspectRo.close();
    }
  } finally {
    await fs.chmod(inspectCanonicalDir, 0o755).catch(() => {});
    await fs.chmod(inspectDbPath, 0o644).catch(() => {});
  }

  // Restore cleanly into restoreDir
  const restoreRes = await restoreSnapshotFromS3(cfg, {
    targetDir: restoreDir,
    now,
    logger: silentLogger(),
  });
  assert.equal(restoreRes.ok, true);
  const restoredStore = await new SqliteStore(restoreDir, { logger: silentLogger() }).init();
  t.after(() => restoredStore.close());
  assert.equal(
    (await restoredStore.all("raw_observation", { latestOnly: false })).length,
    expectedRawCount,
  );
  restoredStore.close();

  // Corrupt canonical.sqlite inside archive -> restoreSnapshotFromS3 MUST reject BEFORE touching live restoreDir!
  const corruptStage = path.join(rootTmp, "corrupt-stage");
  await extractTarGzToDirectory(archiveObj.body, corruptStage);
  await fs.writeFile(
    path.join(corruptStage, "canonical", "canonical.sqlite"),
    "NOT A VALID SQLITE FILE CORRUPTED BYTES",
    "utf8",
  );
  const corruptTar = await packDirectoryToTarGz(corruptStage);
  mock.putRaw("hot-bucket", "crf/snapshots/state-latest.tar.gz", corruptTar);

  await assert.rejects(
    () =>
      restoreSnapshotFromS3(cfg, {
        targetDir: restoreDir,
        now,
        logger: silentLogger(),
      }),
    /SQLite|malformed|not a database|quick_check|corrupt|invalid/i,
  );

  // Verify original restoreDir remained 100% intact after failed restore
  const stillIntact = await new SqliteStore(restoreDir, {
    readOnly: true,
    logger: silentLogger(),
  }).init();
  try {
    assert.equal(stillIntact.quickCheck().ok, true);
    assert.equal(
      (await stillIntact.all("raw_observation", { latestOnly: false })).length,
      expectedRawCount,
    );
  } finally {
    stillIntact.close();
  }
});

test("S3 hot backup orders SQLite freeze before canonical/blobs (preventing dangling blob refs) and stages temp DB inside dataDir", async (t) => {
  const rootTmp = await fs.mkdtemp(path.join(os.tmpdir(), "reset-s3-blob-order-"));
  t.after(() => fs.rm(rootTmp, { recursive: true, force: true }));

  const mock = await startMockS3Server();
  t.after(() => mock.close());

  const credFile = path.join(rootTmp, "s3.creds");
  await fs.writeFile(
    credFile,
    `access_key_id=AKIA_TEST_KEY\nsecret_access_key=SECRET_TEST_KEY_0123456789\n`,
    { mode: 0o600 },
  );

  const liveDir = path.join(rootTmp, "live-data");
  const inspectDir = path.join(rootTmp, "inspect-tar");
  const restoreDir = path.join(rootTmp, "restored-data");
  const now = new Date("2026-07-22T18:00:00.000Z");
  const cfg = await loadConfig({
    overrides: {
      runtime: {
        data_dir: liveDir,
        s3_sync: {
          enabled: true,
          endpoint: mock.endpoint,
          bucket: "order-bucket",
          prefix: "crf",
          region: "auto",
          credentials_file: credFile,
          force_path_style: true,
          snapshot_push_interval_minutes: 0,
        },
      },
    },
  });

  const writerA = await new SqliteStore(liveDir, { logger: silentLogger() }).init();
  const writerB = await new SqliteStore(liveDir, { logger: silentLogger() }).init();
  t.after(() => {
    writerA.close();
    writerB.close();
  });

  await writerA.writeState("collector-runtime", { last_status: "completed" });
  const initialBlobRef = await writerA.writeBlob("x-raw", "initial", { id: "init-1" });
  await writerA.append(
    rawObservationFromItem(
      {
        provider_item_id: "2000000000000000801",
        canonical_url: "https://x.com/thsottiaux/status/2000000000000000801",
        published_at: "2026-07-22T17:00:00.000Z",
        author: { identity_id: "person_tibo_sottiaux", display_handle: "@thsottiaux" },
        content: { media_type: "text/plain", text: "Initial post." },
      },
      {
        providerName: "rsshub_x_timeline",
        providerVersion: "0.8.0",
        config: { test: true },
        firstSeenAt: "2026-07-22T17:01:00.000Z",
        fetchedAt: "2026-07-22T17:01:00.000Z",
        rawPayloadRef: initialBlobRef,
      },
    ),
  );
  await writerA.writePublishedJson("serving-snapshot.json", {
    schema_version: "serving-snapshot/2",
    materialized_at: now.toISOString(),
  });

  // Simulate concurrent writerB writing a brand-new blob + raw_observation right
  // before SQLite backup() runs (after state/delivery/models are packed).
  let concurrentBlobRef = null;
  let concurrentObsId = null;
  const backupRes = await backupSnapshotToS3(liveDir, cfg, {
    now,
    async beforeSqliteBackup() {
      concurrentBlobRef = await writerB.writeBlob("x-raw", "concurrent", {
        id: "concurrent-2",
        payload: "must-not-dangle",
      });
      const obs = rawObservationFromItem(
        {
          provider_item_id: "2000000000000000802",
          canonical_url: "https://x.com/thsottiaux/status/2000000000000000802",
          published_at: "2026-07-22T17:50:00.000Z",
          author: { identity_id: "person_tibo_sottiaux", display_handle: "@thsottiaux" },
          content: { media_type: "text/plain", text: "Concurrent post." },
        },
        {
          providerName: "rsshub_x_timeline",
          providerVersion: "0.8.0",
          config: { test: true },
          firstSeenAt: "2026-07-22T17:51:00.000Z",
          fetchedAt: "2026-07-22T17:51:00.000Z",
          rawPayloadRef: concurrentBlobRef,
        },
      );
      concurrentObsId = obs.record_id;
      await writerB.append(obs);
    },
  });
  assert.equal(backupRes.ok, true);

  // Verify zero .tmp-s3-sqlite-backup-* leftovers inside liveDir
  const liveEntries = await fs.readdir(liveDir);
  assert.deepEqual(
    liveEntries.filter((name) => name.startsWith(".tmp-s3-sqlite-backup-")),
    [],
  );

  // Inspect tar entry order: state/ < canonical/canonical.sqlite < canonical/blobs/... < published/
  const archiveObj = mock.objects.get("order-bucket/crf/snapshots/state-latest.tar.gz");
  const extracted = await extractTarGzToDirectory(archiveObj.body, inspectDir);
  const paths = extracted.paths;
  const idxState = paths.findIndex((p) => p.startsWith("state/"));
  const idxSqlite = paths.indexOf("canonical/canonical.sqlite");
  const idxFirstBlob = paths.findIndex((p) => p.startsWith("canonical/blobs/"));
  const idxPublished = paths.findIndex((p) => p.startsWith("published/"));
  assert.ok(idxState >= 0 && idxSqlite > idxState, "state/ must precede canonical/canonical.sqlite");
  assert.ok(
    idxFirstBlob > idxSqlite,
    "canonical/blobs/ must be packed AFTER frozen canonical/canonical.sqlite",
  );
  assert.ok(idxPublished > idxFirstBlob, "published/ must be packed LAST");

  // Restore and verify concurrent record AND its referenced blob both resolve cleanly!
  await restoreSnapshotFromS3(cfg, {
    targetDir: restoreDir,
    now,
    logger: silentLogger(),
  });
  const restored = await new SqliteStore(restoreDir, {
    readOnly: true,
    logger: silentLogger(),
  }).init();
  t.after(() => restored.close());
  const restoredObs = await restored.all("raw_observation");
  const concurrentRow = restoredObs.find((r) => r.record_id === concurrentObsId);
  assert.ok(concurrentRow, "Concurrently committed raw_observation must be in restored DB");
  assert.equal(concurrentRow.data.content.raw_payload_ref, concurrentBlobRef);
  const blobPayload = await restored.readBlob(concurrentRow.data.content.raw_payload_ref);
  assert.equal(blobPayload.payload, "must-not-dangle");
});

test("restoreSnapshotFromS3 rejects SQLite missing core tables and rolls back on post-swap corrupt published JSON or projection failure", async (t) => {
  const rootTmp = await fs.mkdtemp(path.join(os.tmpdir(), "reset-s3-guards-"));
  t.after(() => fs.rm(rootTmp, { recursive: true, force: true }));

  const mock = await startMockS3Server();
  t.after(() => mock.close());

  const credFile = path.join(rootTmp, "s3.creds");
  await fs.writeFile(
    credFile,
    `access_key_id=AKIA_TEST_KEY\nsecret_access_key=SECRET_TEST_KEY_0123456789\n`,
    { mode: 0o600 },
  );

  const cfg = await loadConfig({
    overrides: {
      runtime: {
        data_dir: path.join(rootTmp, "target"),
        s3_sync: {
          enabled: true,
          endpoint: mock.endpoint,
          bucket: "guard-bucket",
          prefix: "crf",
          region: "auto",
          credentials_file: credFile,
          force_path_style: true,
        },
      },
    },
  });

  // Prepare an existing target directory + sibling bot directory with sentinel data
  const tgtData = path.join(rootTmp, "target");
  const tgtBotZh = path.join(rootTmp, "target-bot-zh");
  const origStore = await new SqliteStore(tgtData, { logger: silentLogger() }).init();
  await origStore.writeState("sentinel", { keep: "original-data" });
  origStore.close();
  await fs.mkdir(tgtBotZh, { recursive: true });
  await fs.writeFile(path.join(tgtBotZh, "state.json"), '{"keep":"original-bot"}\n', "utf8");

  const assertOriginalsIntact = async (label) => {
    assert.equal(
      await fs.readFile(path.join(tgtData, "state", "sentinel.json"), "utf8"),
      '{\n  "keep": "original-data"\n}\n',
      `${label}: /data must be intact`,
    );
    assert.equal(
      await fs.readFile(path.join(tgtBotZh, "state.json"), "utf8"),
      '{"keep":"original-bot"}\n',
      `${label}: bot-zh must be intact`,
    );
    for (const d of [tgtData, tgtBotZh]) {
      const leftovers = (await fs.readdir(d)).filter((n) => n.startsWith(".s3-restore-"));
      assert.deepEqual(leftovers, [], `${label}: zero .s3-restore-* leftovers in ${d}`);
    }
  };

  // 1. SQLite archive missing required schema tables -> MUST reject before swapping
  const badSchemaStage = path.join(rootTmp, "bad-schema-archive");
  await fs.mkdir(path.join(badSchemaStage, "canonical"), { recursive: true });
  const badDb = new DatabaseSync(path.join(badSchemaStage, "canonical", "canonical.sqlite"));
  badDb.exec("CREATE TABLE dummy_only (id INTEGER PRIMARY KEY);");
  badDb.close();
  mock.putRaw(
    "guard-bucket",
    "crf/snapshots/state-latest.tar.gz",
    await packDirectoryToTarGz(badSchemaStage),
  );
  await assert.rejects(
    () =>
      restoreSnapshotFromS3(cfg, {
        targetDir: tgtData,
        botZhDir: tgtBotZh,
        force: true,
        logger: silentLogger(),
      }),
    /missing required schema table\(s\):.*canonical_records/,
  );
  await assertOriginalsIntact("missing schema tables rejection");

  // 3. Archive with valid SQLite + bot state + CORRUPT published/serving-snapshot.json
  //    -> MUST fail BEFORE commit() and roll back BOTH /data and bot-zh!
  const corruptPubStage = path.join(rootTmp, "corrupt-pub-archive");
  const tmpStore = await new SqliteStore(corruptPubStage, { logger: silentLogger() }).init();
  await tmpStore.writeState("sentinel", { keep: "new-should-rollback" });
  tmpStore.close();
  await fs.mkdir(path.join(corruptPubStage, "published"), { recursive: true });
  await fs.writeFile(
    path.join(corruptPubStage, "published", "serving-snapshot.json"),
    '{"schema_version": "serving-snapshot/2", BROKEN_JSON',
    "utf8",
  );
  await fs.mkdir(path.join(corruptPubStage, "bots", "zh-CN"), { recursive: true });
  await fs.writeFile(
    path.join(corruptPubStage, "bots", "zh-CN", "state.json"),
    '{"keep":"new-bot-should-rollback"}\n',
    "utf8",
  );
  mock.putRaw(
    "guard-bucket",
    "crf/snapshots/state-latest.tar.gz",
    await packDirectoryToTarGz(corruptPubStage),
  );
  await assert.rejects(
    () =>
      restoreSnapshotFromS3(cfg, {
        targetDir: tgtData,
        botZhDir: tgtBotZh,
        force: true,
        logger: silentLogger(),
      }),
    /Corrupt JSON in restored published\/serving-snapshot\.json/,
  );
  await assertOriginalsIntact("corrupt published/serving-snapshot.json rollback");

  // 4. Archive missing serving-snapshot.json (triggers offline projection) where
  //    offline projection throws -> MUST roll back BOTH /data and bot-zh cleanly!
  await fs.rm(path.join(corruptPubStage, "published", "serving-snapshot.json"));
  mock.putRaw(
    "guard-bucket",
    "crf/snapshots/state-latest.tar.gz",
    await packDirectoryToTarGz(corruptPubStage),
  );
  await assert.rejects(
    () =>
      restoreSnapshotFromS3(cfg, {
        targetDir: tgtData,
        botZhDir: tgtBotZh,
        force: true,
        logger: silentLogger(),
        async projectFn() {
          throw new Error("simulated offline projection crash");
        },
      }),
    /simulated offline projection crash/,
  );
  await assertOriginalsIntact("offline projection failure rollback");

  // 5. Commit cleanup failure on a later target (bot:zh-CN) after /data already committed
  //    MUST NOT roll back already-committed /data (no double-wipe); surfaces cleanup_warnings.
  const validStage = path.join(rootTmp, "valid-commit-warn-archive");
  const validStore = await new SqliteStore(validStage, { logger: silentLogger() }).init();
  await validStore.writeState("sentinel", { keep: "restored-v2-live" });
  validStore.close();
  await fs.mkdir(path.join(validStage, "bots", "zh-CN"), { recursive: true });
  await fs.writeFile(
    path.join(validStage, "bots", "zh-CN", "state.json"),
    '{"keep":"restored-bot-live"}\n',
    "utf8",
  );
  mock.putRaw(
    "guard-bucket",
    "crf/snapshots/state-latest.tar.gz",
    await packDirectoryToTarGz(validStage),
  );
  const warnings = [];
  const commitWarnRes = await restoreSnapshotFromS3(cfg, {
    targetDir: tgtData,
    botZhDir: tgtBotZh,
    force: true,
    logger: {
      info() {},
      warn(msg) {
        warnings.push(String(msg));
      },
      error() {},
    },
    beforeCommit(plan) {
      if (plan.label === "bot:zh-CN") {
        const err = new Error("simulated EACCES cleaning bot rollback dir");
        err.code = "EACCES";
        throw err;
      }
    },
  });
  assert.equal(commitWarnRes.ok, true);
  assert.equal(commitWarnRes.cleanup_warnings?.length, 1);
  assert.ok(warnings.some((w) => w.includes("bot:zh-CN")));
  assert.equal(
    await fs.readFile(path.join(tgtData, "state", "sentinel.json"), "utf8"),
    '{\n  "keep": "restored-v2-live"\n}\n',
    "/data must remain live and intact when a sibling commit cleanup fails",
  );
  assert.equal(
    await fs.readFile(path.join(tgtBotZh, "state.json"), "utf8"),
    '{"keep":"restored-bot-live"}\n',
    "bot:zh-CN must remain live and intact when its rollback dir cleanup fails",
  );

  // 6. Read-only (0o555) dataDir backup falls back to os.tmpdir() cleanly (manual :ro backup support)
  const roBackupDir = path.join(rootTmp, "ro-backup-src");
  const roStore = await new SqliteStore(roBackupDir, { logger: silentLogger() }).init();
  await roStore.writeState("marker", { mode: "ro-backup" });
  await roStore.append(
    rawObservationFromItem(
      {
        provider_item_id: "2000000000000000909",
        canonical_url: "https://x.com/thsottiaux/status/2000000000000000909",
        published_at: "2026-07-22T17:00:00.000Z",
        author: { identity_id: "person_tibo_sottiaux", display_handle: "@thsottiaux" },
        content: { media_type: "text/plain", text: "Read-only backup test." },
      },
      {
        providerName: "rsshub_x_timeline",
        providerVersion: "0.8.0",
        config: { test: true },
        firstSeenAt: "2026-07-22T17:01:00.000Z",
        fetchedAt: "2026-07-22T17:01:00.000Z",
      },
    ),
  );
  roStore.close();
  const roCanonicalDir = path.join(roBackupDir, "canonical");
  const roDbPath = path.join(roCanonicalDir, "canonical.sqlite");
  await fs.chmod(roDbPath, 0o444);
  await fs.chmod(roCanonicalDir, 0o555);
  await fs.chmod(roBackupDir, 0o555);
  try {
    const roRes = await backupSnapshotToS3(roBackupDir, cfg, {
      now: new Date("2026-07-22T18:00:00.000Z"),
    });
    assert.equal(roRes.ok, true);
    const roRestoredDir = path.join(rootTmp, "ro-backup-restored");
    await restoreSnapshotFromS3(cfg, {
      targetDir: roRestoredDir,
      logger: silentLogger(),
    });
    const verifyRo = await new SqliteStore(roRestoredDir, {
      readOnly: true,
      logger: silentLogger(),
    }).init();
    try {
      assert.equal((await verifyRo.all("raw_observation")).length, 1);
    } finally {
      verifyRo.close();
    }
  } finally {
    await fs.chmod(roBackupDir, 0o755).catch(() => {});
    await fs.chmod(roCanonicalDir, 0o755).catch(() => {});
    await fs.chmod(roDbPath, 0o644).catch(() => {});
  }
});

test("optimizeViaS3 pulls dataset from S3, trains portable ridge bundle in pure Node, pushes models/latest.tar.gz, and activates cleanly", async (t) => {
  const rootTmp = await fs.mkdtemp(path.join(os.tmpdir(), "reset-s3-optimize-"));
  t.after(() => fs.rm(rootTmp, { recursive: true, force: true }));

  const mock = await startMockS3Server();
  t.after(() => mock.close());

  const now = new Date("2026-07-22T18:00:00.000Z");
  const dataDir = path.join(rootTmp, "data");
  const config = await loadConfig({
    overrides: {
      runtime: {
        data_dir: dataDir,
        s3_sync: {
          enabled: true,
          endpoint: mock.endpoint,
          region: "auto",
          bucket: "opt-bucket",
          prefix: "crf/",
          force_path_style: true,
        },
      },
      model: {
        max_iterations: 450,
        minimum_outcomes: 3,
        outcome_coverage_providers: ["demo"],
      },
    },
  });
  const s3Client = createS3Client({
    endpoint: mock.endpoint,
    region: "auto",
    bucket: "opt-bucket",
    forcePathStyle: true,
    credentials: {
      accessKeyId: "AKIA_TEST_KEY",
      secretAccessKey: "SECRET_TEST_KEY_0123456789",
    },
  });

  const store = await new SqliteStore(dataDir, { logger: silentLogger() }).init();
  t.after(() => store.close());
  await new FixtureProvider({
    items: generateDemoHistory({ now, days: 42 }),
    name: "demo",
    now: () => now,
  }).collect(store);
  await processRecords(store, config, { now });

  const pushedDataset = await pushDatasetToS3(store, config, {
    now,
    client: s3Client,
  });
  assert.equal(pushedDataset.ok, true);
  assert.equal(pushedDataset.key, "crf/datasets/latest.tar.gz");

  const optimized = await optimizeViaS3(config, {
    now: addHours(now, 0.25),
    client: s3Client,
  });
  assert.equal(optimized.ok, true);
  assert.equal(optimized.architecture, RIDGE_ARCHITECTURE);
  assert.equal(optimized.compute_backend, "node-cpu");
  assert.equal(optimized.dataset.key, "crf/datasets/latest.tar.gz");
  assert.equal(optimized.pushed.key, "crf/models/latest.tar.gz");
  assert.ok(optimized.artifact_hash);

  const pulled = await pullAndPublishModelFromS3(store, config, {
    now: addHours(now, 0.5),
    client: s3Client,
    skipLiveGuard: true,
  });
  assert.equal(pulled.published, true);
  assert.equal(pulled.model.artifact_hash, optimized.artifact_hash);
  assert.equal(pulled.model.architecture, RIDGE_ARCHITECTURE);
  const active = await store.readActiveModel();
  assert.equal(active.artifact_hash, optimized.artifact_hash);
});

test("tar-archive supports extract tempParentDir (with read-only fallback) and safe hardlink staging", async (t) => {
  const rootTmp = await fs.mkdtemp(path.join(os.tmpdir(), "reset-tar-b3-"));
  t.after(() => fs.rm(rootTmp, { recursive: true, force: true }));

  const srcDir = path.join(rootTmp, "src");
  const blobDir = path.join(srcDir, "blobs");
  await fs.mkdir(blobDir, { recursive: true });
  const fileA = path.join(blobDir, "a.json");
  const fileB = path.join(blobDir, "b-hardlink.json");
  await fs.writeFile(fileA, '{"ok":true}\n', "utf8");
  // Create an intentional hardlink in source to verify packer falls back to copyFile
  // for duplicate inodes so tar never emits disallowed hardlink entries.
  await fs.link(fileA, fileB);

  const tarBuf = await packDirectoryToTarGz(srcDir, { tempParentDir: rootTmp });

  // 1. Extract using writable tempParentDir on the data volume (zero /tmp spill)
  const extractDir = path.join(rootTmp, "extracted");
  const res1 = await extractTarGzToDirectory(tarBuf, extractDir, { tempParentDir: rootTmp });
  assert.equal(res1.files, 2);
  assert.equal(await fs.readFile(path.join(extractDir, "blobs", "a.json"), "utf8"), '{"ok":true}\n');
  assert.equal(await fs.readFile(path.join(extractDir, "blobs", "b-hardlink.json"), "utf8"), '{"ok":true}\n');
  const leftovers = (await fs.readdir(rootTmp)).filter((name) => name.startsWith(".tmp-tar-"));
  assert.deepEqual(leftovers, [], "temporary tar directories must be cleaned up");

  // 2. Read-only tempParentDir gracefully falls back to os.tmpdir()
  const roParent = path.join(rootTmp, "ro-parent");
  await fs.mkdir(roParent, { recursive: true });
  await fs.chmod(roParent, 0o555);
  try {
    const extractDir2 = path.join(rootTmp, "extracted-ro-fallback");
    const res2 = await extractTarGzToDirectory(tarBuf, extractDir2, { tempParentDir: roParent });
    assert.equal(res2.files, 2);
  } finally {
    await fs.chmod(roParent, 0o755).catch(() => {});
  }
});

test("self-healing temp GC sweeps stale owned temp dirs on writable startup and backup while protecting active dirs, symlinks, business dirs, and read-only mounts", async (t) => {
  const rootTmp = await fs.mkdtemp(path.join(os.tmpdir(), "reset-temp-gc-"));
  t.after(() => fs.rm(rootTmp, { recursive: true, force: true }));

  const dataDir = path.join(rootTmp, "data");
  const businessDirs = ["canonical", "state", "published", "models", "delivery", "blobs"];
  for (const dir of businessDirs) {
    await fs.mkdir(path.join(dataDir, dir), { recursive: true });
    await fs.writeFile(path.join(dataDir, dir, "keep.txt"), `${dir}\n`, "utf8");
  }
  await fs.writeFile(path.join(dataDir, ".keep"), "keep\n", "utf8");
  await fs.mkdir(path.join(dataDir, ".tmp-unrelated-custom"), { recursive: true });

  const nowMs = Date.now();
  const staleTime = new Date(nowMs - DEFAULT_STALE_TEMP_MAX_AGE_MS - 3_600_000);
  const freshTime = new Date(nowMs - 60_000);

  async function makeTimedDir(name, dirTime, childFile = null, childTime = dirTime) {
    const full = path.join(dataDir, name);
    await fs.mkdir(full, { recursive: true });
    if (childFile) {
      const childPath = path.join(full, childFile);
      await fs.writeFile(childPath, "payload\n", "utf8");
      await fs.utimes(childPath, childTime, childTime);
    }
    await fs.utimes(full, dirTime, dirTime);
    return full;
  }

  const staleNames = [
    ".tmp-tar-stale01",
    ".tmp-s3-sqlite-backup-stale02",
    ".tmp-s3-model-pull-stale03",
    ".s3-restore-staging-stale04",
  ];
  await makeTimedDir(staleNames[0], staleTime, "archive.tar.gz", staleTime);
  await makeTimedDir(staleNames[1], staleTime, "canonical.sqlite", staleTime);
  await makeTimedDir(staleNames[2], staleTime, "manifest.json", staleTime);
  await makeTimedDir(staleNames[3], staleTime);

  // Pre-restore rollback dirs must NEVER be auto-deleted even when old
  await makeTimedDir(".s3-restore-rollback-keep05", staleTime);

  // Active / fresh temp directories MUST be protected (including old parent with fresh child)
  await makeTimedDir(".tmp-tar-fresh01", freshTime, "archive.tar.gz", freshTime);
  await makeTimedDir(".tmp-tar-active-child", staleTime, "archive.tar.gz", freshTime);
  await makeTimedDir(".tmp-s3-sqlite-backup-fresh02", freshTime, "canonical.sqlite", freshTime);

  // Symlink using an owned prefix MUST be skipped without touching its target
  const symlinkTarget = path.join(rootTmp, "external-target.txt");
  await fs.writeFile(symlinkTarget, "do-not-delete\n", "utf8");
  await fs.symlink(symlinkTarget, path.join(dataDir, ".tmp-tar-symlink"));

  // 1. Read-only SqliteStore.init() on a 0o555 dataDir must not throw or remove anything
  await fs.chmod(dataDir, 0o555);
  try {
    const roStore = await new SqliteStore(dataDir, {
      readOnly: true,
      logger: silentLogger(),
    }).init();
    roStore.close();

    const roGc = await cleanupStaleTempEntries(dataDir, { logger: silentLogger() });
    assert.deepEqual(roGc.removed, []);
    assert.deepEqual(roGc.errors, []);
  } finally {
    await fs.chmod(dataDir, 0o755);
  }
  for (const name of staleNames) {
    assert.ok((await fs.lstat(path.join(dataDir, name))).isDirectory());
  }

  // 2. Writable SqliteStore.init() sweeps all stale owned temp dirs and preserves active/business/symlink
  const infoLogs = [];
  const rwStore = await new SqliteStore(dataDir, {
    logger: {
      info(msg) {
        infoLogs.push(String(msg));
      },
      warn() {},
      error() {},
    },
  }).init();
  t.after(() => rwStore.close());

  const remaining = new Set(await fs.readdir(dataDir));
  for (const name of staleNames) {
    assert.equal(remaining.has(name), false, `stale temp dir ${name} must be removed on writable init`);
  }
  for (const protectedName of [
    ...businessDirs,
    ".keep",
    ".tmp-unrelated-custom",
    ".s3-restore-rollback-keep05",
    ".tmp-tar-fresh01",
    ".tmp-tar-active-child",
    ".tmp-s3-sqlite-backup-fresh02",
    ".tmp-tar-symlink",
  ]) {
    assert.equal(remaining.has(protectedName), true, `${protectedName} must be preserved`);
  }
  assert.equal(await fs.readFile(symlinkTarget, "utf8"), "do-not-delete\n");
  assert.ok(infoLogs.some((line) => line.includes("[temp-gc] removed 4 stale temp entries")));

  // 3. backupSnapshotToS3 also sweeps stale orphans before packing and leaves zero new temp leftovers
  const staleBeforeBackup = ".tmp-tar-stale-pre-backup";
  await makeTimedDir(staleBeforeBackup, staleTime, "archive.tar.gz", staleTime);
  await rwStore.writeState("collector-runtime", { last_status: "completed" });
  const mock = await startMockS3Server();
  t.after(() => mock.close());
  const cfg = await loadConfig({
    overrides: {
      runtime: {
        data_dir: dataDir,
        s3_sync: {
          enabled: true,
          endpoint: mock.endpoint,
          bucket: "gc-bucket",
          prefix: "crf/",
          force_path_style: true,
        },
      },
    },
  });
  const s3Client = createS3Client({
    endpoint: mock.endpoint,
    region: "auto",
    bucket: "gc-bucket",
    forcePathStyle: true,
    credentials: {
      accessKeyId: "AKIA_TEST_KEY",
      secretAccessKey: "SECRET_TEST_KEY_0123456789",
    },
  });
  const backupRes = await backupSnapshotToS3(dataDir, cfg, {
    now: new Date("2026-07-22T18:00:00.000Z"),
    client: s3Client,
    logger: silentLogger(),
  });
  assert.equal(backupRes.ok, true);
  const afterBackup = new Set(await fs.readdir(dataDir));
  assert.equal(afterBackup.has(staleBeforeBackup), false, "backupSnapshotToS3 must sweep stale temp dirs");
  assert.equal(afterBackup.has(".tmp-tar-fresh01"), true, "fresh temp dir must stay protected during backup");
});

test("streaming S3 putObjectFromFile / putObject({filePath}) signs SigV4 SHA-256 + Content-Length, streams with duplex=half, and cleans up temp archives on error", async (t) => {
  const rootTmp = await fs.mkdtemp(path.join(os.tmpdir(), "reset-s3-stream-put-"));
  t.after(() => fs.rm(rootTmp, { recursive: true, force: true }));

  const mock = await startMockS3Server();
  t.after(() => mock.close());

  const observedFetches = [];
  const client = createS3Client({
    endpoint: mock.endpoint,
    region: "auto",
    bucket: "stream-bucket",
    forcePathStyle: true,
    credentials: {
      accessKeyId: "AKIA_TEST_KEY",
      secretAccessKey: "SECRET_TEST_KEY_0123456789",
    },
    fetchFn: async (url, init) => {
      observedFetches.push({
        method: init.method,
        duplex: init.duplex,
        headers: { ...init.headers },
        isBuffer: Buffer.isBuffer(init.body),
        isReadableStream: init.body instanceof ReadableStream,
      });
      return fetch(url, init);
    },
  });

  // 1. packDirectoryToTarGzFile drops staging dir immediately and double-finish does not wipe archive
  const srcDir = path.join(rootTmp, "src");
  await fs.mkdir(path.join(srcDir, "state"), { recursive: true });
  await fs.writeFile(path.join(srcDir, "state", "data.bin"), Buffer.alloc(128 * 1024, 0x5a));

  const packer = createTarGzPacker({ tempParentDir: rootTmp });
  await packer.addDirectory(srcDir);
  const packed = await packer.finishToFile();
  try {
    const workDirEntries = await fs.readdir(path.dirname(packed.archivePath));
    assert.deepEqual(workDirEntries, ["archive.tar.gz"], "stage/ must be removed before upload starts");
    await assert.rejects(() => packer.finishToFile(), /already called/);
    assert.ok((await fs.stat(packed.archivePath)).isFile(), "second finish() error must not delete live archive");

    const expectedHash = await hashFileSha256(packed.archivePath);
    assert.equal(expectedHash.size, packed.size);

    const putRes = await client.putObjectFromFile("crf/snapshots/streamed.tar.gz", packed.archivePath, {
      contentType: "application/gzip",
      metadata: { source: "stream-test" },
    });
    assert.equal(putRes.size, packed.size);
    assert.ok(putRes.etag);

    const lastFetch = observedFetches.at(-1);
    assert.equal(lastFetch.method, "PUT");
    assert.equal(lastFetch.duplex, "half");
    assert.equal(lastFetch.isBuffer, false);
    assert.equal(lastFetch.isReadableStream, true);
    assert.equal(lastFetch.headers["content-length"], String(packed.size));
    assert.equal(lastFetch.headers["x-amz-content-sha256"], expectedHash.sha256Hex);

    const stored = mock.objects.get("stream-bucket/crf/snapshots/streamed.tar.gz");
    assert.deepEqual(stored.body, await fs.readFile(packed.archivePath));
    assert.equal(stored.metadata["x-amz-meta-source"], "stream-test");

    // Also verify putObject(key, { filePath }) delegates cleanly to streaming upload
    const putAlias = await client.putObject(
      "crf/snapshots/streamed-alias.tar.gz",
      { filePath: packed.archivePath },
      { contentType: "application/gzip" },
    );
    assert.equal(putAlias.size, packed.size);
    assert.equal(observedFetches.at(-1).isReadableStream, true);
  } finally {
    await packed.cleanup();
  }
  const tarLeftovers = (await fs.readdir(rootTmp)).filter((name) => name.startsWith(".tmp-tar-"));
  assert.deepEqual(tarLeftovers, [], "packed.cleanup() must remove .tmp-tar-* workdir");

  // 2. Zero-byte file upload via putObjectFromFile
  const emptyFile = path.join(rootTmp, "empty.bin");
  await fs.writeFile(emptyFile, "");
  const emptyPut = await client.putObjectFromFile("crf/empty.bin", emptyFile);
  assert.equal(emptyPut.size, 0);
  assert.equal(observedFetches.at(-1).headers["content-length"], "0");
  assert.equal(
    observedFetches.at(-1).headers["x-amz-content-sha256"],
    "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
  );

  // 3. Invalid non-file source rejected before network call
  await assert.rejects(
    () => client.putObjectFromFile("crf/dir.bin", srcDir),
    (err) => err.code === "S3_UPLOAD_SOURCE_INVALID",
  );

  // 4. Backup failure on HTTP 503 cleans up temporary tar archive + closes handles, and retry succeeds
  const liveDir = path.join(rootTmp, "live-503");
  const liveStore = await new SqliteStore(liveDir, { logger: silentLogger() }).init();
  t.after(() => liveStore.close());
  await liveStore.writeState("collector-runtime", { last_status: "completed" });

  const backupCfg = await loadConfig({
    overrides: {
      runtime: {
        data_dir: liveDir,
        s3_sync: {
          enabled: true,
          endpoint: mock.endpoint,
          bucket: "stream-bucket",
          prefix: "crf/",
          force_path_style: true,
        },
      },
    },
  });

  mock.setFailMode("503");
  await assert.rejects(
    () =>
      backupSnapshotToS3(liveDir, backupCfg, {
        now: new Date("2026-07-22T18:00:00.000Z"),
        client,
        logger: silentLogger(),
      }),
    (err) => err.status === 503 && err.transient === true,
  );
  const leftoversAfter503 = (await fs.readdir(liveDir)).filter(
    (name) => name.startsWith(".tmp-tar-") || name.startsWith(".tmp-s3-sqlite-backup-"),
  );
  assert.deepEqual(leftoversAfter503, [], "failed streaming upload must leave zero temp dirs behind");

  // Server recovers -> retry succeeds cleanly
  mock.setFailMode(null);
  const retryRes = await backupSnapshotToS3(liveDir, backupCfg, {
    now: new Date("2026-07-22T18:10:00.000Z"),
    client,
    logger: silentLogger(),
  });
  assert.equal(retryRes.ok, true);
  const leftoversAfterRetry = (await fs.readdir(liveDir)).filter(
    (name) => name.startsWith(".tmp-tar-") || name.startsWith(".tmp-s3-sqlite-backup-"),
  );
  assert.deepEqual(leftoversAfterRetry, []);

  // 5. Large file early-403 response preserves S3/R2 XML error detail before closing stream
  const bigFile = path.join(rootTmp, "big-early-403.bin");
  await fs.writeFile(bigFile, Buffer.alloc(8 * 1024 * 1024, 0x37));
  const early403Server = http.createServer((_req, res) => {
    res.writeHead(403, { "content-type": "application/xml" });
    res.end("<Error><Code>SignatureDoesNotMatch</Code><Message>bad sig</Message></Error>");
  });
  await new Promise((resolve) => early403Server.listen(0, "127.0.0.1", resolve));
  t.after(() => new Promise((resolve) => early403Server.close(resolve)));
  const early403Client = createS3Client({
    endpoint: `http://127.0.0.1:${early403Server.address().port}`,
    region: "auto",
    bucket: "stream-bucket",
    forcePathStyle: true,
    credentials: {
      accessKeyId: "AKIA_TEST_KEY",
      secretAccessKey: "SECRET_TEST_KEY_0123456789",
    },
  });
  await assert.rejects(
    () => early403Client.putObjectFromFile("crf/big.bin", bigFile),
    (err) => err.status === 403 && /SignatureDoesNotMatch/.test(err.message),
    "early 403 on large streaming upload must retain server XML error detail",
  );

  // 6. packDirectoryToTarGzFile helper cleans up when cleaned explicitly
  const helperPacked = await packDirectoryToTarGzFile(srcDir, { tempParentDir: rootTmp });
  assert.ok(helperPacked.size > 0);
  await helperPacked.cleanup();
  assert.deepEqual(
    (await fs.readdir(rootTmp)).filter((name) => name.startsWith(".tmp-tar-")),
    [],
  );
});

test("scheduler and syncS3AfterCollectorRound release SqliteStore record caches before background S3 sync and snapshot backup", async (t) => {
  const rootTmp = await fs.mkdtemp(path.join(os.tmpdir(), "reset-cache-release-"));
  t.after(() => fs.rm(rootTmp, { recursive: true, force: true }));

  const mock = await startMockS3Server();
  t.after(() => mock.close());

  // Part A: scheduler clears record caches AFTER local round and BEFORE launching background S3 sync,
  // and clears again after background S3 sync finishes.
  const schedDir = path.join(rootTmp, "sched");
  const schedStore = await new SqliteStore(schedDir, { logger: silentLogger() }).init();
  t.after(() => schedStore.close());
  const events = [];
  const origClear = schedStore.clearRecordCaches.bind(schedStore);
  schedStore.clearRecordCaches = () => {
    events.push("clearRecordCaches");
    return origClear();
  };

  const schedConfig = await loadConfig({
    overrides: {
      runtime: {
        data_dir: schedDir,
        run_on_start: false,
        scheduler_interval_minutes: 10,
        s3_sync: {
          enabled: true,
          endpoint: mock.endpoint,
          bucket: "cache-bucket",
        },
      },
    },
  });

  let releaseS3;
  const s3Gate = new Promise((resolve) => {
    releaseS3 = resolve;
  });

  const scheduler = startScheduler({
    store: schedStore,
    config: schedConfig,
    now: () => new Date("2026-07-22T18:30:00.000Z"),
    logger: silentLogger(),
    heartbeatIntervalMs: 0,
    keepAlive: false,
    run: async () => {
      events.push("localRun");
      return {
        status: "completed",
        forecast: { prediction: { record_id: "pred_cache_test" } },
        runtime_state: { last_run_duration_ms: 5 },
      };
    },
    runS3Sync: async () => {
      events.push("s3SyncStart");
      await s3Gate;
      events.push("s3SyncEnd");
      return {
        model_pull: { status: "unchanged" },
        dataset: { status: "skipped" },
        snapshot: { status: "skipped" },
      };
    },
  });

  await scheduler.runNow();
  assert.equal(scheduler.s3SyncRunning, true);
  assert.deepEqual(
    events,
    ["localRun", "clearRecordCaches", "s3SyncStart"],
    "clearRecordCaches MUST run before triggerBackgroundS3Sync starts",
  );

  releaseS3();
  scheduler.stop();
  await scheduler.waitForIdle();
  assert.deepEqual(
    events,
    ["localRun", "clearRecordCaches", "s3SyncStart", "s3SyncEnd", "clearRecordCaches"],
    "clearRecordCaches MUST also run after background S3 sync completes",
  );

  // Part B: syncS3AfterCollectorRound clears record caches after dataset_push and right before snapshot backup
  const syncDir = path.join(rootTmp, "sync-round");
  const syncStore = await new SqliteStore(syncDir, { logger: silentLogger() }).init();
  t.after(() => syncStore.close());
  const now = new Date("2026-07-22T18:00:00.000Z");
  const syncConfig = await loadConfig({
    overrides: {
      runtime: {
        data_dir: syncDir,
        s3_sync: {
          enabled: true,
          endpoint: mock.endpoint,
          bucket: "cache-bucket",
          prefix: "crf/",
          force_path_style: true,
          dataset_push_interval_minutes: 60,
          snapshot_push_interval_minutes: 60,
        },
      },
      model: {
        outcome_coverage_providers: ["demo"],
      },
    },
  });

  await new FixtureProvider({
    items: generateDemoHistory({ now, days: 28 }),
    name: "demo",
    now: () => now,
  }).collect(syncStore);
  await processRecords(syncStore, syncConfig, { now });
  await syncStore.writeState("collector-runtime", { last_status: "completed" });

  const syncEvents = [];
  const origSyncClear = syncStore.clearRecordCaches.bind(syncStore);
  syncStore.clearRecordCaches = () => {
    syncEvents.push("clearRecordCaches");
    return origSyncClear();
  };

  const baseClient = createS3Client({
    endpoint: mock.endpoint,
    region: "auto",
    bucket: "cache-bucket",
    forcePathStyle: true,
    credentials: {
      accessKeyId: "AKIA_TEST_KEY",
      secretAccessKey: "SECRET_TEST_KEY_0123456789",
    },
  });
  const spyClient = {
    ...baseClient,
    async putObjectFromFile(key, filePath, opts) {
      syncEvents.push(`put:${key}`);
      return baseClient.putObjectFromFile(key, filePath, opts);
    },
  };

  const syncSummary = await syncS3AfterCollectorRound(syncStore, syncConfig, {
    now,
    client: spyClient,
    logger: silentLogger(),
  });
  assert.equal(syncSummary.dataset.status, "pushed");
  assert.equal(syncSummary.snapshot.status, "pushed");

  const idxDatasetPut = syncEvents.indexOf("put:crf/datasets/latest.tar.gz");
  const idxSnapshotPut = syncEvents.indexOf("put:crf/snapshots/state-latest.tar.gz");
  assert.ok(idxDatasetPut > 0, "dataset upload must occur after cache clear");
  assert.ok(
    syncEvents.slice(0, idxDatasetPut).includes("clearRecordCaches"),
    "record caches must be cleared before dataset tar/upload",
  );
  assert.ok(
    syncEvents.slice(idxDatasetPut + 1, idxSnapshotPut).includes("clearRecordCaches"),
    "record caches must be cleared between dataset_push and snapshot backup",
  );
});
