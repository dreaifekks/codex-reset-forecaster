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
import { MLP_ARCHITECTURE } from "../src/model/portable-model.mjs";
import {
  collectAndProject,
  createActiveModelLoader,
} from "../src/pipeline/collect-and-project.mjs";
import { createForecastInputStream } from "../src/notifications/forecast-input.mjs";
import { processRecords } from "../src/pipeline/run.mjs";
import { FixtureProvider } from "../src/providers/fixture-provider.mjs";
import { DeliveryStore } from "../src/store/delivery-store.mjs";
import { JsonlStore } from "../src/store/jsonl-store.mjs";
import { createPublishedReader } from "../src/store/published-reader.mjs";
import { createRequestHandler } from "../src/web/app.mjs";
import {
  buildS3ObjectUrl,
  canonicalUriPath,
  createS3Client,
  encodeRfc3986,
  loadS3Credentials,
} from "../src/storage/s3-client.mjs";
import {
  extractTarGzToDirectory,
  packDirectoryToTarGz,
} from "../src/storage/tar-archive.mjs";
import {
  backupSnapshotToS3,
  restoreSnapshotFromS3,
} from "../src/storage/s3-sync.mjs";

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

test("End-to-end S3 loop: VPS A auto-push -> Python MLP trainer --s3 -> VPS A hot-reload, bad-model loop guard, 503 resilience, and VPS B restore with zero duplicate alerts", async (t) => {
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
  const storeA = await new JsonlStore(vpsADir).init();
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

  // Write delivery/traffic-monitor.json AND a temp file to ensure temp files are excluded from backup
  const deliveryA = await new DeliveryStore(vpsADir).init();
  await deliveryA.writeState("traffic-monitor", {
    schema_version: 2,
    marker: "vps-a-traffic-preserved",
    days: [],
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

  // 3. Real Python external trainer (--s3 --arch mlp --epochs 20 --ensemble 1) against Mock S3
  const reqCountBeforePy = mock.requests.length;
  const { stdout: pyStdout } = await execFileAsync(
    "python3",
    [
      path.join(projectRoot, "scripts", "train_external.py"),
      "--s3",
      "--s3-credentials-file",
      credsFile,
      "--arch",
      "mlp",
      "--epochs",
      "20",
      "--ensemble",
      "1",
    ],
    {
      env: {
        ...process.env,
        S3_ENDPOINT: mock.endpoint,
        S3_BUCKET: bucket,
        S3_REGION: "auto",
        S3_PREFIX: prefix,
        S3_FORCE_PATH_STYLE: "true",
      },
      timeout: 120_000,
    },
  );
  const pyResult = JSON.parse(pyStdout);
  assert.equal(pyResult.ok, true);
  assert.equal(pyResult.architecture, MLP_ARCHITECTURE);
  assert.equal(pyResult.s3_pull.key, "crf/datasets/latest.tar.gz");
  assert.equal(pyResult.s3_push.key, "crf/models/latest.tar.gz");
  assert.ok(pyResult.s3_push.etag);

  const pyRequests = mock.requests.slice(reqCountBeforePy);
  assert.ok(
    pyRequests.some((r) => r.method === "GET" && r.key === "crf/datasets/latest.tar.gz" && r.status === 200),
    "Python trainer must GET datasets/latest.tar.gz with valid SigV4",
  );
  assert.ok(
    pyRequests.some((r) => r.method === "PUT" && r.key === "crf/models/latest.tar.gz" && r.status === 200),
    "Python trainer must PUT models/latest.tar.gz with valid SigV4",
  );

  // 4. VPS A collector round 4 -> HEAD detects new ETag, pulls & activates MLP, refreshes serving-snapshot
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
  assert.equal(round4.s3_sync.model_pull.architecture, MLP_ARCHITECTURE);
  assert.equal(round4.model_reloaded, true);
  assert.equal(round4.forecast.prediction.data.model.architecture, MLP_ARCHITECTURE);
  const snapAfterMlp = await storeA.readPublishedJson("serving-snapshot", null);
  assert.equal(snapAfterMlp.prediction.data.model.architecture, MLP_ARCHITECTURE);
  assert.equal(snapAfterMlp.active_model_artifact_hash, pyResult.artifact_hash);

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
  assert.equal(roundBad1.forecast.prediction.data.model.architecture, MLP_ARCHITECTURE);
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
    RESET_CONFIG: path.join(rootTmp, "test-config.json"),
    RESET_DATA_DIR: vpsADir,
    S3_ENDPOINT: mock.endpoint,
    S3_BUCKET: bucket,
    S3_REGION: "auto",
    S3_PREFIX: prefix,
    S3_FORCE_PATH_STYLE: "true",
    S3_CREDENTIALS_FILE: credsFile,
  };
  await fs.writeFile(
    cliEnv.RESET_CONFIG,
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
  const restoredTraffic = JSON.parse(
    await fs.readFile(path.join(vpsBDir, "delivery", "traffic-monitor.json"), "utf8"),
  );
  assert.equal(restoredTraffic.marker, "vps-a-traffic-preserved");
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
  const storeB = await new JsonlStore(vpsBDir).init();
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

  // Verify allow_provisional_promotion=false blocks provisional model auto-pull on collector without re-download loop
  const strictConfig = await makeConfig(vpsBDir, {
    allow_provisional_promotion: false,
    dataset_push_interval_minutes: 0,
    snapshot_push_interval_minutes: 0,
  });
  const strictStore = await new JsonlStore(vpsBDir).init();
  // Re-upload bundle with a distinct gzip header/comment or slightly touched manifest timestamp? Easier: putRaw with same tar + trailing zero padding to produce a new ETag!
  const distinctTar = await packDirectoryToTarGz(path.join(seedWork, "bundle"), {
    compressionLevel: 1,
  });
  const strictEtag = mock.putRaw(bucket, "crf/models/latest.tar.gz", distinctTar);
  const strictRound1 = await collectAndProject(strictStore, strictConfig, {
    now: addHours(backupNow, 0.5),
    collect: false,
    process: false,
    projectNotifications: false,
    logger,
  });
  assert.equal(strictRound1.status, "completed");
  assert.equal(strictRound1.s3_sync.model_pull.status, "rejected");
  assert.equal(
    strictRound1.s3_sync.model_pull.reason,
    "provisional_model_requires_force_provisional_or_bootstrap",
  );
  const strictState = await strictStore.readState("s3-sync", null);
  assert.equal(strictState.last_processed_model_etag, strictEtag);
});
