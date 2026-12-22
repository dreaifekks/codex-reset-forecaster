import { spawn } from "node:child_process";
import fs from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { stripVTControlCharacters } from "node:util";

const PRIORITY = [
  "test/review-regressions.test.mjs",
  "test/live-forecast-guard.test.mjs",
  "test/s3-sync.test.mjs",
  "test/pipeline.test.mjs",
  "test/three-plane-architecture.test.mjs",
  "test/offline-batch-training.test.mjs",
  "test/cicd-deploy.test.mjs",
];

async function collectTestFiles(dir, rootDir) {
  const entries = await fs.readdir(dir, { withFileTypes: true });
  const files = [];
  for (const entry of entries) {
    const fullPath = path.join(dir, entry.name);
    if (entry.isDirectory()) {
      files.push(...(await collectTestFiles(fullPath, rootDir)));
    } else if (entry.isFile() && entry.name.endsWith(".test.mjs")) {
      files.push(path.relative(rootDir, fullPath).split(path.sep).join("/"));
    }
  }
  return files;
}

function runPassthroughCli(args) {
  return new Promise((resolve) => {
    const child = spawn(
      process.execPath,
      ["--disable-warning=ExperimentalWarning", "--test", "--test-reporter=spec", ...args],
      { stdio: "inherit" },
    );
    child.on("exit", (code, signal) => {
      if (signal) {
        process.kill(process.pid, signal);
        return;
      }
      resolve(code ?? 1);
    });
  });
}

function runSingleTestFile(file) {
  const startedAt = performance.now();
  return new Promise((resolve) => {
    const child = spawn(
      process.execPath,
      ["--disable-warning=ExperimentalWarning", "--test", "--test-reporter=spec", file],
      { stdio: ["ignore", "pipe", "pipe"] },
    );
    const chunks = [];
    child.stdout.on("data", (chunk) => chunks.push(chunk));
    child.stderr.on("data", (chunk) => chunks.push(chunk));
    child.on("exit", (code, signal) => {
      resolve({
        file,
        code: signal ? 1 : (code ?? 1),
        signal,
        durationMs: performance.now() - startedAt,
        output: Buffer.concat(chunks).toString("utf8"),
      });
    });
  });
}

function parseCounts(output) {
  const clean = stripVTControlCharacters(output);
  const readMetric = (label) => {
    let sum = 0;
    for (const match of clean.matchAll(new RegExp(`^ℹ ${label} (\\d+)\\s*$`, "gm"))) {
      sum += Number(match[1]);
    }
    return sum;
  };
  return {
    tests: readMetric("tests"),
    pass: readMetric("pass"),
    fail: readMetric("fail"),
    cancelled: readMetric("cancelled"),
    skipped: readMetric("skipped"),
    todo: readMetric("todo"),
  };
}

async function main() {
  const passthroughArgs = process.argv.slice(2);
  if (passthroughArgs.length > 0) {
    process.exitCode = await runPassthroughCli(passthroughArgs);
    return;
  }

  const t0 = performance.now();
  const rootDir = process.cwd();
  const discovered = await collectTestFiles(path.join(rootDir, "test"), rootDir);
  const prioritySet = new Set(PRIORITY);
  const prioritized = PRIORITY.filter((file) => discovered.includes(file));
  const remaining = discovered.filter((file) => !prioritySet.has(file)).sort();
  const queue = [...prioritized, ...remaining];
  const totalFiles = queue.length;

  const requestedConcurrency = Number(process.env.CRF_TEST_CONCURRENCY) || Math.max(2, os.availableParallelism());
  const concurrency = Math.max(1, Math.min(totalFiles, requestedConcurrency));

  const totals = { tests: 0, pass: 0, fail: 0, cancelled: 0, skipped: 0, todo: 0 };
  const failedFiles = [];
  let nextIdx = 0;

  async function worker() {
    while (nextIdx < queue.length) {
      const idx = nextIdx;
      nextIdx += 1;
      const file = queue[idx];
      const result = await runSingleTestFile(file);
      const counts = parseCounts(result.output);
      for (const key of Object.keys(totals)) {
        totals[key] += counts[key];
      }
      const status = result.code === 0 ? "PASS" : "FAIL";
      process.stdout.write(
        `# [${idx + 1}/${totalFiles}] ${status} ${file} (${(result.durationMs / 1000).toFixed(2)}s)\n${result.output}`,
      );
      if (result.code !== 0) {
        failedFiles.push(file);
      }
    }
  }

  await Promise.all(Array.from({ length: concurrency }, () => worker()));
  const elapsedMs = performance.now() - t0;
  process.stdout.write(
    `\nℹ files ${totalFiles}\nℹ tests ${totals.tests}\nℹ pass ${totals.pass}\nℹ fail ${totals.fail}\nℹ cancelled ${totals.cancelled}\nℹ skipped ${totals.skipped}\nℹ todo ${totals.todo}\nℹ duration_ms ${elapsedMs.toFixed(2)}\n`,
  );

  if (failedFiles.length > 0 || totals.fail > 0) {
    process.stderr.write(`Failed test files: ${failedFiles.join(", ")}\n`);
    process.exitCode = 1;
  }
}

main().catch((err) => {
  console.error(err);
  process.exitCode = 1;
});
