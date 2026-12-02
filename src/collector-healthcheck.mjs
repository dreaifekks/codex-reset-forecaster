import fs from "node:fs/promises";
import path from "node:path";
import { loadConfig } from "./core/config.mjs";

const DEFAULT_MIN_MAX_AGE_MS = 180_000;

export async function checkCollectorHealth({
  dataDir = null,
  intervalMinutes = null,
  now = new Date(),
} = {}) {
  let resolvedDataDir = dataDir;
  let resolvedInterval = intervalMinutes;
  if (!resolvedDataDir || !Number.isFinite(resolvedInterval)) {
    const config = await loadConfig();
    resolvedDataDir ??= config.runtime.data_dir;
    resolvedInterval ??= Number(config.runtime.scheduler_interval_minutes ?? 10);
  }
  const runtimePath = path.join(
    path.resolve(resolvedDataDir),
    "state",
    "collector-runtime.json",
  );
  let state;
  try {
    state = JSON.parse(await fs.readFile(runtimePath, "utf8"));
  } catch (error) {
    return {
      healthy: false,
      reason: error.code === "ENOENT"
        ? "collector_runtime_missing"
        : `collector_runtime_unreadable: ${error.message}`,
    };
  }
  const heartbeatMs = Date.parse(
    state?.heartbeat_at ?? state?.last_success_at ?? state?.last_run_started_at ?? "",
  );
  if (!Number.isFinite(heartbeatMs)) {
    return { healthy: false, reason: "collector_heartbeat_invalid" };
  }
  const maxAgeMs = Math.max(
    DEFAULT_MIN_MAX_AGE_MS,
    resolvedInterval * 3 * 60_000,
  );
  const ageMs = now.getTime() - heartbeatMs;
  if (ageMs > maxAgeMs) {
    return {
      healthy: false,
      reason: "collector_heartbeat_stale",
      age_ms: ageMs,
      max_age_ms: maxAgeMs,
    };
  }
  return {
    healthy: true,
    reason: null,
    age_ms: Math.max(0, ageMs),
    max_age_ms: maxAgeMs,
    last_status: state.last_status ?? null,
    heartbeat_at: state.heartbeat_at ?? null,
  };
}

const isCli = process.argv[1] &&
  path.resolve(process.argv[1]) === path.resolve(new URL(import.meta.url).pathname);

if (isCli) {
  checkCollectorHealth()
    .then((result) => {
      if (!result.healthy) {
        console.error(JSON.stringify(result));
        process.exit(1);
      }
      process.exit(0);
    })
    .catch((error) => {
      console.error(error?.message ?? String(error));
      process.exit(1);
    });
}
