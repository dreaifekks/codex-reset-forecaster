import {
  aggregateCoverageWaiting,
  normalizeCoverageWaitingSummary,
} from "../core/coverage-waiting.mjs";
import {
  collectAndProject,
  createActiveModelLoader,
} from "../pipeline/collect-and-project.mjs";

const MINUTE_MS = 60_000;

function untilNextCadence(now, delayMs, intervalMinutes) {
  const current = now.getTime();
  const intervalMs = intervalMinutes * MINUTE_MS;
  const boundary = Math.ceil(current / intervalMs) * intervalMs;
  let target = boundary + delayMs;
  if (target <= current) target += intervalMs;
  return target - current;
}

function untilNextRun(now, delayMs, intervalMinutes, preferredAt = null) {
  const cadenceDelay = untilNextCadence(now, delayMs, intervalMinutes);
  const preferredMs = Date.parse(preferredAt);
  if (!Number.isFinite(preferredMs) || preferredMs <= now.getTime()) {
    return cadenceDelay;
  }
  return Math.min(cadenceDelay, preferredMs - now.getTime() + delayMs);
}

/**
 * Serial scheduler for Plane 2 (forecaster-collector).
 * Runs collectAndProject on scheduler_interval_minutes with zero online retraining.
 */
export function startScheduler({
  store,
  config,
  now = () => new Date(),
  logger = console,
  run = collectAndProject,
  afterRun = null,
  afterState = null,
  heartbeatIntervalMs = 30_000,
  keepAlive = true,
}) {
  const modelLoader = createActiveModelLoader(store);
  let timer = null;
  let heartbeatTimer = null;
  let stopped = false;
  let running = false;
  let scheduledFor = null;
  let currentExecution = null;
  let currentHeartbeat = Promise.resolve();

  function writeHeartbeat() {
    if (stopped) return currentHeartbeat;
    currentHeartbeat = currentHeartbeat.then(async () => {
      if (stopped) return;
      try {
        const existing = (await store.readState("collector-runtime", null)) ?? {};
        await store.writeState("collector-runtime", {
          ...existing,
          pid: process.pid,
          heartbeat_at: now().toISOString(),
          next_run_at: scheduledFor,
        });
      } catch {
        // Heartbeat failure will be visible on the next cycle/healthcheck.
      }
    });
    return currentHeartbeat;
  }

  async function notifyFinalState(context) {
    for (const [name, callback] of [
      ["afterState", afterState],
      ["afterRun", afterRun],
    ]) {
      if (typeof callback !== "function") continue;
      try {
        await callback(context);
      } catch (error) {
        logger.error?.(
          `collector scheduler ${name} callback failed: ${error.stack ?? error.message}`,
        );
      }
    }
  }

  function schedule(preferredAt = null) {
    if (timer) clearTimeout(timer);
    const delayMs = Math.max(
      0,
      Number(config.runtime.scheduler_delay_seconds ?? 5) * 1_000,
    );
    const intervalMinutes = Number(
      config.runtime.scheduler_interval_minutes ?? 10,
    );
    if (stopped) {
      scheduledFor = null;
      return;
    }
    const current = now();
    const waitMs = untilNextRun(current, delayMs, intervalMinutes, preferredAt);
    scheduledFor = new Date(current.getTime() + waitMs).toISOString();
    timer = setTimeout(() => {
      void triggerExecute();
    }, waitMs);
    if (!keepAlive) timer.unref?.();
  }

  function triggerExecute() {
    if (currentExecution) return currentExecution;
    currentExecution = execute().finally(() => {
      currentExecution = null;
    });
    return currentExecution;
  }

  async function execute() {
    if (running || stopped) return;
    timer = null;
    scheduledFor = null;
    running = true;
    const startedAt = now();
    let preferredNextRunAt = null;
    try {
      const result = await run(store, config, {
        clock: now,
        collect: true,
        process: true,
        projectNotifications: true,
        modelLoader,
        logger,
      });
      const finishedAt = now();
      const coverageWaiting = result.status === "waiting_for_coverage"
        ? normalizeCoverageWaitingSummary(result.coverage_waiting, {
            now: finishedAt,
          })
        : null;
      const pendingCoverageRecheck = aggregateCoverageWaiting(
        Object.values(result.collection ?? {})
          .filter((entry) => entry?.required === true)
          .map((entry) => entry.coverage_waiting),
        { now: finishedAt },
      );
      const nextCoverageRecheck = coverageWaiting ?? pendingCoverageRecheck;
      if (nextCoverageRecheck && !nextCoverageRecheck.recheck_due) {
        preferredNextRunAt = nextCoverageRecheck.earliest_recheck_at;
      }
      await notifyFinalState({
        status: "success",
        pipeline_status: result.status ?? "completed",
        started_at: startedAt.toISOString(),
        finished_at: finishedAt.toISOString(),
        state: result.runtime_state ?? null,
        result,
        error: null,
      });
      if (result.model_reloaded) {
        logger.info?.(
          `collector hot-reloaded active model: ${result.runtime_state?.last_model_version ?? "none"}`,
        );
      }
      if (result.status === "waiting_for_coverage") {
        logger.info?.("collector waiting for coverage stability");
      } else if (result.status === "promotion_blocked") {
        logger.info?.(
          `collector blocked forecast by live guard: ${result.promotion_guard?.blockers?.join(", ") || "rejected"}`,
        );
      } else if (result.status === "no_active_model") {
        logger.info?.(
          "collector projected canonical evidence (no compatible models/active-model.json published yet)",
        );
      } else {
        logger.info?.(
          `collector round completed in ${result.runtime_state?.last_run_duration_ms ?? 0}ms: ` +
          `${result.forecast?.prediction?.record_id ?? "projected"}`,
        );
      }
    } catch (error) {
      const failedAt = now();
      const state = (await store.readState("collector-runtime", null)) ?? {};
      await notifyFinalState({
        status: "failure",
        pipeline_status: "error",
        started_at: startedAt.toISOString(),
        finished_at: failedAt.toISOString(),
        state,
        result: null,
        error,
      });
      logger.error?.(`collector round failed: ${error.stack ?? error.message}`);
    } finally {
      running = false;
      schedule(preferredNextRunAt);
      await writeHeartbeat();
    }
  }

  if (heartbeatIntervalMs > 0) {
    heartbeatTimer = setInterval(() => {
      void writeHeartbeat();
    }, heartbeatIntervalMs);
    if (!keepAlive) heartbeatTimer.unref?.();
    void writeHeartbeat();
  }

  if (config.runtime.run_on_start) void triggerExecute();
  else schedule();

  return {
    async runNow() {
      if (timer) clearTimeout(timer);
      timer = null;
      scheduledFor = null;
      await triggerExecute();
    },
    stop() {
      stopped = true;
      if (timer) clearTimeout(timer);
      if (heartbeatTimer) clearInterval(heartbeatTimer);
      timer = null;
      heartbeatTimer = null;
      scheduledFor = null;
    },
    async waitForIdle() {
      await currentExecution;
      await currentHeartbeat;
    },
    get running() {
      return running;
    },
    get nextRunAt() {
      return scheduledFor;
    },
  };
}
