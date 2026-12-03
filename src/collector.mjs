import { loadConfig } from "./core/config.mjs";
import { SqliteStore } from "./store/sqlite-store.mjs";
import { collectAndProject } from "./pipeline/collect-and-project.mjs";
import { startScheduler } from "./runtime/scheduler.mjs";

function parseArgs(argv) {
  const args = new Set(argv.slice(2));
  return {
    once: args.has("--once"),
    noCollect: args.has("--no-collect"),
  };
}

async function main() {
  const options = parseArgs(process.argv);
  const config = await loadConfig();
  const store = new SqliteStore(config.runtime.data_dir);
  await store.init();

  if (options.once) {
    try {
      const result = await collectAndProject(store, config, {
        collect: !options.noCollect,
        process: true,
        projectNotifications: true,
        s3Sync: config.runtime?.s3_sync?.enabled === true,
      });
      console.log(JSON.stringify({
        ok: true,
        status: result.status,
        prediction_id: result.forecast?.prediction?.record_id ?? null,
        model_version: result.runtime_state?.last_model_version ?? null,
        duration_ms: result.runtime_state?.last_run_duration_ms ?? null,
        s3_sync: result.s3_sync ?? null,
      }, null, 2));
    } finally {
      store.close();
    }
    return;
  }

  const scheduler = startScheduler({
    store,
    config,
    logger: console,
  });

  console.log(
    `forecaster-collector started (data_dir=${config.runtime.data_dir}, ` +
    `interval=${config.runtime.scheduler_interval_minutes}m, ` +
    `run_on_start=${config.runtime.run_on_start}, ` +
    `s3_sync=${config.runtime.s3_sync?.enabled === true ? "enabled" : "disabled"})`,
  );

  let shuttingDown = false;
  async function shutdown(signal) {
    if (shuttingDown) return;
    shuttingDown = true;
    console.log(`forecaster-collector received ${signal}, shutting down...`);
    scheduler.stop();
    await scheduler.waitForIdle().catch(() => {});
    store.close();
    process.exit(0);
  }

  process.on("SIGINT", () => void shutdown("SIGINT"));
  process.on("SIGTERM", () => void shutdown("SIGTERM"));
}

main().catch((error) => {
  console.error(error?.stack ?? error?.message ?? String(error));
  process.exit(1);
});
