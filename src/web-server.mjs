import http from "node:http";
import { loadConfig } from "./core/config.mjs";
import { DEMO_CONFIG_OVERRIDES } from "./demo/config.mjs";
import { DeliveryStore } from "./store/delivery-store.mjs";
import { createPublishedReader } from "./store/published-reader.mjs";
import { createWebPushRuntime } from "./web-push/runtime.mjs";
import { createRequestHandler } from "./web/app.mjs";

async function main() {
  const isDemo = process.argv.includes("--demo");
  const config = await loadConfig({
    overrides: isDemo ? DEMO_CONFIG_OVERRIDES : {},
  });
  const dataDir = config.runtime.data_dir;
  const publishedReader = createPublishedReader(dataDir);
  const deliveryStore = new DeliveryStore(dataDir);

  let webPushService = null;
  if (config.runtime?.web_push?.enabled === true) {
    try {
      await deliveryStore.init();
      webPushService = await createWebPushRuntime({
        config,
        store: deliveryStore,
        publicationLedger: publishedReader.publicationLedger,
        forecastInputStream: publishedReader.forecastInputStream,
        logger: console,
      });
      webPushService.start?.();
    } catch (error) {
      console.error(`web-push runtime failed to initialize: ${error.message}`);
      webPushService = null;
    }
  }

  const handler = createRequestHandler({
    publishedReader,
    config,
    webPushService,
  });

  const server = http.createServer(handler);

  await new Promise((resolve, reject) => {
    server.once("error", reject);
    server.listen(config.runtime.port, config.runtime.host, () => {
      server.off("error", reject);
      resolve();
    });
  });

  console.log(
    `forecaster-web listening on http://${config.runtime.host}:${config.runtime.port} ` +
    `(published=${publishedReader.publishedDir}, delivery=${deliveryStore.deliveryDir})`,
  );

  let shuttingDown = false;
  async function shutdown(signal) {
    if (shuttingDown) return;
    shuttingDown = true;
    console.log(`forecaster-web received ${signal}, shutting down...`);
    await new Promise((resolve) => server.close(() => resolve()));
    webPushService?.stop?.();
    await webPushService?.waitForIdle?.().catch(() => {});
    process.exit(0);
  }

  process.on("SIGINT", () => void shutdown("SIGINT"));
  process.on("SIGTERM", () => void shutdown("SIGTERM"));
}

main().catch((error) => {
  console.error(error?.stack ?? error?.message ?? String(error));
  process.exit(1);
});
