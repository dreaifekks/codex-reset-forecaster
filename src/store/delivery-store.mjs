import { randomUUID } from "node:crypto";
import fs from "node:fs/promises";
import path from "node:path";

/**
 * Delivery-plane state store for forecaster-web.
 * Strictly confined to <data_dir>/delivery/ (e.g. web-push.json).
 * Never reads or writes canonical/, state/, models/, or published/.
 */
export class DeliveryStore {
  constructor(dataDir) {
    this.root = path.resolve(dataDir);
    this.deliveryDir = path.join(this.root, "delivery");
  }

  async init() {
    await fs.mkdir(this.deliveryDir, { recursive: true });
    return this;
  }

  #filePath(name) {
    if (!/^[a-z0-9][a-z0-9_-]*$/i.test(String(name))) {
      throw new TypeError(`Invalid delivery state name: ${name}`);
    }
    return path.join(this.deliveryDir, `${name}.json`);
  }

  async readState(name, fallback = null) {
    try {
      return JSON.parse(await fs.readFile(this.#filePath(name), "utf8"));
    } catch (error) {
      if (error.code === "ENOENT") return fallback;
      throw error;
    }
  }

  async writeState(name, value) {
    await fs.mkdir(this.deliveryDir, { recursive: true });
    const target = this.#filePath(name);
    const temporary = `${target}.${process.pid}.${randomUUID()}.tmp`;
    await fs.writeFile(
      temporary,
      `${JSON.stringify(value, null, 2)}\n`,
      { encoding: "utf8", mode: 0o600 },
    );
    await fs.chmod(temporary, 0o600);
    await fs.rename(temporary, target);
  }
}
