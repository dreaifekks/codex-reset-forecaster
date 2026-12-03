/**
 * Thin loader for Node's built-in `node:sqlite` module that narrowly suppresses
 * only Node 22's `ExperimentalWarning` about SQLite so bare CLI invocations
 * (without `--disable-warning=ExperimentalWarning`) emit clean stdout/stderr.
 * All other warnings pass through unmodified.
 *
 * Plane 1 (`forecaster-web`) must never import this module directly or
 * transitively.
 */
const originalEmitWarning = process.emitWarning;
process.emitWarning = function emitWarning(warning, ...args) {
  const type =
    typeof args[0] === "string"
      ? args[0]
      : (args[0]?.type ?? warning?.name ?? "");
  const message =
    typeof warning === "string" ? warning : String(warning?.message ?? "");
  if (type === "ExperimentalWarning" && message.includes("SQLite")) {
    return;
  }
  return originalEmitWarning.call(this, warning, ...args);
};

let sqliteModule;
try {
  sqliteModule = await import("node:sqlite");
} finally {
  process.emitWarning = originalEmitWarning;
}

export const { DatabaseSync, StatementSync, backup, constants } = sqliteModule;
