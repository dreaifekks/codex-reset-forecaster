# Architecture

`codex-reset-forecaster` uses a three-plane decoupled architecture over Node.js 22
(zero external npm or Python runtime dependencies).

## Plane 1: `forecaster-web` (Read-Only Serving)

- **Entrypoint:** `src/web-server.mjs` → `src/web/app.mjs` + `src/store/published-reader.mjs`.
- **Isolation boundary:** Zero imports of `node:sqlite`, `SqliteStore`, providers,
  pipeline extraction, or training code.
- **Reads:** Atomic JSON snapshots under `<data_dir>/published/` (`serving-snapshot.json`,
  `calibration-profiles.json`, `evaluation-summary.json`, `publication-events.jsonl`,
  `forecast-inputs.jsonl`).
- **Writes:** Only Web Push subscriptions under `<data_dir>/delivery/` when enabled.
- **Routes:**
  - Static bilingual UI: `/`, `/accuracy`, `/en`, `/en/accuracy`
  - JSON APIs: `/api/live`, `/api/health`, `/api/readiness`, `/api/forecast/current`,
    `/api/forecast/snapshots/:id/:rev`, `/api/evidence/recent`, `/api/history/results`,
    `/api/evaluation/summary`, `/api/evaluation/events`
  - Notifications: `/feed.xml`, `/feeds/experimental.xml`, `/feeds/probability.xml`,
    `/api/notifications/events`, `/api/notifications/forecast-inputs`,
    `/api/notification-preferences/*`, `/api/web-push/*`

## Plane 2: `forecaster-collector` (Single Online Writer)

- **Entrypoint:** `src/collector.mjs` → `src/pipeline/collect-and-project.mjs`.
- **Storage:** Single SQLite WAL database (`canonical/canonical.sqlite` via built-in
  `node:sqlite`) plus content-addressed raw payload blobs (`canonical/blobs/`).
- **10-minute loop:**
  1. **Collect:** `rsshub_x_timeline` (confirmation `thsottiaux` + fault-isolated 30-min
     context accounts) and `historical_monitor` (delayed daily-ledger coverage).
  2. **Process (`src/pipeline/run.mjs`):** Incremental watermark short-circuit →
     deterministic extraction (`extract.mjs`) → optional `reset-review/3` LLM review →
     event candidate linking (`link.mjs`) → outcome adjudication (`outcomes.mjs`).
  3. **S3 model hot-pull (optional):** ETag-checked pull of `<prefix>models/latest.tar.gz`.
  4. **Inference:** Build 168 hourly feature rows in memory (`features.mjs`), score with
     `models/active-model.json` (`portable-model/1`), apply post-outcome refractory and
     authority timing conditioning (`forecast.mjs`), and check numerical safety
     (`live-forecast-guard.mjs`).
  5. **Project:** Atomically write `published/serving-snapshot.json` (forecast, readiness,
     recent evidence + timeline, confirmed history, evaluation views) and append
     non-canonical notification events / forecast inputs.
  6. **S3 dataset push & SQLite hot backup (optional):** Periodic read-only export &
     SQLite `backup()` archive push.

## Plane 3: Offline `batch` CLI (Pure-Node Training & Ops)

- **Entrypoint:** `src/cli.mjs`.
- **Training loop:** `batch export-dataset` (`training-bundle/1`) → `batch train`
  (Node CPU BFGS `ridge_logistic_hazard/1` → `model-bundle/1`) → `batch publish-model`
  (atomic pointer swap via `models/active-bundle.json` + mirror `models/active-model.json`).
- **One-command shortcuts:** `batch optimize --publish` (local) and `batch s3-optimize`
  / `npm run s3:optimize` (pull dataset from R2 → train in Node → push model bundle to R2).
- **Maintenance:** `batch reprocess [--apply --baseline-notifications]`,
  `batch s3-backup`, `batch s3-restore`, and `confirm-reset`.

## Downstream Delivery Clients

- **Telegram bots (`src/telegram/`):** Two isolated containers (Chinese and English)
  polling `forecaster-web` HTTP APIs over the Docker network; each maintains its own
  `state.json` and cursor independent of canonical data.
