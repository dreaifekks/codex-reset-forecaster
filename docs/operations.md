# Operations Guide

Concise runbook for deploying, retraining, backing up, and maintaining
`codex-reset-forecaster` on `v4-sqlite` (Node 22 built-in `node:sqlite`, zero external
npm/Python runtime dependencies).

## 1. Topology & Data Volume

Production runs up to 4 containers sharing one persistent volume
(`codex-reset-forecaster-data-v4-sqlite` mounted at `/data`):

- **`forecaster-web`** (Plane 1, read-only): serves UI + JSON API + Atom feeds + Web Push
  from `/data/published/*` (only writes Web Push subscriptions to `/data/delivery/`).
  Never opens SQLite.
- **`forecaster-collector`** (Plane 2, single writer): runs every 10 minutes
  (`RESET_SCHEDULER_ENABLED=true`), writes canonical records to
  `/data/canonical/canonical.sqlite` (WAL mode) and content-addressed blobs to
  `/data/canonical/blobs/`, runs 168-hour inference against `/data/models/active-model.json`,
  and atomically updates `/data/published/serving-snapshot.json`.
- **`forecaster-telegram`** & **`forecaster-telegram-en`** (optional profiles): poll
  `forecaster-web` over internal Docker network and store per-bot state in separate
  volumes (`/data-bot`, `/data-bot-en`).

> Always include `--profile telegram --profile telegram-en` on `docker compose up` if
> running both bots, especially when passing `--remove-orphans`.

## 2. Docker Compose Deployment

```bash
cp .env.example .env
# Populate RESET_PUBLIC_BASE_URL, RSSHUB_BASE_URL, optional S3/LLM/bot settings.
# Place secrets as mode 0400/0600 files under .secrets/ (never inside .env).

docker volume create codex-reset-forecaster-data-v4-sqlite
docker compose --profile telegram --profile telegram-en up --build -d
```

Check health:

```bash
curl -fsS http://127.0.0.1:8799/api/live
curl -fsS http://127.0.0.1:8799/api/health
curl -fsS http://127.0.0.1:8799/api/readiness
```

With Cloudflare Tunnel:

```bash
docker compose -f compose.yaml -f compose.cloudflare.yaml \
  --profile telegram --profile telegram-en up --build -d
```

## 3. Secrets Layout

Mount secret files read-only; never embed credentials in `config/*.json` or `.env`:

- `.secrets/semantic_api_key` → `RESET_SEMANTIC_ASSISTANCE_TOKEN_FILE` (for `reset-review/3` & timing assistance)
- `.secrets/s3_credentials.json` → `S3_CREDENTIALS_FILE` (`{"access_key_id":"...","secret_access_key":"..."}`)
- `.secrets/telegram_bot_token` / `.secrets/telegram_en_bot_token` → `TELEGRAM_BOT_TOKEN_FILE`
- `.secrets/vapid_keys.json` → `WEB_PUSH_VAPID_KEYS_FILE` (optional Web Push)

## 4. Offline Training & Model Publishing (Pure Node)

Training uses the built-in zero-dependency Node CPU ridge logistic hazard solver
(`ridge_logistic_hazard/1`, `portable-model/1`).

### Local single-command retrain & publish

```bash
RESET_CONFIG="$PWD/config/tibo-authority-live.json" \
RESET_DATA_DIR="$PWD/data" \
node src/cli.mjs batch optimize --publish
```

Inside a running collector container:

```bash
docker compose exec forecaster-collector \
  node --disable-warning=ExperimentalWarning src/cli.mjs batch optimize --publish
```

Step-by-step (export → train → publish):

```bash
node src/cli.mjs batch export-dataset --output /tmp/dataset
node src/cli.mjs batch train --dataset /tmp/dataset --output /tmp/model-bundle
node src/cli.mjs batch publish-model --bundle /tmp/model-bundle
```

### Remote retrain via S3 / Cloudflare R2 (1-command loop)

Any machine with Node 22 and S3 credentials can pull the latest dataset exported by
`forecaster-collector`, train a portable model in ~1 second, and push the bundle back to
R2 for automatic collector ETag hot-pull:

```bash
S3_SYNC_ENABLED=true S3_ENDPOINT=https://<account>.r2.cloudflarestorage.com \
S3_BUCKET=<bucket> S3_CREDENTIALS_FILE=.secrets/s3_credentials.json \
npm run s3:optimize
```

Or step-by-step:

```bash
node src/cli.mjs batch s3-push-dataset
node src/cli.mjs batch s3-pull-dataset --output /tmp/dataset
node src/cli.mjs batch train --dataset /tmp/dataset --output /tmp/model-bundle
node src/cli.mjs batch s3-push-model --bundle /tmp/model-bundle
node src/cli.mjs batch s3-pull-model
```

## 5. Canonical Reprocessing (Safe Notification Cursors)

When upgrading to a release with feature-schema or extractor changes, deploy the updated
containers first and then run `batch reprocess --apply --baseline-notifications` followed
by `batch optimize --publish` (and optional `collector-once --no-collect`) for a zero-gap
cutover with aligned notification cursors.

Always dry-run first, then apply with `--baseline-notifications` so re-adjudicated
historical outcomes update cursors silently without sending historical alerts:

```bash
# 1. Read-only dry-run
node src/cli.mjs batch reprocess

# 2. Apply & silently align notification cursors
node src/cli.mjs batch reprocess --apply --baseline-notifications

# 3. Retrain & refresh serving snapshot
node src/cli.mjs batch optimize --publish
node src/cli.mjs collector-once --no-collect
```

Existing `authority-reset-review/2` confirmed records in `canonical.sqlite` are accepted
read-only and carried forward without re-calling the LLM.

## 6. S3/R2 Hot Backup & Disaster Recovery

`batch s3-backup` uses SQLite's online `backup()` API (packaging a consistent single-file
`canonical.sqlite` without `-wal`/`-shm` sidecars) via system `tar` (`-czf`), optionally
including Chinese and English Telegram bot state directories:

```bash
node src/cli.mjs batch s3-backup \
  --bot-zh-dir /data-bot \
  --bot-en-dir /data-bot-en
```

Restore safely into a target directory (runs `tar -ztf` path/symlink safety check and
SQLite `PRAGMA integrity_check` before atomic swap; preserves exact notification cursors):

```bash
node src/cli.mjs batch s3-restore \
  --target /data \
  --bot-zh-dir /data-bot \
  --bot-en-dir /data-bot-en
```

## 7. Manual Operator Reset Confirmation

If an operator needs to record a silver-grade manual confirmation (e.g., before Tibo posts):

```bash
node src/cli.mjs confirm-reset --offline --attest-platform \
  --source-status <x_status_id> \
  --actor operator_name \
  --ago-hours 1 \
  --note "Verified platform reset"
```

## 8. Key Diagnostics & Health Signals

- `GET /api/readiness`: shows `serving_ready`, `serving_stage` (`ready` | `blocked`),
  `publication_ready`, `serving_blockers`, `publication_blockers`, `provider_freshness`,
  `canonical_records`, and `model` metadata.
- Context accounts (`OpenAI`, `OpenAIDevs`, `AnthropicAI`, `claudeai`, `GoogleDeepMind`)
  refresh on `context_refresh_interval_minutes` (default 30m) and are fault-isolated from
  the primary confirmation account (`thsottiaux`): context fetch failures are recorded in
  `rsshub-x-timeline-provider` state (`context_feed_errors` / `last_warning`) and never
  degrade `/api/health` or block forecasting.
- `GET /api/evaluation/summary`: exposes walk-forward Brier score, event-window recall,
  ECE, and fold diagnostics.

## 9. CI/CD & Automated Production Releases

Two GitHub Actions workflows separate fast PR verification from tagged releases:

- **`.github/workflows/ci.yml`** (`master` push & PR): runs `npm ci`, `npm run validate`,
  `npm test`, `git diff --check`, and `bash -n` syntax checks on deployment scripts.
- **`.github/workflows/release.yml`** (`v*` tags & manual `workflow_dispatch`):
  1. Verifies the tag commit is an ancestor of `origin/master`, runs full validation,
     tests, `bash -n`, and `docker compose --profile telegram --profile telegram-en config -q`.
  2. Builds the Alpine image locally and runs `scripts/container-smoke-test.sh` under
     read-only container constraints (`demo-seed`, Alpine `tar` round-trip, collector
     healthcheck, and Plane 1 HTTP/Atom routes).
  3. Pushes the verified image to `ghcr.io/dreaifekks/codex-reset-forecaster` (`:<tag>`,
     `:sha-<7>`, and `:latest` for stable tags without `-` suffix) without rebuilding.
  4. If the repository has a `production` GitHub Environment, connects via a restricted
     SSH key (`scripts/ci-ssh.sh` + `scripts/deploy.sh ci`) to run `scripts/deploy.sh live`
     on the production host: pulls the pinned image, runs an optional `S3_SYNC_ENABLED=true`
     pre-cutover R2 backup, snapshots the current image as `crf-rollback:previous`, checks
     out the verified commit, optionally executes `reprocess` (`workflow_dispatch` input
     `reprocess=true`), brings up all 4 services (`--profile telegram --profile telegram-en`
     with `--no-build --remove-orphans`), verifies all 4 container healthchecks plus
     `/api/live` and `/api/health`, and rolls back automatically on failure.

### GitHub `production` Environment configuration

| Kind | Name | Purpose |
| --- | --- | --- |
| Variable | `DEPLOY_HOST` | SSH target `user@host` or `user@host:port` |
| Variable | `DEPLOY_KNOWN_HOSTS` | Pinned host public key line(s) for `StrictHostKeyChecking yes` |
| Variable | `DEPLOY_URL` | Optional deployment URL (defaults to `https://codexreset.dreaife.tokyo`) |
| Secret | `DEPLOY_SSH_KEY` | Dedicated Ed25519 private key bound to `scripts/deploy-gate.sh` |

### Production host (`hetz`) `authorized_keys` restriction

Bind the deploy public key directly to `scripts/deploy-gate.sh` so the key can only trigger
signed `origin/master` tag deployments (never an interactive shell or arbitrary command):

```text
restrict,command="/home/dreaife/docker/codex-reset-forecaster/scripts/deploy-gate.sh" ssh-ed25519 AAAA... crf-deploy-gha
```

Automated tag deployments check out the exact verified tag commit (detached `HEAD`); run
`git checkout master && git pull --ff-only` before manual host git maintenance.
Host-local network/volume overrides (such as external Cloudflare tunnel networks) belong in
`compose.override.yaml` (ignored by git) so `git status` remains clean for automated cutovers.
