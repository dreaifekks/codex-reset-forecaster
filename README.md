# Codex Reset Forecaster

Hourly probability forecasts for the next platform-wide Codex usage-limit reset announcement.

![Codex Reset Forecast: next 168 hours, hourly probability](public/social-preview-en.png)

Codex usage limits are periodically reset or refilled for paid users and announced
publicly on X. This project collects posts from the configured authority account
(currently Tibo Sottiaux on X) plus lightweight official context (OpenAI / OpenAIDevs
service status and Anthropic / Claude / Google DeepMind competitor releases), then
produces a single 168-hour discrete-time hazard forecast.

**Live site:** <https://codexreset.dreaife.tokyo/en> (Chinese:
<https://codexreset.dreaife.tokyo/>)

## What you get

- **Seven-day forecast page.** Next-4h, next-24h, next-72h, and 7 × 24 hourly heatmap
  derived from one 168-hour forecast.
- **Confirmed reset history.** `/accuracy` and `/en/accuracy` list confirmed resets
  with links to original posts.
- **Recent evidence.** The authority timeline and lightweight Codex/competitor context
  shown alongside (and separate from) model probabilities.
- **Notifications:**
  - Atom feeds: `/feed.xml` (authority & confirmed outcomes),
    `/feeds/experimental.xml` (includes probability watches), and
    `/feeds/probability.xml` (custom horizon & threshold).
  - Opt-in Web Push in the browser when VAPID keys are mounted.
  - Telegram bots: Chinese [@codex_reset_7day_bot](https://t.me/codex_reset_7day_bot)
    and English [@codex_reset_7day_en_bot](https://t.me/codex_reset_7day_en_bot).
- **Read-only JSON API.** `/api/forecast/current`, `/api/evidence/recent`,
  `/api/history/results`, `/api/evaluation/summary`, `/api/health`, `/api/readiness`,
  and `/api/live`.

## Important notes

- **Not official OpenAI telemetry.** Targets public platform-wide Codex reset
  completion statements from the configured authority account. Planned announcements,
  rumors, banked vouchers, narrow tier resets, and model output are never counted as
  confirmed resets.
- **Diagnostics vs. live serving.** Walk-forward evaluation metrics are computed during
  offline training and surfaced on `/accuracy` and `/api/evaluation/summary` as
  transparent diagnostics; live readiness requires a converged compatible model, fresh
  forecast, and fresh primary source.

## Quick start

Requires Node.js 22.16+ (zero runtime npm dependencies; built-in `node:sqlite`).

```bash
npm run validate
npm test
```

### Demo with synthetic data

```bash
RESET_DATA_DIR=/tmp/reset-forecaster-demo npm run demo:seed
RESET_DATA_DIR=/tmp/reset-forecaster-demo npm run demo:start
```

Open <http://127.0.0.1:8787/>. Demo runs are labeled `SYNTHETIC DEMO` and are only for
verifying local mechanics.

### Live profile

```bash
export RESET_CONFIG="$PWD/config/tibo-authority-live.json"
export RESET_DATA_DIR="$PWD/data/tibo-authority"
node src/cli.mjs ingest-archive
node src/cli.mjs process
node src/cli.mjs batch optimize --publish
node src/cli.mjs collector-once --no-collect
npm run start:web
```

In production, `forecaster-web` (read-only) and `forecaster-collector` (SQLite writer)
run as separate services, while pure-Node offline training runs via `batch optimize` or
remotely via `npm run s3:optimize` (`batch s3-optimize`) against an S3/R2 bucket. See
[docs/operations.md](docs/operations.md) for deployment and S3 sync details.

### Docker

```bash
cp .env.example .env
docker volume create codex-reset-forecaster-data-v4-sqlite
docker compose --profile telegram --profile telegram-en up --build -d
curl http://127.0.0.1:8799/api/readiness
```

Prebuilt release images are published to
`ghcr.io/dreaifekks/codex-reset-forecaster` via GitHub Actions on `v*` tags
(after full validation and read-only Alpine container smoke testing) and can be
deployed with `RESET_IMAGE=ghcr.io/dreaifekks/codex-reset-forecaster:<tag> docker compose --profile telegram --profile telegram-en up -d --no-build`.
See [docs/operations.md](docs/operations.md) for the two-tier CI/CD and
restricted SSH deployment runbook.

## Configuration

- **Profiles (`config/`):** `default.json` (baseline) and `tibo-authority-live.json`
  (live deployment). Select via `RESET_CONFIG`.
- **Environment variables:** Documented in `.env.example`.
- **Secrets:** Never put tokens in config or `.env`. Mount secret files read-only via
  `*_TOKEN_FILE` / `*_KEYS_FILE` / `S3_CREDENTIALS_FILE`.

## Project structure

```text
src/providers/           RSSHub X timeline, historical archive monitor, test fixtures
src/pipeline/            Relevance, extraction, linking, outcomes, coverage, collector loop
src/semantic-assistance/ Lightweight LLM timing & reset-review/3 verification
src/model/               14-feature builder, ridge logistic hazard, portable-model/1, batch train/publish
src/storage/             Zero-dependency AWS SigV4 S3/R2 client, system tar.gz, S3 sync/backup
src/store/               SQLite WAL canonical store (node:sqlite) + published JSON reader
src/notifications/       Publication ledger, Atom feeds, Web Push, bounded forecast inputs
src/web/, public/        Read-only Plane 1 HTTP server and ZH/EN UI
src/telegram/            Chinese & English Telegram bot runtime
src/cli.mjs              Batch training, S3 sync, reprocess, and operator CLI
config/, schemas/        Deployment profiles, JSON Schemas, and examples
docs/, test/             Architecture/contracts/operations docs and Node test suite
```

Further reading:

- [Design baseline](docs/design.md)
- [Architecture](docs/architecture.md)
- [Data contract](docs/data-contract.md)
- [Model contract](docs/model-contract.md)
- [Notifications](docs/notifications.md)
- [Operations](docs/operations.md)
- [Implementation status](docs/implementation-status.md)
- [Personal quota optimizer (deferred)](docs/personal-optimizer.md)

## License

Licensed under the [Apache License 2.0](LICENSE). See [THIRD_PARTY_NOTICES.md](THIRD_PARTY_NOTICES.md).
