# Repository instructions

## Project role

Single-maintainer Codex reset timing forecaster: provider normalization, evidence
lineage, confirmed outcome records, 14-feature hazard snapshots, 168-hour probability
forecasts, and notification delivery (Atom, Web Push, Chinese/English Telegram bots).

## Three-plane architecture

- **Plane 1 (`forecaster-web`, `src/web/`)**: Strictly read-only HTTP server. Never
  import `node:sqlite`, `SqliteStore`, pipeline, model, or provider modules. Reads
  only atomic snapshots under `<data_dir>/published/` (and writes only Web Push
  subscriptions under `<data_dir>/delivery/`).
- **Plane 2 (`forecaster-collector`, `src/collector.mjs`)**: Single online writer
  using `SqliteStore` (`canonical/canonical.sqlite`, `node:sqlite` WAL). Runs
  collect → extract/review → link/adjudicate → 168-hour inference → atomic snapshot
  projection every 10 minutes.
- **Plane 3 (offline `batch`, `src/cli.mjs`)**: Pure-Node zero-dependency training
  (`ridge_logistic_hazard/1`), evaluation, S3/R2 sync (`batch s3-optimize`,
  `s3-backup`, `s3-restore`), and canonical reprocessing.

## Hard domain invariants

- Store canonical timestamps as RFC 3339 UTC and intervals as half-open `[start, end)`.
- Causality: use only records with `available_at <= knowledge_cutoff` when building
  features, training sets, or evaluations.
- Never treat an announcement, rumor, banked/voucher reset, narrow-tier reset, or
  unverified LLM output as a confirmed platform reset (`reset_outcome`).
- Collapse quotes, reposts, and duplicates to independent evidence roots before
  feature computation.
- Model hourly conditional hazard (`ridge_logistic_hazard/1` in `portable-model/1`);
  derive rolling 4h/24h/72h/168h probabilities from the same 168 hourly hazards.
- Never put personal quota state or reset-voucher policy into the platform model
  (deferred to `docs/personal-optimizer.md`).
- Keep `canonical/canonical.sqlite` 4 core tables (`canonical_records`, `audit_events`,
  `normalization_cursors`, `store_meta`) backward-compatible with `v4-sqlite`.
- When running `batch reprocess --apply`, pass `--baseline-notifications` so
  reprocessed historical outcomes silently advance cursors instead of spamming alerts.

## Single-maintainer anti-over-defensive rules

- Keep code direct and proportionate to a single-maintainer project.
- Do not add speculative provider abstractions, unused ML backends, custom binary
  parsers when standard OS tools (`tar`) suffice, or self-built APM frameworks.
- Do not add legacy v1/v2 migration code or triple-redundant hash/regex checks
  second-guessing structured LLM JSON beyond minimal hard-fact verification.
- Do not block live readiness with multi-week sample walls once a compatible model
  has converged and required live sources are fresh; keep walk-forward metrics as
  honest diagnostics rather than permanent provisional locks.
- Preserve existing `v4-sqlite` read-only compatibility (including already-confirmed
  `authority-reset-review/2` records) without re-invoking LLMs on settled history.

## Documentation & verification

- `README.md`: external overview, quick start, configuration, and links.
- `docs/design.md`, `docs/architecture.md`, `docs/data-contract.md`,
  `docs/model-contract.md`, `docs/implementation-status.md`, `docs/operations.md`:
  keep concise and aligned with code and `schemas/*.json`.

Run before committing:

```bash
npm run validate
npm test
git diff --check
```
