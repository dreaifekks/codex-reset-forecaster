# Implementation status

Maps core requirements to current code and contract versions (`0.9.5`).

| Area | Current implementation | Verification |
| --- | --- | --- |
| Three-plane architecture | `forecaster-web` (strictly read-only over `published/*`, zero SQLite/pipeline imports), `forecaster-collector` (single SQLite WAL writer in `canonical/canonical.sqlite`, 10-minute cadence), and pure-Node offline `batch` CLI (`training-bundle/1` ↔ `model-bundle/1`) | `three-plane-architecture.test.mjs`, `sqlite-store.test.mjs` |
| Data sources | `rsshub_x_timeline` (exact primary confirmation identity `thsottiaux` + fault-isolated 30-min context accounts `OpenAI`, `OpenAIDevs`, `AnthropicAI`, `claudeai`, `GoogleDeepMind`), `historical_monitor` (delayed daily-ledger coverage with 36h lag & 6h two-fetch stability), and `fixture` (demo/tests) | `rsshub-x-provider.test.mjs`, `historical-monitor-provider.test.mjs` |
| Extraction & review | Deterministic rules (`0.3.10`) with simplified 4-kind `claim.impact` (`incident`, `degradation`, `quota_issue`, `recovery`), competitor context classification, and `authority-reset-review/4` deterministic post tagger/scorer (`deterministic-post-tagger`, external HTTP LLM retired; read-only & zero-recomputation carry-forward compatibility for existing `authority-reset-review/2` & `/3` and historical `semantic_assistance` records) | `extraction.test.mjs`, `topic-relevance.test.mjs`, `reset-review.test.mjs` |
| 8-feature survival model | Pure-Node analytical Cholesky damped Newton-Raphson `ridge_logistic_hazard/1` (`portable-model/1`) with `America/Los_Angeles` DST-aware daily Fourier periodic baseline, causal von Mises periodic renewal kernel, `asserted_time_overlap`, `official_incident_decay` (official + Codex issues), `competitor_model_release_decay`, winsorized z-score clipping `[-3, 3]`, paired-harmonic feature-support gate, post-outcome refractory recovery, and `authority-timing-first-event-mixture/2` | `model-correctness.test.mjs`, `authority-timing.test.mjs`, `post-outcome-refractory.test.mjs`, `feature-support.test.mjs` |
| Live readiness & guard | Numerical safety promotion guard (finite `[0, 1]` hazards, monotonic cumulative probabilities, non-degenerate). Converged compatible model + fresh forecast + fresh primary source → `serving_ready: true`, `serving_stage: "ready"`, `publication_ready: true`; walk-forward metrics remain non-blocking diagnostics | `live-forecast-guard.test.mjs`, `web-trust.test.mjs`, `offline-batch-training.test.mjs` |
| Web & Notifications | Bilingual ZH/EN UI (`/` and `/en`), confirmed reset history (`/accuracy`), full-width Tibo timeline, Atom feeds (`/feed.xml`, `/feeds/experimental.xml`, `/feeds/probability.xml`), opt-in Web Push, and isolated ZH/EN Telegram bots | `web-trust.test.mjs`, `notification-*.test.mjs`, `web-push.test.mjs`, `telegram-runtime.test.mjs` |
| S3/R2 sync & backup | Zero-dependency Node AWS SigV4 client + system `tar` (`-czf`/`-xzf`/`-ztf` with traversal/symlink guards), collector ETag model hot-pull, `batch s3-optimize` one-command remote retrain, and SQLite online `backup()` + staged `s3-restore` | `s3-sync.test.mjs` |
| Personal optimizer | Deferred post-MVP | `docs/personal-optimizer.md` |

## Active contract versions

- Canonical record schema: `reset-intel/0.2`
- Configuration contract: `provider-config/0.3.10`
- Taxonomy / features / dedup: `reset-taxonomy/0.3.1`, `reset-features/0.3.3` (8 features), `reset-dedup/0.2.3`
- Extractor: `rule-claim-extractor` `0.3.10` (`reset-extract/rules-0.3.10`, `reset-topic-relevance/7`, `extractor-semantic-policy/9`)
- Authority reset review: `authority-reset-review/4` (`deterministic-post-tagger`, read-only compatible with `authority-reset-review/2` & `/3`)
- Model artifact: `portable-model/1`, `ridge_logistic_hazard/1`, `winsorized-zscore/1`, `identity-hourly-hazard/1`
- Authority timing & refractory: `authority-timing-first-event-mixture/2`, `post-outcome-refractory-piecewise-hazard-multiplier/1`, `post-outcome-evidence-carryover/1`
- Publication & serving: `serving-snapshot/3`, `publication-event/1`, `publication-policy/2`
