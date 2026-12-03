# Implementation status

This file maps the confirmed MVP requirements to executable evidence. A checked
implementation item means the code path exists and is covered by the repository's
tests; it does not turn synthetic data into evidence of real-world accuracy.

| Requirement | Implementation | Verification |
| --- | --- | --- |
| Provider-neutral collection | Direct X, RSSHub X timeline, X Search Gateway, historical monitor, manual author-timeline JSONL, and fixture adapters with cursors or explicit import clocks, revisioned observations, payload hashes/blobs, isolated failures, and explicit coverage boundaries | provider and data-integrity tests |
| RSSHub exact-evidence origin | Configured account posts/replies/reposts are ingested from JSON Feed with exact X status/author checks, wrapper-snowflake publication time, native relation preservation, conditional requests, and fail-closed ambiguity handling; self-explicit replies recover `primary_statement`, while parent-context-only replies bind the parent root with `derivation: "reply"` and cannot confirm outcomes or activate authority timing; an allowlisted Tibo direct future commitment may use one exact parent for Codex/platform scope only while remaining scheduled, primary, and outcome-ineligible; the finite feed creates no outcome coverage or negative labels | RSSHub provider and integration tests |
| Versioned Tibo-authority outcome | `config/tibo-authority-live.json` defines the operational target as a qualifying platform-wide or unqualified general Codex completion statement from the configured Tibo identity, not all physical backend resets; narrower segments, banked vouchers, `started`, scheduled, expected, summary, and rumor claims remain outside the positive label | configuration, pipeline, and data-integrity tests |
| Delayed daily-ledger coverage | A count-reconciled UTC day may become `negative_label_eligible` only after day-end plus 36 hours and two actual fetch observations spanning at least six hours; pre-grid dates remain outcome discovery and promotion is never backdated | historical-provider and coverage tests |
| Standard records | Four persisted canonical record types (`raw_observation`, `normalized_signal`, `event_candidate`, `reset_outcome`) in `canonical/canonical.sqlite` (`node:sqlite` WAL) with append-only revisions, immutable `audit_events`, exact references, UTC timestamps, half-open intervals, content-addressed `canonical/blobs/`, and explicit historical availability attestations; `prediction`, `impact_episode`, and `publication-event/1` remain non-canonical projections | `schemas/reset-intel.schema.json`, `examples/`, `scripts/validate.mjs`, `test/sqlite-store.test.mjs` |
| Evidence independence | Canonical X status identities collapse direct, Gateway, quote, repost, and summary copies to one root; a quote wrapper with its own reset claim is a new primary statement, while inherited quote text and summaries remain derived evidence | extractor, provider, and data-integrity tests |
| Codex experience taxonomy | Relevant issues and recoveries carry category, severity, lifecycle, affected scope/surfaces, workaround, and evidence basis, including security/privacy, data-integrity, and compatibility failures; they remain visible for audit while initially excluded from the forecast vector | relevance, extraction, API, and website tests |
| Impact follow-up episodes | Current experience revisions are projected purely in memory during snapshot materialization (`projectImpactEpisodes`) by stable topic and bounded time gap with independent-root collapse, lifecycle history, and bounded freshness-decayed pressure (never persisted to canonical storage); pressure remains display/audit-only and cannot alter the 14-feature champion | impact-episode, schema, pipeline, API, and website tests |
| Competitor release context | Model/coding-agent releases and limit changes carry kind, relevance, and stage; only direct/adjacent non-rumor events enter a maximum recency-decayed feature, so repost volume does not amplify it | relevance, extraction, and model-correctness tests |
| Historical cutoff safety | Feature, training, and evaluation paths select the exact revision available at the cutoff; outcome-conditioned discoveries are feature-ineligible; source publication time controls decay while availability controls visibility | cutoff, extraction, and model-correctness tests |
| Hourly survival model | Ridge logistic discrete-time hazard, smoothed renewal-periodic baseline, interval-censored likelihood, raw-unit coefficient priors converted into stored standardized coordinates, explicit optimizer convergence, versioned `[-3, 3]` standardized-feature clipping, and a frozen support gate that zeros inputs without at least three positive events and 24 negative hours or suppresses a near-perfect duplicate | feature-support, model unit, and correctness tests |
| Exact authority timing | One latest exact configured-author statement mixes versioned prior first-event mass into its asserted interval without also entering the learned intent/overlap vector; its phase prior controls total interval mass while a 0.5-power tempered complete-range baseline controls intraday shape, including fractional boundary slots and a zero-baseline duration fallback; an allowlisted direct future reply may use its exact parent for target/platform scope only while the child supplies scheduled phase and time; summaries and inherited quote evidence are excluded, denials cancel old windows, expired windows deactivate, compatible completed outcomes consume the intent and re-anchor recurrence, and four-hour walk-forward scoring uses the same complete-range allocation basis as live forecasts | extraction and authority-timing tests |
| Completed-cycle transition | A visible confirmed outcome immediately consumes its independence lineage, discounts older independent evidence to half weight, re-anchors recurrence, and applies the live 0–12h refractory recovery before any new authority timing statement | evidence-epoch, refractory, and model-correctness tests |
| Live refit guard | A candidate refit is blocked before provisional issue or promotion when same-snapshot positive clip contributions combine past the limit, raw cumulative probability saturates at 4/24/72 hours, or an OOD probability anomaly occurs; an older provisional fallback must pass the same current guard | live-forecast-guard, readiness, and scheduler tests |
| Provisional bootstrap | The live profile immediately batch-fits eligible history at a frozen cutoff and may issue a forecast marked `validation_status: provisional` as soon as the fit converges and reaches its configured ten-outcome minimum, before the slower strict evaluation attempt finishes; readiness separates `serving_stage: provisional` from validated `publication_ready` and does not claim validated 80% recall | pipeline, readiness, schema, and configuration tests |
| Weekly forecast | One immutable prediction containing 168 contiguous future hourly slots and derived first-event, cumulative, no-reset, and complete rolling-4h probabilities where available | integration test and runtime validator |
| Forecast settlement | Append-only pending, positive, negative, or censored four-hour settlements with exact prediction/outcome refs and coverage evidence | settlement integration test |
| Model promotion | Rolling-origin evaluation uses one fixed alert budget per fold for both recall and false-alert accounting; promotion checks convergence, the current compatibility signature, paired folds, Brier skill, calibration, and challenger improvement | model-correctness and integration tests |
| Forecast website | 4h, 24h, and 7×24 projections of the same prediction, green intensity, exact tooltips, distinct current-source health, historical-label maturity delay, and sample sufficiency rather than one overall-health score, an exact-source Tibo timeline (including unclassified posts), ranked impact episodes explicitly separated from reset probability, separate Codex-experience and competition evidence groups, a deprecated one-version `community` API alias, and a notification read-model dialog backed by 28-horizon last-good/SWR profiles, an immediate final slider load, a four-standard-deviation display range, and a two-standard-deviation new-browser suggestion; all public display data comes from an atomically replaced in-memory last-good read model and never falls back to canonical scans | API integration, pipeline-worker, profile-worker, and UI-helper tests; browser audit remains a release check |
| Historical-results website | Latest eligible confirmed outcomes with occurrence and verification times plus exact official or operator provenance; operator rows are visibly `silver`, and the page remains independent of evaluation availability and exposes no model-performance claims | API integration, manual-reset, and UI-helper tests; Playwright browser audit remains a release check |
| Publication event ledger | Non-canonical append-only `publication-event/1` audit rows with exact source revisions, stable event/entity IDs, contiguous sequence cursor, baseline-only initialization, occurrence-bounded first-confirmation expiry, material public corrections only, outcome-first ordering, hysteretic experimental watches, correction links, and replay idempotency | publication schema/example validator and notification-projector tests |
| Atom and Web Push | Default Atom feed and push topics contain authority/outcome events only; the shared experimental feed remains explicit, while parameterized Atom and opt-in Web Push apply one versioned 1..168h horizon/threshold rule over a bounded eligible-forecast input stream with silent baseline, hysteresis, expiry, and per-subscription cursor; the UI exposes the same rule plus an as-issued historical distribution/reliability profile; Web Push is disabled until a protected persistent VAPID key file is mounted and public subscription mutations have edge rate-limit/challenge protection | notification-feed, subscription-policy, probability-profile, web-notifications, UI-helper, and web-push tests |
| Telegram bot | One public Bot accepts ordinary users only in their own private chats, keeps explicit groups read-only, separates administrator commands and operations alerts, rate-limits ordinary commands, supports stable plus versioned 1..168h/1%..99% probability subscriptions (`experimental` remains a 4h/50% alias), silently baselines/reset-recovers its forecast-input cursor, rejects events emitted before each dynamic subscription started, requests sparse points only for distinct active horizons (tail/gate only when none), binds queued probability jobs to preference generation/hash and current outcome gate, defaults presentation to Asia/Tokyo/UTC+9 while canonical time stays UTC, and keeps bot-ID-bound single-writer delivery state | telegram-runtime tests and container health check |
| Origin traffic operations | Privacy-preserving one-minute/UTC-day route aggregates, complete-day growth against a seven-day median, five-minute user-impact/resource-pressure evaluation, lightweight liveness, protected admin summary, and an independent transition-alert cursor that never enters model/publication data | traffic-monitor and Telegram operations tests |
| Ten-minute operation | Non-overlapping 10-minute collection and hourly-slot feature/forecast refresh in a dedicated worker isolate, exact coverage-recheck wakeups, at-most-daily batch train/evaluate attempt, frozen training cutoff, stable model fallback, atomic `serving-snapshot/3` publication, and uninterrupted HTTP service from the prior read model while work runs or fails | scheduler, pipeline-worker, read-model, pipeline, and Docker smoke tests |
| Three-plane architecture | `forecaster-web` (zero `node:sqlite`/`SqliteStore` imports; strictly read-only `<data_dir>/published/` + `<data_dir>/delivery/`), `forecaster-collector` (single online writer backed by `SqliteStore` WAL `canonical/canonical.sqlite`, SQLite `normalization_cursors`, `processRecords` incremental watermark short-circuit, content-addressed `canonical/blobs/`, `published/*.jsonl` tail self-healing, hot-reloading `models/active-model.json`, in-memory 168-slot inference and impact episode projection, bounded `forecast-inputs.jsonl`), and offline compute-agnostic `batch` (`training-bundle/1` ↔ `model-bundle/1`, `ridge_logistic_hazard/1` and `mlp_tabular_hazard/1` via Node CPU or `scripts/train_external.py` on CPU/GPU/TPU) plus read-only slimming `migrate-v1` and `migrate-v2` tools | isolation, SQLite store, watermark short-circuit, JSONL tail-repair, portable-model, Python trainer, and v1/v2 migration tests |
| S3/R2 cross-device sync and backup | Zero-dependency Node and Python AWS SigV4 S3 clients + PAX/USTAR `.tar.gz` archiver over a single bucket (`datasets/latest.tar.gz`, `models/latest.tar.gz`, `snapshots/state-latest.tar.gz`), fault-isolated collector ETag model hot-pull, interval/outcome-triggered dataset push, periodic online SQLite hot backups via `node:sqlite` `backup()` (single-file `DELETE`-mode `canonical/canonical.sqlite` with zero `-wal`/`-shm` sidecars), `scripts/train_external.py --s3` one-command external loop, and safe staged `batch s3-restore` with pre-swap SQLite integrity verification preserving exact notification cursors without polluting `config_hash` | `test/s3-sync.test.mjs` with real SigV4 Mock S3 and `test/three-plane-architecture.test.mjs` |
| Personal quota optimizer | Deferred by confirmed MVP scope | `docs/personal-optimizer.md` |

## Local mechanics evidence

The fixed synthetic run below exercises the complete ingestion-to-publication path
without claiming real-world accuracy:

```bash
RESET_DATA_DIR=/tmp/codex-reset-forecaster-v023-20260722 \
  node src/cli.mjs demo-seed --now 2026-07-22T18:00:00Z
RESET_DATA_DIR=/tmp/codex-reset-forecaster-v023-20260722 \
  npm run demo:start
```

The resulting scores are deliberately not pinned in this document: they can change
when the algorithm or fixture changes and are printed by the command for that exact
run. The website labels them `SYNTHETIC DEMO`, and readiness keeps
`real_walk_forward_acceptance_proven` false.

## Invalidated historical score

An earlier local experiment inferred negative coverage from a contiguous date grid
on a third-party reset archive and selected precursor posts by following links from
known reset posts. That process was outcome-conditioned and could not prove that
unlisted hours were negatives. Its reported recall, Brier, calibration, false-alert,
and promoted-champion results are invalid as acceptance evidence.

The adapter now stores the complete HTML, parsed grid, hashes, and append-only
coverage assertion. Under the default archive profile, the assertion is
`outcome_only`, and linked discoveries carry `feature_eligible: false`. Neither
can create training negatives or historical forecast features.

The narrower `config/tibo-authority-live.json` profile uses a separate,
independently attested daily authority-ledger contract for the outcome “qualifying
Tibo completion statement.” A grid day starts pending and becomes
`negative_label_eligible` only when the same ledger is seen in at least two real
fetches separated by six hours or more and the final observation is at least 36
hours after UTC day-end. Days before the grid starts are still
outcome-discovery-only. `replay_available_at` is the later promotion fetch, not
day-end, so first deployment does not manufacture historical knowledge.
Previously saved evaluations and champions are rejected by version/compatibility
checks rather than silently reused.

## Provisional bootstrap and remaining validated acceptance

The Tibo-authority definition and delayed daily-ledger contract are implemented.
The live service now has eligible historical coverage and a compatible,
converged challenger trained from it. The live profile now permits that existing
history to be batch-fit immediately and, once its ten-outcome bootstrap minimum is
met, served as a clearly labeled provisional forecast. It does not wait for future
wall-clock data merely to start training. Strict causal walk-forward and immutable
as-issued validation continue in the background without blocking that provisional
use. A compatible `as_issued` sample below 1,008 windows or 20 eligible events
remains preliminary operator diagnostics; it does not change promotion,
publication readiness, or the model's provisional status. The public historical
page does not show those diagnostics. It independently lists only current-contract
confirmed outcomes and exact official sources, so evaluation readiness cannot hide
factual history.

The current honest state is still not `validated`: no causal out-of-sample fold has
matured under the new availability clock, and no compatible champion satisfies the
original validation gate. A provisional response therefore must not say that 80%
event-window recall or production accuracy has already been verified.

Validated live accuracy still requires all of the following:

1. keep the service running with `config/tibo-authority-live.json` so each new
   closed UTC ledger completes the 36-hour/two-fetch/six-hour stability gate;
2. keep collecting adequate
   `negative_label_eligible` coverage;
3. evaluate at least 1,008 hourly windows and 20 eligible events;
4. report live settlements under `as_issued` without substituting archive replay;
5. pass the frozen fixed-budget recall, Brier-skill, calibration, convergence, and
   compatibility gates on data that did not influence the policy design.

Provider signals continue to refresh hourly-slot as-of features and forecasts on
the 10-minute pipeline cadence. Model parameters are batch-refit at most every 24
hours from labels mature at the frozen training cutoff. Confirmed positive
intervals do not wait for negative-label coverage to extend across the event hour;
complete coverage is still mandatory before any hour can become a negative example.
Records that arrive during a fit are left for the next batch rather than
restarting the running optimizer. Each due batch performs the training and
compatible walk-forward evaluation attempt in the same pipeline run; there is no
separate weekly evaluation scheduler.

Use `node src/cli.mjs status` or `GET /api/readiness` to inspect those gates without
printing credentials. Readiness reports synthetic-only and outcome-only data
separately and sets `real_walk_forward_acceptance_proven` only for a passing,
compatible evaluation using currently configured, non-synthetic,
negative-label-eligible coverage. It also blocks publication for stale forecasts,
stale exact sources, a current pipeline error, or an incompatible champion.

## Current release and contract versions

Version `0.8.0` with canonical contract `reset-intel/0.2` implements the
three-plane decoupled architecture (`forecaster-web`, `forecaster-collector`,
and compute-agnostic offline `batch` via `training-bundle/1` ↔ `model-bundle/1`
and `portable-model/1`), while keeping the personal optimizer as a post-MVP TODO. Synthetic fixtures
exercise the mechanics only. Any model or evaluation artifact created under the
older inferred-archive-coverage policy is incompatible with the current feature,
deduplication, coverage, and evaluation contracts and must not be served as current
evidence. The Tibo-authority outcome definition and delayed daily-ledger coverage
contract are checked in. The live profile batch-fits existing eligible history
immediately as a provisional bootstrap; no claim of validated 80% performance
follows from that fit. The `validated` status still requires at least 1,008
evaluated hourly windows, 20 eligible events, and a compatible challenger that
passes the fixed-policy walk-forward and calibration gates.

The current checked-in configuration contract is `provider-config/0.3.9`, with
`reset-taxonomy/0.3.1`, `reset-features/0.3.1`, `reset-dedup/0.2.3`, extractor
rules `0.3.7` (`reset-extract/rules-0.3.7`), and semantic reset review policy
`authority-reset-review/2` (`window_hours: 36`, `transient_retry_minutes: 10`,
`maximum_posts: 32`).
The historical-monitor adapter is producer version `0.4.0`, which reads
`observed-*` archive cards as asserted observation times; under
`live_evidence_policy.coverage_providers: ["historical_monitor"]`, it writes zero
post-cutover `raw_observation` records and leaves pre-cutover coverage assertions
(`end <= effective_at`) immutable while continuing to evaluate and stabilize
post-cutover UTC days (`end > effective_at`) via X oEmbed plus the 36-hour lag
and six-hour two-fetch stability gate. The model contract also binds the
`winsorized-zscore/1` transform:
standardized feature values are clipped to `[-3, 3]` during fitting and live
inference. Coefficient priors use raw-feature logit units and are converted into
the standardized training coordinates recorded in each artifact.

Once a qualifying completion outcome is visible, the live profile immediately
starts a new recurrence cycle. It consumes the completed evidence lineage, halves
the carry-over of independent evidence published before the outcome boundary, and
applies a versioned 12-hour refractory recovery to near-term hazards. A new exact
authority statement after completion may still raise the next-cycle forecast.
An exact day-level authority statement raises probability for that day without
flattening all of its hours: policy `authority-timing-first-event-mixture/2`
uses a `0.5`-power tempered baseline first-event shape inside the asserted
window, with duration-uniform allocation only when the baseline has no usable
mass.
