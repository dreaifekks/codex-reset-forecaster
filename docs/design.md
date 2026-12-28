# Design baseline

Core design decisions for `codex-reset-forecaster`. See [architecture](architecture.md),
[data contract](data-contract.md), [model contract](model-contract.md),
[notifications](notifications.md), [operations](operations.md), and
[implementation status](implementation-status.md) for details.

## Target & boundaries

- **Operational outcome:** Under `config/tibo-authority-live.json`, a positive outcome is
  a qualifying platform-wide Codex reset/refill completion statement from the configured
  authority identity (`person_tibo_sottiaux`). The system does not observe OpenAI's
  backend and never claims to detect every physical reset.
- **Strict exclusions:** Planned announcements (`scheduled`/`expected`/`started`), rumors,
  banked/voucher credits, narrow single-plan/account resets, non-Codex surfaces, and
  unverified model judgments are never counted as confirmed resets.
- **Silver operator overrides:** An authenticated operator may record an append-only
  `silver` `operator_confirmation` via `cli.mjs confirm-reset` to re-anchor recurrence
  and refractory recovery; it is always clearly labeled separately from official gold
  confirmations.
- **Personal quota excluded:** Personal 5-hour/weekly quotas and reset-voucher optimization
  are deferred downstream (`docs/personal-optimizer.md`).

## Core pipeline & modeling decisions

- **Three-plane isolation:** Read-only web (`forecaster-web`), single-writer SQLite
  collector (`forecaster-collector`), and pure-Node offline training (`batch`).
- **Three-way lightweight inputs:**
  1. Primary confirmation feed (`thsottiaux`) drives outcome adjudication, recurrence,
     and exact authority timing; failures mark the source unhealthy.
  2. Official Codex status context (`OpenAI`, `OpenAIDevs`) feeds simplified 4-kind
     impact signals (`incident`, `degradation`, `quota_issue`, `recovery`) into the
     model's `official_incident_decay` feature.
  3. Competitor context (`AnthropicAI`, `claudeai`, `GoogleDeepMind`) feeds non-rumor
     model/limit releases into `competitor_model_release_decay`.
  Context accounts refresh on a separate interval (30m) and are fault-isolated so
  context hiccups never block forecasts or degrade `/api/health`.
- **Single 168-hour hazard forecast:** One regularized discrete-time survival model
  (`ridge_logistic_hazard/1`, 8 features, analytical Cholesky damped Newton-Raphson) predicts hourly hazards; next-4h, next-24h,
  next-72h, and 7-day heatmaps are derived algebraically from those same 168 slots.
- **Post-outcome cycle transition & authority timing:** A visible confirmed outcome
  consumes its lineage, discounts pre-outcome evidence (`0.5`), re-anchors recurrence,
  and applies a 0–12h refractory curve. Exact future authority windows apply
  `authority-timing-first-event-mixture/2` without double-counting in the learned vector.
- **Deterministic authority post tagger (`authority-reset-review/4`):** Classifies exact
  authority completion statements with zero external HTTP LLM calls, assigning
  `completed_explicit`, `completed_contextual`, or `pending_context` tags and verifying hard
  facts (exact authority anchor, verbatim `completion_quote`, non-banked/non-narrow,
  external `Re @handle` exclusion, causal timestamps). Already-confirmed
  `authority-reset-review/2` and `/3` records remain read-only compatible and carry forward
  without recomputation.
- **Pragmatic readiness:** Once a compatible model converges and required live sources are
  fresh, the service is `ready` (`publication_ready: true`). Walk-forward metrics remain
  transparent diagnostics on `/accuracy` rather than a permanent provisional lock.
