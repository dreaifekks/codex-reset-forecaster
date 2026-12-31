# Model contract

`codex-reset-forecaster` models platform-wide Codex reset announcements as a supervised,
discrete-time survival problem over hourly slots (`PT1H`), trained and served purely in
Node.js (`portable-model/1`, `ridge_logistic_hazard/1`).

## Formulation

- **Base hazard:** Hourly conditional hazard $h_t = P(T \in [t, t+1) \mid T \ge t, \mathcal{F}_{\text{cutoff}})$
  scored across 168 contiguous future hours using a regularized logistic linear model
  with `winsorized-zscore/1` standardization clipped to `[-3, 3]`.
- **Derived probabilities (exact identities):**
  - First-reset mass in slot $k$: $p_k = h_k \prod_{j < k}(1 - h_j)$
  - Cumulative by slot $k$: $F_k = 1 - \prod_{j \le k}(1 - h_j)$
  - Rolling 4h (and 24h/72h/168h): $1 - \prod_{j=k}^{k+H-1}(1 - h_j)$
  - No-reset across horizon: $S_{168} = \prod_{j=0}^{167}(1 - h_j)$
- **Interval-censored likelihood & labels:** Confirmed outcomes contribute exact
  interval-censored positive likelihood over their `occurred_time_range`. Negative hourly
  examples come ONLY from hours covered by verified `negative_label_eligible` coverage
  assertions (delayed daily-ledger absence); uncovered or pending-review hours are
  censored, never treated as negatives.

## Feature Schema (`reset-features/0.3.3`, 8 Features)

All features use only signals with `available_at <= knowledge_cutoff`, collapsed by
`independence_group_id` so reposts/quotes do not inflate counts:

- **Periodic baseline (4):** 2nd-order Fourier harmonics for `America/Los_Angeles`
  DST-aware local hour-of-day (`daily_sin_1`, `daily_cos_1`, `daily_sin_2`,
  `daily_cos_2`).
- **Renewal / recurrence (1):** `renewal_periodic_kernel` — causal von Mises periodic
  phase kernel `exp(2 * (cos(2 * pi * age / period) - 1))` anchored to median prior
  inter-event interval (`168h` fallback when `< 2` outcomes exist; `0` when no prior
  outcome or `age <= 0`).
- **Intelligence & context (3):**
  - `asserted_time_overlap`: overlap between slot and non-conditioned asserted reset windows.
  - `official_incident_decay`: recency-decayed unrecovered Codex incidents and experience
    issues (`impact.kind !== "recovery"`, weighted `1.0` for official/authority and `0.5`
    for other context, taking max per `independence_group_id`).
  - `competitor_model_release_decay`: maximum recency-decayed non-rumor competitor
    model/limit release signal (e.g., Anthropic/Claude/Google DeepMind).

## Regularization, Conditioning & Safeguards

- **Solver & adaptive ridge (`newton-cholesky-analytical/1`):** Exact analytical
  interval-censored observed Hessian with Cholesky damped Newton-Raphson updates and
  parameter/event adaptive ridge scaling `effectiveLambda = baseLambda * max(1, activeDim / max(1, eventCount))`.
- **Feature support gate (`feature-support-gate/1`):** Zeroes features without minimum
  nonzero positive/negative support or near-perfect collinear duplicates, recording
  `active_mask` inside `portable-model/1`.
- **Post-outcome cycle transition:** Visible confirmed outcomes consume their lineage,
  scale older independent evidence by `0.5` (`post-outcome-evidence-carryover/1`), and
  apply the 0–12h piecewise refractory curve (`post-outcome-refractory-piecewise-hazard-multiplier/1`).
- **Exact authority timing (`authority-timing-first-event-mixture/2`):** Mixes versioned
  phase prior reliability (`scheduled: 0.8`, `expected: 0.55`, `started: 0.9`) into an
  exact asserted authority window using a `0.5`-power tempered baseline intraday shape.
- **Numerical promotion guard (`live-forecast-promotion-guard/2`):** Verifies all 168
  hourly hazards are finite in `[0, 1]`, cumulative probabilities are finite and
  monotonically non-decreasing, and hazards are non-degenerate (not identically `0` or `1`).

## Readiness vs. Walk-Forward Diagnostics

- **Live readiness:** Any converged compatible `portable-model/1` meeting
  `model.minimum_outcomes` with a fresh, integrity-checked forecast and fresh required
  sources sets `serving_ready: true`, `serving_stage: "ready"`, and `publication_ready: true`.
- **Walk-forward diagnostics:** Rolling-origin weekly folds compute Brier score, Brier
  skill, log loss, ECE, fixed-budget recall, and 28-horizon calibration profiles
  (`calibration-profiles.json`), surfaced on `/accuracy` and `/api/evaluation/summary` as
  transparent quality metrics rather than blocking live serving.
