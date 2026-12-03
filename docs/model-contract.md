# Model contract

## Prediction target

The outcome definition is versioned and included in the model contract hash.
Under `config/tibo-authority-live.json`, the target is a qualifying primary
statement from the configured Tibo identity that a platform-wide Codex quota
reset/refill completed. The versioned live policy also treats a completed general
Codex reset statement as platform-wide when it has no narrower plan, account, or
region qualifier. This is a deliberately observable operational label; it does
not represent every physical backend reset. Banked vouchers, narrower segments,
`started`, scheduled, expected, rumor, summary, or model-generated claims are not
positive outcomes.

The internal resolution is one hour. A week therefore has 168 hourly anchor
positions. At anchor `t`, the conditional hourly hazard is:

```text
h_t = P(reset in [t, t+1h) | no earlier reset, information available at t)
```

The product-facing rolling four-hour probability is:

```text
P(reset in next 4h) = 1 - product(1 - h_(t+k)), k = 0..3
```

When modeling the first reset in the horizon:

```text
q_t = h_t * product(1 - h_j), j < t
P(no reset in horizon) = product(1 - h_j), all horizon slots j
```

Here, `reset` is shorthand for the qualifying outcome defined by the selected
versioned profile. The `q_t` values plus the no-outcome probability sum to one. If
recurrent outcomes are later supported, the record declares that event process
explicitly and consumers must not apply the first-event identity.

## Version 0.3 model

Use a strongly regularized Bayesian or ridge discrete-time hazard model:

```text
logit(h_t) = intercept
           + smooth_weekly_periodicity(t)
           + time_since_last_reset(t)
           + intelligence_features(t)
```

The checked-in MVP implements the ridge-logistic form above. Its penalty is centered
on versioned coefficient priors. Most features use a zero prior; asserted-time
overlap and configured-author incident evidence use small non-zero priors. Exact
configured-author reset intent is handled by the authority timing conditioner
instead of a learned coefficient. Configured priors are logit changes per raw
feature unit; `raw-feature-logit-per-unit/1` multiplies them by the stored training
scale before applying ridge in standardized coordinates. The trained artifact
stores both raw and effective prior vectors plus optimizer method, objective,
gradient norm, iteration count, tolerance, and convergence status. Reaching
`max_iterations` is a failed training attempt, not convergence, and such a
challenger cannot be promoted.
The current envelope is `reset-model-artifact/0.3.2`, with model versions under
the `reset-model/0.3.2-*` prefix. Serving rejects an envelope or version prefix
that does not match the model contract, even when its remaining fields are
otherwise self-consistent.
A complementary log-log link remains a compatible challenger family, but it must
pass the same walk-forward and calibration gates before becoming validated or
replacing a validated champion. A provisional bootstrap remains explicitly
unvalidated even when its optimizer converges.

The periodic baseline never learns 168 unrelated parameters. The current feature
schema uses this causal, smoothed renewal-periodic score:

```text
renewal = mean exp(-0.5 * ((log1p(age) - log1p(old_gap)) / 1.0)^2)
daily   = mean circular_gaussian(target_hour, old_event_hour, bandwidth=6h)
weekly  = mean circular_gaussian(target_week_hour, old_event_week_hour, bandwidth=36h)
renewal_periodic_kernel = renewal + daily + 0.5 * weekly
```

For live forecasts, only confirmed outcomes with `known_at <= knowledge_cutoff`
enter these terms. A labeled archive replay may instead use the separately
attested `replay_available_at`; it never rewrites canonical `known_at`. The broad
kernels are intentional: they express a smooth renewal and periodic baseline
without memorizing individual dates or hours.

The trained version `reset-features/0.3.1` remains small and interpretable:

- three weekly Fourier harmonics and two daily Fourier harmonics;
- the renewal-periodic kernel above;
- overlap between asserted event ranges and the target slot;
- recency-decayed configured-author incident evidence;
- one maximum recency-decayed value for direct or adjacent non-rumor
  competing-model, coding-agent, or limit context.

These are fourteen model inputs. Community volume, momentum, resonance, and
disagreement are deliberately absent. Codex experience issues and recoveries are
retained as structured canonical evidence with severity and lifecycle, but are
display/audit-only in this version. Their append-only impact episodes may compute
a bounded, freshness-decayed pressure for persistence and follow-up display, but
that pressure is not a fifteenth feature and cannot alter champion inference.
Promoting any experience-impact measure into the probability vector requires a
separately versioned challenger and causal walk-forward evidence.

The competitor value uses the maximum eligible decay rather than a sum. Quotes,
reposts, repeated reports, and multiple descriptions of one release therefore
cannot amplify the feature through attention volume.

Before optimization, `feature-support-gate/1` checks every learnable input against
the frozen training sample. A feature needs a non-zero value in at least three
independent positive event intervals and 24 negative hours. Features that fail
either class-support threshold, have zero variance, or duplicate another supported
column at absolute correlation `0.995` or above are fixed to weight and applied
prior zero. The artifact records every support count, reason, collinearity group,
configured prior, and applied prior. This keeps a one-event context coincidence
from becoming a learned rule while retaining the canonical feature for future
refits after it has real counterfactual support.

Provider coverage, delay, and health remain in the feature snapshot's data-quality
metadata but are excluded from the probability vector. They describe whether the
forecast is trustworthy; they must not become a proxy label for whether a reset
occurred. Product surfaces must distinguish current source health, historical-label
maturity delay, and sample sufficiency; no single feature-quality score represents
overall data or service health. The renewal-periodic kernel and competitor context
start at a zero prior and remain fixed at zero until both positive and negative
support thresholds are met.

Version `winsorized-zscore/1` standardizes each feature with the training mean and
scale, then clips the standardized value to `[-3, 3]` in both optimization and
live inference. The transform version and clip are stored in the model artifact
and included in the model contract. This bounds the influence of live feature
values when a feature had near-zero variance in the training sample without
changing the raw canonical feature snapshot.

Other extracted evidence remains in canonical records and may be evaluated by a
challenger, but it is not automatically added to the champion. This prevents a
small event history from fitting dozens of weak context fields.

### Exact authority timing condition

An exact primary statement from a configured confirmation identity may carry
stronger timing semantics than an ordinary learned feature. Version
`authority-timing-first-event-mixture/2` first computes the model's baseline
first-event masses `b_t` and no-reset mass `b_inf`. For the one latest active,
independent authority statement, it distributes an authority mass `q_t` over the
complete remaining portion `R` of the asserted half-open interval. A statement
that names only a day changes the probability assigned to that day; it does not
assert that every hour within the day is equally likely.

For each hourly slot, `u_t` is its overlap duration divided by `|R|`. The
baseline conditional hazard is exposure-adjusted for a partial first or last
slot, then converted to a first-event mass within `R` and normalized as `s_t`.
The configured power `a` tempers the baseline density relative to the duration
prior:

```text
e_t = 1 - (1 - h_t) ^ overlap_fraction_t
w_t = survival_within_R_t * e_t
s_t = w_t / sum(w)
q_t = normalize(u_t * (s_t / u_t) ^ a)
```

The default `within_window_baseline_power` is `0.5`: `0` is duration-uniform,
`1` preserves the complete baseline first-event shape, and the midpoint keeps
historical peaks and troughs while shrinking them toward uniform. If the
baseline has effectively zero mass, or the allocation basis cannot cover all of
`R`, the policy fails safely to duration-uniform allocation. The published
distribution remains:

```text
m_t   = (1 - r) * b_t   + r * q_t
m_inf = (1 - r) * b_inf + r * q_inf
```

It then converts `m_t` back to conditional hourly hazards before deriving the
rolling four-hour values. Reliability `r` controls how much total probability
the statement moves into its window; `a` controls only the relative timing
inside that window. This reduces first-reset mass outside the interval while
preserving a distribution that sums to one. A confirmed reset consumes the old
statement and becomes the
explicit recurrence anchor of the next first-reset forecast; model parameters do
not need to be retrained for that re-anchoring.

Only exact plain-text primary statements can activate this path. A post with a
native quote or reply relation can still be primary when its own text makes the
operational claim. A quote wrapper that only inherits quoted content remains
derivative. Likewise, a reply that is relevant only through its resolved parent
must bind the parent evidence root with `derivation: "reply"` even when the reply
author is a configured authority. Aggregator/Grok summaries, derivative quotes,
parent-context-only replies, reposts, outcome-conditioned discoveries, rumours,
completed claims, and non-target scopes cannot activate the conditioner or confirm
an outcome. Exact authority reset intent remains a diagnostic snapshot field but
is excluded from the learned feature vector, and its asserted overlap is also
excluded from the baseline, so the conditioner is the only probability path for
that evidence. A later exact denial cancels an earlier active window. An asserted
window expires at its half-open end, while a compatible confirmed outcome after
the statement consumes it as soon as that outcome is visible. Baseline overlap
uses the same lifecycle, so pre-reset evidence cannot keep probability elevated
after the reset. The default phase priors are `0.80` for scheduled, `0.55` for
expected, and `0.90` for started.

One context-dependent path is a direct future reset commitment from an
identity in the versioned `extractor.authority_reply_identity_ids` allowlist. Its
exact reply parent may establish only target-product and platform scope. The child
keeps its own primary root and supplies the scheduled phase and asserted time; the
parent cannot supply authority, phase, timing, or outcome semantics. Indirect,
uncertain, negative, mixed-phase, personal-scope, and unresolved-parent cases fail
closed.

`authority-reset-review/2` additionally supports source-verified completion
statements whose scope is supplied by multi-hop native quote/reply context (up to
four hops), a prior within-window non-banked authority reset announcement (and
its quoted parent), and authoritative product background. The authority wrapper
must itself assert completion in a non-conditional, non-negated clause (a later
sentence teasing another future reset does not negate today's completed clause,
nor does a later single-tier bug report). The AI proposes verbatim evidence
citations; deterministic source, clause-level completion, scope, banked-parent,
identity, and knowledge-time checks must pass before the existing outcome
adjudicator confirms an event. Copies and quoted chains are not independent votes.
Unresolved reviews censor negatives across training, walk-forward, issued
evaluation and settlement; review confidence never enters the reset probability.
Both review policy and semantic model configuration are bound into the
extractor/model contract.

These values and the within-window allocation basis are deliberately recorded as
`versioned_prior_non_exhaustive_statement_history`, not learned reliability.
Recent-author exports and the completed-outcome ledger do not prove that every
timed statement was collected, so unmatched statements cannot yet provide an
unbiased failure denominator. Walk-forward evaluation applies the same
conditioner; a future learned reliability artifact must first bind exhaustive
statement coverage, exact evidence revisions, and out-of-sample evaluation.
Walk-forward scoring constructs the same complete remaining `R` allocation
basis before projecting its mass into each four-hour scoring window; it must not
renormalize the shape independently inside each four-hour block.

### Completed-cycle carry-over and refractory recovery

`post-outcome-evidence-carryover/1` treats the latest eligible confirmed outcome
as an evidence epoch boundary. Signals in the outcome's independence lineage have
zero carry-over. Independent signals published before the outcome range end keep
weight `0.5`; signals published at or after that boundary keep weight `1`. The
same policy is used by live snapshots, fitting, and walk-forward evaluation and
is bound into both the feature schema and model contract.

The live profile then applies
`post-outcome-refractory-piecewise-hazard-multiplier/1` to the baseline hourly
hazards: `0h=.001`, `1h=.002`, `4h=.01`, `8h=.10`, and `12h=1`, with linear
interpolation. This changes the conditional probability of the next outcome; it
does not create a negative training label. Refractory conditioning precedes exact
authority timing so a genuinely new statement can raise the next-cycle forecast.

For the X-first MVP, the configured inputs are limited to exact Tibo posts,
replies, and reposts available before the cutoff plus Codex-experience and
competitor-release context. A Tibo statement used to confirm an outcome cannot be
exposed as a feature to an earlier historical forecast. RSSHub may transport exact
statements from configured accounts but its finite feed never supplies outcome
completeness. Raw post count is never substituted for independent evidence.

Availability and recency are different clocks. `available_at` determines whether a
record is visible at a cutoff; a verified source publication or asserted event time
determines signal age. If an aggregator fetches an old post today, that fact may
become newly visible today but it does not become a fresh product event. Signals
selected by following links from a known outcome are feature-ineligible.

Raw author identifiers, raw post counts, free text, and high-dimensional embeddings
are not version 0.3 prediction features. Embeddings may assist event linking.

## Cross-vendor data

Other vendors may contribute to shared relationships without becoming OpenAI labels.
A later hierarchical model may use:

```text
vendor hazard = vendor baseline
              + shared activity/incident relationships
              + vendor-specific evidence effects
```

Vendor-specific effects remain strongly regularized. Cross-vendor features are
promoted only after walk-forward ablation demonstrates stable incremental value.

## Labels and censoring

- Gold and silver outcomes may settle model labels with appropriate quality weight.
- Under the live Tibo-authority profile, only a qualifying `completed` primary
  statement from the configured identity can be positive. `started`, scheduled,
  expected, rumor, summary, and predicted event candidates remain signals or
  features only.
- A reset known to occur within `[L, U)` uses one interval-censored likelihood over
  the eligible hourly hazards rather than one positive label per overlapping hour
  or an invented exact timestamp.
- A healthy, sufficiently observed period without a reset may be negative.
- A provider outage, missing coverage, or unresolved outcome creates a censored or
  pending period, not a negative.
- Overlapping rolling four-hour views are derived outputs, not independent training
  samples.

For the live profile, an absent qualifying statement becomes a negative only
through the versioned UTC daily-ledger contract. A grid day must be observed at
least twice across six actual hours, and its final observation must occur at least
36 hours after day-end. Pre-grid time remains outcome-discovery-only. The
promotion's actual fetch time is its replay availability, so the first deployment
cannot manufacture earlier as-of coverage.

## Online lifecycle

New information follows two paths:

1. Provider signals enter the next 10-minute pipeline run's hourly-slot as-of
   feature snapshots and forecast without waiting for a parameter update.
2. Model parameters are batch-refit at most once every 24 hours, using mature
   confirmed positive intervals available by the frozen training cutoff, plus
   negative hours drawn only from negative-label-eligible coverage. Positive
   intervals do not need the negative-coverage ledger to have advanced past their
   event time.

When a compatible model is not yet available, eligible historical data is batch-fit
immediately as a provisional bootstrap. “Immediately” means that training begins
from history already present at the cutoff; it does not mean that future records are
backdated or that incomplete labels are treated as mature. Training keeps its
cutoff and input lineage frozen. Provider records or newly matured labels that
arrive while the optimizer is running enter the next batch and never restart or
mutate the current artifact.

Each due batch performs the current train/evaluate attempt in one pipeline run.
There is no separate weekly evaluation scheduler. Maintain a stable champion and
train a challenger, preserve a long-term baseline, and accumulate strict causal
walk-forward plus immutable as-issued evidence in the background. Re-evaluating a
stored pending challenger as new fold coverage matures is not a parameter update
and does not refit the model.

If a sufficiently large evaluation sample fails the recall, Brier-skill, or
calibration gate, the challenger is not promoted and the optimizer is not rerun
repeatedly on the same frozen sample. A compatible validated champion keeps
serving. Without one, the failed challenger does not continue issuing new
forecasts merely because it was previously provisional. The scheduler waits for
the next configured batch interval and newly mature data, unless an operator
explicitly changes the feature/training contract and requests a fit.

`provisional` and `validated` are performance-evidence states:

- A provisional bootstrap may be used and displayed while background validation
  matures, but it cannot claim that the 80% event-window-recall requirement has
  been measured or passed.
- A validated model has passed the original sample, recall, Brier-skill,
  calibration, convergence, compatibility, and lineage gates.

Both states obey identical as-of, outcome-confirmation, coverage, censoring, and
evidence-independence rules. Provisional use relaxes only the timing of use, not the
integrity of training labels.

## Validation and calibration

Use rolling-origin / walk-forward evaluation:

```text
train through week N -> predict week N+1 -> save predictions -> advance
```

Never randomly split neighboring hourly rows. Group uncertainty estimation by week
or independent reset event.

Each hourly reconstruction uses only information available at that issue time.
Every held-out UTC week then receives one shared, frozen alert set under the
configured budget (36 rolling four-hour starts by default). All events in that fold
are scored against the same set, and false alerts are counted from that same set.
The evaluator never reselects a different top-N prefix after looking at each event.
This is a reconstruction ranking metric, not a claim that those alerts were
historically delivered.

Primary measures:

- Brier score and Brier skill relative to the historical baseline;
- log loss;
- calibration intercept/slope and reliability plots;
- precision-recall behavior for the rare event;
- event recall within the highest-ranked windows;
- false alerts per month under the same fixed alert policy;
- useful median lead time and the absolute offset between each event and the
  highest-probability policy-selected window issued before it. This is reported
  as `median_policy_peak_absolute_error_hours`; it is not derived from a window
  selected after checking whether that window overlaps the event.

Accuracy is not a primary measure. A flexible calibrator such as isotonic regression
must wait until there are enough independent outcomes; initial calibration should be
strongly regularized and trained only on historical out-of-sample predictions.
Current model artifacts therefore record the explicit no-op calibrator
`identity-hourly-hazard/1`. It does not fit calibration parameters on the present
small sample; observed calibration is still measured by the promotion gate. A
future non-identity calibrator must have its own version and must be fitted only
from frozen out-of-fold predictions after the sample threshold is reached.

An exploratory replay or provisional diagnostic may be shown with its evidence mode
and sample counts, but it never establishes the 80% claim. Only the compatible
validated evaluation described below may do so.

## Forecast output

A served weekly prediction, whether provisional or validated, contains:

- issue time and knowledge cutoff;
- event process and affected scope;
- 168 consecutive hourly slots beginning at the next complete hour when the full
  seven-day horizon is available;
- hourly hazard, first-reset mass, cumulative probability, and rolling four-hour
  probability per slot;
- no-reset probability for a first-event forecast;
- the post-outcome refractory policy, exact outcome revision, recovery boundary,
  first-slot multiplier, and baseline versus conditioned probability;
- the exact authority-timing policy, whether it was applied, its evidence
  reference/range, prior basis, and baseline versus conditioned horizon
  probability;
- the exact latest confirmed-outcome revision used as the recurrence anchor, when
  one exists;
- uncertainty and data quality separate from probability;
- model, validation status, training cutoff, calibrator, and feature schema
  versions.

`issued_at` is the actual publication time after collection, processing, and
forecast computation. It is never backdated to scheduler start. The knowledge
cutoff records the latest usable information, while the horizon start is a separate
time. A rolling four-hour value is either based on four full hourly hazards or is
`null`; a tail value is never silently shortened.

Daily refits and provisional challenger reuse are checked by
`live-forecast-promotion-guard/2` against current live snapshots. The guard sums
positive clip-bound logit contributions within each individual snapshot, so
multiple individually sub-threshold columns cannot bypass the limit. It also
applies hard raw-model cumulative ceilings at 4, 24, and 72 hours. An
out-of-distribution flag alone remains audit information for a provisional sample,
but it becomes blocking when accompanied by a probability anomaly. A rejected
candidate cannot become the cold bootstrap, and an older provisional fallback must
pass the same current-snapshot guard before it can continue serving. The policy and
thresholds are part of the evaluation contract.

The backend keeps this output as one ordered hourly slot list. The website derives
the next-4-hour and next-24-hour views by slicing it and derives the seven-day
`[7][24]` heatmap by grouping the same slots, in order, into seven 24-hour rows.
These are views of one forecast, not separate prediction targets. An hourly cell's
primary color value is its `first_reset_probability`; the current-anchor
`rolling_4h_probability` is shown as the next-four-hour summary.

## Historical results product and internal evaluation

The public historical page reads the latest eligible `reset_outcome` revisions and
shows only confirmed facts: occurrence interval and precision, verification time,
confirmed status/grade, and the exact official or operator source reference. It
does not read evaluation artifacts and does not expose model accuracy, probability
scores, calibration, alert policy results, lead time, model version, or gate state.
Evaluation invalidation or insufficient samples therefore cannot suppress valid
historical results.

The operator evaluation APIs remain computed from immutable as-issued predictions
and later settled outcomes. They retain rolling Brier score and baseline skill,
calibration, confirmed-event recall within the highest-ranked windows, false-alert
diagnostics, useful lead time, and event-level scoring for model promotion,
publication readiness, and audit. A walk-forward or verified archive reconstruction
is never labeled `as_issued`, and live evaluation never substitutes a forecast
recomputed with later evidence.

A compatible `as_issued` evaluation below 1,008 windows or 20 eligible events is
preliminary only. The operator API may add a non-canonical `reporting_view`
projected from a successfully verified frozen issued-evaluation artifact. The view
selects rows by the versioned current model release, recomputes the fixed Top-N
policy, event settlements, calibration, and metrics within that cohort, and retains
the source evaluation artifact hash. Earlier releases remain available in the
unchanged top-level audit evaluation. Neither the public history page nor any
readiness, promotion, or publication code may consume `reporting_view` as a gate.

`false_alerts_top_n_policy` counts selected non-event windows under a fixed ranking
budget and is not a probability-threshold claim.
`false_probability_ge_0_5_windows` counts non-event windows at or above the explicit
50% threshold. The legacy `false_high_probability_alerts` field remains frozen for
artifact compatibility. The reporting view may additionally merge overlapping
selected windows into alert episodes; this presentation-only count does not replace
the frozen window metric.

Validated status requires at least 1,008 evaluated hourly windows and 20 eligible
events by default. A lower training `minimum_outcomes` remains useful for
provisional fitting, but does not establish validated live probability quality.
Feature snapshots and predictions expose `outcome_sample_count` and continuous
`sample_sufficiency = min(1, outcome_sample_count / 20)`; forecasts remain
out-of-distribution below 20 eligible historical outcomes.

The checked-in Tibo-authority profile and its coverage policy do not satisfy these
sample gates by themselves. A provisional bootstrap can still be fit immediately
from eligible history and clearly labeled for use. It becomes validated only when
a compatible real-data evaluation reaches both thresholds and passes the quality
and calibration gates.

Every evaluation exposes an explicit, provider-neutral `evidence_mode`:
`synthetic_replay`, `archive_replay`, `historical_walk_forward`, or `as_issued`.
Archive replay is inferred from independently attested availability that predates
the collector's real `first_seen_at`; it is not inferred from a provider name.

It also stores a provenance signature covering configuration, feature/taxonomy/
deduplication versions, extractor model/prompt versions, exact coverage-assertion
revisions, fold definition, model versions, frozen sample, and training algorithm.
The model-contract hash and training artifact bind the same extractor contract.
Promotion and the website reject a summary whose signature does not match its
challenger or the current runtime.

Plain accuracy is not reported as the headline measure because the target is rare
and a constant no-reset predictor would dominate it without being useful.

## Compute-agnostic portable model contract (`portable-model/1`)

Starting in version `0.8.0`, domain feature/label construction is physically
separated from numerical model optimization via two versioned bundle schemas:

- **`training-bundle/1`** (`schemas/training-bundle.schema.json`): exported
  read-only from `<data_dir>/canonical/` by `batch export-dataset`. Contains the
  ordered 14-feature `train_dataset.json` (exposure-weighted interval-censored
  event intervals + covered negative hours), `walk_forward_folds.json` (with
  deduplicated `row_pool`, pre-extracted post-outcome refractory multipliers,
  exact authority-timing mixture parameters, and 28-horizon calibration labels),
  priors, feature-support policy, and lineage hashes.
- **`model-bundle/1`** (`schemas/model-bundle.schema.json`): produced by any
  offline trainer (built-in Node CPU BFGS `batch train` or external Python
  `scripts/train_external.py` auto-detecting PyTorch CUDA/MPS, JAX TPU/GPU,
  NumPy, or Python stdlib). Contains:
  - `model.json` (`portable-model/1`) supporting two zero-dependency pure-JS
    inference architectures in `src/model/portable-model.mjs`:
    - `ridge_logistic_hazard/1`: standardized intercept, weights, and optional
      inverse observed Hessian covariance matrix for 80% epistemic intervals;
    - `mlp_tabular_hazard/1`: arbitrary dense layers with `relu`, `gelu`,
      `tanh`, `silu`, or `linear` activations plus optional deep ensemble
      (`ensemble[]`) for logit-spread 80% epistemic intervals.
  - `evaluation-summary.json` (`offline-evaluation-summary/1`): walk-forward
    Brier score, Brier skill, log loss, ECE, fixed-budget event recall, lead
    time, fold dispositions, and validation gate (`validated` vs `provisional`).
  - `calibration-profiles.json` (`calibration-profiles/1`): precomputed
    28-horizon notification threshold distributions (Welford mean/SD, 4-SD
    display range, 2-SD suggested threshold, boundary-reflected KDE, and
    non-overlapping Wilson 95% intervals).

`batch publish-model` verifies schema compliance, feature order,
`model_contract_hash`, ECMAScript-canonical SHA-256 `artifact_hash`, finite
numerical smoke inference, and optional live forecast guard checks before
atomically deploying `models/active-model.json`,
`published/calibration-profiles.json`, and `published/evaluation-summary.json`.
`forecaster-collector` hot-reloads `models/active-model.json` on its next cycle
and runs all 168-slot inference in memory without persisting `feature_snapshot.jsonl`.
