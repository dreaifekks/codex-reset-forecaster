# Data contract

## Canonical envelope

All records use the same versioned envelope:

```json
{
  "schema_version": "reset-intel/0.2",
  "record_type": "normalized_signal",
  "record_id": "sig_01J...",
  "revision": 1,
  "supersedes": null,
  "created_at": "2026-07-23T05:00:00Z",
  "producer": {
    "name": "claim-extractor",
    "version": "0.1.0",
    "config_hash": "sha256:..."
  },
  "data": {}
}
```

Corrections create a new revision. References always include both `record_id` and
`revision` so that historical forecasts remain reproducible.

`config_hash` binds configuration that can change collection semantics, taxonomy,
extraction, features, labels, or the model. Deployment-only runtime values such as
the data directory, bind address, port, and scheduler timing are excluded; moving
the same immutable forecast between hosts must not invalidate its model contract.

## Record types

### `raw_observation`

Provider-neutral source material. Important fields include provider and native
identifier, canonical URL, publication/collection times, author identity, native
relations, content hash, text, a raw payload reference, and an optional historical
availability attestation.

The provider/native identifier is the stable record identity. If a later fetch
changes normalized material, the collector appends the next revision, preserves
the original `first_seen_at`, records the new `fetched_at`, and points
`supersedes` to the exact prior revision. `material_hash` identifies the normalized
material while `content.raw_payload_hash` identifies the saved provider payload.
Selection/timing metadata records whether discovery was outcome-conditioned and
separates source publication time from provider observation time.

For an RSSHub X timeline observation, the canonical provider item is the exact
wrapper X status ID. The adapter derives `published_at` from that wrapper
snowflake, records the real poll as `first_seen_at`/`fetched_at`, and preserves
native reply/quote/repost relations. The source is exact evidence for items it
carries, not a completeness assertion: an empty or finite RSSHub feed never
creates coverage, a negative label, or an outcome by itself.

If one RSSHub item has a reply or repost marker but lacks the matching exact
native relation, the adapter stores an auditable quarantine revision with media
type `application/vnd.reset-provider-quarantine+json` and
`feature_eligible=false`. Its source text may remain visible in the raw timeline,
but it is not normalized, cannot become a `primary_statement`, and cannot settle
an outcome. The rest of the snapshot remains usable only when it still contains
the configured minimum number of fully verified items. If the upstream later
supplies the exact relation, the normal observation is appended as a new revision
that supersedes the quarantine record.

`availability_attestation` never replaces collection timestamps. It may establish
an earlier model-usable time for an archive replay only when the adapter records all
of the following: the attested UTC time, a constrained basis, the attestor URL, the
verification time, and the verification method. The current historical monitor
uses `direct_source_publication` only after the X oEmbed response confirms the
configured author and source ID and the X snowflake independently agrees with the
publication timestamp. Unattested imports use their real fetch time.

Provider health probes are not stored as canonical `raw_observation` records. Live
adapter health diagnostics (`ok`, `delay_seconds`, `error`, `observed_at`) are
persisted in each adapter's mutable `<provider>-provider.json` state file instead.

### `normalized_signal`

A structured claim extracted from one or more observations. It carries the subject,
event type, phase, stance, affected scope, asserted time range, author certainty,
source role, evidence root, independence group, extraction version, and extraction
confidence. Codex experience claims may additionally carry structured `impact`;
competitor release claims may carry `competitive_context`. These semantic fields
remain separate from extraction confidence and forecast probability.

### `event_candidate`

A revisable hypothesis that links supporting and contradicting signals. Evidence
entries explicitly state their provenance relationship and independence group.

### `reset_outcome`

The only record that can settle the selected, versioned target. It includes the
observed occurrence interval, when that result became known, label grade,
verification evidence, scope, and related candidates.

Under `config/tibo-authority-live.json`, the operational target is a qualifying
primary statement from the configured Tibo identity that a platform-wide Codex
reset/refill completed. A completed general Codex statement with no narrower plan,
account, or region qualifier is treated as platform-wide by the versioned live
scope policy. It is not a claim that every physical backend reset is covered.
Banked vouchers, narrower segments, `started`, scheduled, expected, rumor, summary,
or model-generated statements may support candidates but do not create gold
outcomes. The provider post still remains a `raw_observation`; adjudication creates
the separate `reset_outcome` record.

`event_identity` is stable across repeated observations of the same platform event.
It is derived from the canonical evidence root and asserted occurrence interval,
not from the day on which the collector happened to observe it. A later completion
statement revises or supersedes the same outcome instead of creating a second
event.

### v2 directory layout (SQLite canonical store)

```text
<data_dir>/
├── canonical/                 # Plane 2 append-only SQLite fact store + content-addressed blobs
│   ├── canonical.sqlite       # WAL-mode SQLite DB: canonical_records (4 types),
│   │                          # audit_events (coverage_assertion), normalization_cursors, store_meta
│   └── blobs/<namespace>/<sha256>.json   # Content-addressed immutable payload blobs
├── state/                     # Plane 2 small mutable cursors & collector runtime
│   ├── collector-runtime.json
│   ├── <provider>-provider.json
│   ├── reset-review.json
│   ├── publication-projection.json
│   ├── s3-sync.json
│   ├── historical-monitor-coverage-candidates.json
│   └── corrupt-tails/         # Backups of power-loss truncated published/*.jsonl tails
├── models/                    # Plane 3 deployed portable models (hot-reloaded by Plane 2)
│   ├── active-model.json
│   └── artifacts/<sha256>.json
├── published/                 # Plane 2/3 atomic read models consumed read-only by Plane 1
│   ├── serving-snapshot.json
│   ├── calibration-profiles.json
│   ├── evaluation-summary.json
│   ├── publication-events.jsonl
│   ├── publication-events-meta.json
│   ├── forecast-inputs.jsonl  # Bounded rolling stream (default 2,016 entries)
│   └── forecast-inputs-meta.json
└── delivery/                  # Plane 1 write-only delivery & telemetry state
    ├── traffic-monitor.json
    └── web-push.json
```

`canonical/canonical.sqlite` persists the 4 canonical record types
(`raw_observation`, `normalized_signal`, `event_candidate`, `reset_outcome`) with
append-only revision enforcement, immutable `audit_events` (`coverage_assertion`),
incremental `normalization_cursors` (replacing legacy `state/normalization.json`),
and `store_meta` (processing watermark and cursor generation). Payload blobs under
`canonical/blobs/<namespace>/<sha256>.json` are content-addressed by
`sha256(stableStringify(payload))` so identical snapshots deduplicate automatically.

Persisted `feature_snapshot.jsonl`, sidecar indexes, unbounded `prediction.jsonl`,
`prediction_settlement.jsonl`, `impact_episode.jsonl`, `state/normalization.json`,
and `blobs/issued-evaluation/` are not written. The latest `prediction` record and
projected `impact_episodes` are embedded directly inside `published/serving-snapshot.json`,
with an inline `feature_summary` (`feature_vector_digest`, `slot_count`,
`feature_count`, `config_hash`, `extractor_semantic_policy_hash`,
`source_record_count`, `coverage_assertion_refs`).

### Non-canonical `impact_episode` display projection

`impact_episode` is a pure in-memory display projection computed deterministically
at snapshot materialization time (`projectImpactEpisodes`) from current
extractor-compatible `normalized_signal` and `raw_observation` records. It is not
persisted to `canonical.sqlite` and does not enter model training features. Each
projected episode binds the versioned impact-tracking policy, taxonomy, extractor
semantic contract, and deduplication version, collapses independent evidence roots,
and computes bounded freshness-decayed `current_pressure` and historical
`peak_pressure` as of the projection timestamp. The pressure describes observed
issue impact and persistence; it is not extraction confidence, epistemic
uncertainty, data quality, or reset probability.

### `prediction`

A seven-day list of hourly hazard and derived probabilities, plus the no-reset
probability, uncertainty, data quality, model version/architecture/compute backend,
training cutoff, calibrator, and compact inline `feature_summary` (rather than
168 persisted `feature_snapshot` disk records). `post_outcome_refractory` records
the exact eligible confirmed outcome revision and a versioned, non-learned
hourly-hazard multiplier that consumes the completed cycle's near-term expectation,
then recovers monotonically to one. It is a prediction conditioner, never a
negative training label. Predictions also record `authority_conditioning`: the
versioned policy, exact signal revision and asserted range when applied, its
explicitly prior-only reliability basis, the configured within-window mass basis
and baseline power, and baseline versus conditioned horizon probability.
`recurrence_anchor` points to the exact latest confirmed outcome revision used to
start the current next-reset cycle. Refractory conditioning runs before authority
timing, so a genuinely new authority statement after completion can raise the
forecast again. These fields provide lineage; neither turns an announcement into
a confirmed outcome.

### Offline batch contracts (`training-bundle/1` and `model-bundle/1`)

- `schemas/training-bundle.schema.json`: self-contained causal export (`manifest.json`,
  `train_dataset.json`, `walk_forward_folds.json` with deduplicated `row_pool`,
  pre-extracted refractory/authority conditioning parameters, and 28-horizon
  calibration labels, plus `canonical_excerpt/`).
- `schemas/model-bundle.schema.json`: compute-agnostic output package (`manifest.json`,
  `model.json` as `portable-model/1`, `evaluation-summary.json` as
  `offline-evaluation-summary/1`, and `calibration-profiles.json` as
  `calibration-profiles/1`).

## Non-canonical publication events

`publication-event/1` is a delivery projection, not a canonical record type. It is
stored append-only in `published/publication-events.jsonl` (consumed read-only by
Plane 1) and follows
`schemas/publication-event.schema.json`, not the canonical
`reset-intel/0.2` envelope. It must never enter training, feature construction,
outcome adjudication, settlement, or coverage calculations.

Each event carries a global integer `sequence`, stable `event_id` and `entity_key`,
one of the topics `authority`, `outcome`, or `experimental_probability`, exact
canonical source references, the publication policy version/hash, a channel-neutral
report, and compact notification text. Stable topics set
`report.default_delivery=true`; experimental probability events set it to false.
`event_id` is the delivery idempotency key. Ledger rows themselves remain revision
1 with `supersedes: null`; a correction's `supersedes_event_id` is the explicit link
to the prior publication event.

Publication events describe transitions, not truth inferred by the channel:

- an authority-window event references an exact signal and prediction but states
  that the reset is not confirmed;
- a probability-watch event references an exact eligible prediction and remains
  experimental;
- only an eligible exact `reset_outcome` revision can produce
  `outcome.reset_confirmed.v1`;
- newer outcome revisions append `reset_corrected`, `reset_retracted`, or
  `verification_withdrawn` events. Verification withdrawal means the current exact
  verification no longer passes; it is not a negative outcome.

The complete delivery, baseline, and correction semantics are in
`docs/notifications.md`. `examples/publication-event.json` is intentionally
validated separately from canonical examples.

`notification-forecast-input-stream/2` is bounded non-canonical projection state
used only to evaluate personalized presentation rules. Each
`notification-forecast-input/2` identifies one eligible prediction and carries
its model `issued_at`, actual projection `emitted_at`, knowledge cutoff, expiry,
serving stage, 168 cumulative hourly probabilities, and the exact current outcome
revision gate. `issued_at` and `emitted_at` are never substituted for each other.
`notification-preferences/1` stores an integer `horizon_hours` (`1..168`) and
`probability_threshold` (`0.01..0.99`).
Neither the stream, subscriber preferences, per-channel watch state, nor the
historical threshold profile is a ninth canonical record or a publication event.
The threshold profile is computed only from as-issued current-release predictions,
eligible outcomes, and complete label coverage; its historical hit rate is not
model confidence. Threshold selection is strict (`probability > threshold`), and
the compact point estimate is withheld below 20 non-overlapping windows while its
Wilson interval and sample gate remain explicit. `distribution_summary` is derived
display metadata over those same eligible rows: it uses the population standard
deviation, limits the drawing to a four-standard-deviation range, counts rather than
discards visually clipped rows, and exposes a two-standard-deviation browser
suggestion. None of those values changes a stored preference, forecast, outcome, or
label.

The default calibration endpoint preserves the complete
`notification-threshold-calibration/1` profile. Its explicit `view=compact`
transport is `notification-threshold-calibration-compact/1` and carries the source
contract in `profile_schema_version`; transport projection is not a canonical data
revision.

## Non-canonical operations state

`traffic-monitor-state/3` is bounded, mutable runtime telemetry rather than an
intelligence or publication record. It contains only UTC minute/day counters,
low-cardinality route classes, latency/runtime histograms, capacity policy state,
provider-health incident state, and a separate operations alert cursor. It must never enter collection evidence,
features, labels, forecasts, outcomes, calibration, or `publication-event/1`.
Operations alerts are administrator delivery jobs only; ordinary feed, Web Push,
and Telegram subscriptions cannot consume them. No IP address, user agent, query,
raw path, Push capability, or Telegram identity belongs in this state.
Version 1 state is migrated by retaining only traffic aggregates and resetting the
pressure incident and operations-alert stream. This prevents a stricter policy or
older alert shape from being treated as current evidence; Bot cursor recovery then
records the gap and starts a new local stream generation.
Version 2 migrates without resetting its alert cursor or existing capacity events.
`provider.failed` and `provider.recovered` share the protected operations stream;
one sustained failure produces one alert across polls and process restarts, then
one recovery alert. Each records the provider ID, error and whether it is required
for serving. Reference failures never enter ordinary subscriber notifications.

## Time semantics

The following values must never be substituted for one another:

| Field | Meaning |
| --- | --- |
| `published_at` | Time claimed by the source/provider |
| `first_seen_at` | First time this system obtained the item |
| `fetched_at` | Time of a particular fetch |
| `availability_attestation.available_at` | Independently verified historical time at which the exact source was public; optional and never the time this collector first saw it |
| `available_at` | Time normalized information became model-usable |
| `asserted_time_range` | Time range claimed by the source |
| `occurred_time_range` | Later adjudicated interval for the selected operational outcome |
| `known_at` | Time the outcome became known to the system |
| `replay_available_at` | Optional independently attested historical availability used only for an explicitly labeled archive replay; never a replacement for `known_at` |
| `knowledge_cutoff` | Latest information a forecast may use |
| `emitted_at` | Publication-only time when a non-canonical event was appended; not the source or outcome time |
| `expires_at` | Publication-only delivery deadline; expiry suppresses late sends but does not delete the event |

All canonical times are RFC 3339 UTC. All ranges are half-open `[start, end)`.
As-of comparisons preserve the timestamp's full millisecond precision whether a
caller supplies an RFC 3339 string or a runtime `Date`; a same-run cutoff must not
be silently rounded down to the whole second.
Provider-local or author-inferred time zones are retained as interpretation metadata,
not used as replacements for canonical UTC. The runtime resolves the `system`
configuration sentinel to Node's concrete `tzdata-<version>` value before hashing
configuration or producing feature snapshots.

An outcome-confirmation post does not make `published_at` and
`occurred_time_range` interchangeable. If the source does not state an exact event
time, a versioned adjudication policy records an interval and its precision.

For an ordinary live or unattested backfill observation, signal `available_at` is
no earlier than the actual fetch. For a verified archive or direct-source backfill
replay, the first normalized revision may use independently attested historical
availability. Any later correction uses its real correction time. `first_seen_at`
always remains the actual import time in both cases, so archive replay and live
`as_issued` evidence remain distinguishable.

Canonical envelope `created_at` and outcome `known_at` always record when this
system actually created or adjudicated the record. A verified archive may carry an
earlier signal `available_at` and outcome `replay_available_at` for a clearly
labeled historical replay, but those attested clocks never backdate the canonical
creation or system-knowledge clocks.

## Claim taxonomy

Initial event types:

- `quota_reset`
- `quota_refill`
- `limit_policy_change`
- `capacity_restore`
- `incident`
- `release`
- `development_activity`
- `competitor_limit_change`
- `experience_issue`
- `experience_recovery`
- `competitor_model_release`

Initial phases:

- `rumor`
- `expected`
- `scheduled`
- `started`
- `completed`
- `denied`
- `cancelled`

Stance is one of `supports`, `contradicts`, `neutral`, or `unknown`.

`impact` is present for a Codex experience issue/recovery or an official
incident/recovery and otherwise null. It keeps the following dimensions separate:

- `category`: availability, performance, correctness, tool execution, session
  state, quota accounting, auth, client UX, security/privacy, data integrity,
  compatibility, or other;
- `severity`: critical, high, medium, low, or unknown;
- `lifecycle`: active, investigating, mitigating, resolved, or unknown;
- `affected_scope`: individual, multiple users, platform, or unknown;
- `affected_surfaces`: one or more of CLI, IDE, API, web, agent loop, tool use,
  MCP, auth, fast mode, or unknown;
- `workaround`: none, partial, available, or unknown;
- `evidence_basis`: first-party report, independent corroboration, official
  incident, reproduction, or unknown.

Severity does not count posts. A platform-wide hard block or destructive failure
may be critical; a single-user hard failure is capped at medium; a
performance-only report is low. Experience records are initially audit/display
evidence and are not prediction features.

`competitive_context` is present for a competitor model/coding-agent release or
limit change and otherwise null. It records `kind`, Codex relevance
(`direct`, `adjacent`, `weak`, or `unknown`), and stage (`announced`, `preview`,
`general_availability`, `rolled_out`, or `rumor`). Only direct or adjacent
non-rumor context is eligible for the current competitor feature, and derivative
post volume cannot amplify the event.

Product scope is extracted from the text rather than inherited from the forecast
target. OpenAI signals use `codex`, `chatgpt_work`, `unknown`, or
`multi_product`; a multi-product scope carries an explicit unique `products`
membership array. A Codex outcome requires an explicit `codex` scope or a
`multi_product` scope whose membership contains `codex`. ChatGPT Work-only and
unknown reset statements remain context and cannot settle a Codex label.

## Evidence independence

Deduplication has three different layers and none may replace another:

1. exact duplicate content/provider items;
2. semantic restatements or derived coverage;
3. signals referring to the same candidate reset event.

`independence_group_id` identifies the root information source. Context-only
replies, reposts, quotes, articles, and summaries derived from that root do not
create additional independent votes. Evidence relationships include `independent`,
`reply`, `quotes`, `repost`, `summarizes`, and `unknown`; `reply_parent` is the
relevance basis for a context-dependent reply, while normalized provenance records
the corresponding non-primary `derivation: "reply"` and parent root. Event
candidate evidence likewise permits `provenance_relation: "reply"`.

A native quote relation alone does not force the wrapper into the quoted root. If
the wrapper's own text makes a relevant operational claim, it is recorded as its
own `primary_statement`. A wrapper that contributes no claim and receives its
meaning only from the resolved quote context remains `quotes`-derived.

Replies use the same self-versus-context boundary but retain their parent lineage.
If the reply's own text makes an explicit relevant operational claim, it may keep
its own status root as a `primary_statement`. If it becomes relevant only after
resolving the exact parent, the signal records `reply_parent`, includes the exact
parent reference, binds its `root_evidence_id`/`independence_group_id` to that
parent root, and records `derivation: "reply"`. A context-only reply cannot confirm
an outcome or activate exact-authority conditioning even when its author is a
configured authority.

There is one versioned, fail-closed exception for identities explicitly listed in
`extractor.authority_reply_identity_ids`. When such an identity makes exactly one
direct first-person future reset commitment in a native reply, and the exact
parent context establishes both the target product and platform-wide scope, the
child remains `basis: "self"` with its own `primary_statement` root. The parent is
only a scope and availability dependency: it cannot provide the child phase,
asserted time, authority, or outcome semantics. This special claim is always
scheduled and can never itself confirm a completed reset.

The configured extractor contract binds `model`, `model_version`,
`prompt_version`, topic-relevance policy version, and
`semantic_policy_hash`. The semantic policy hash is computed from the normalized
forecast target plus the provider-neutral identity, source-role,
confirmation/context, authority-reply allowlist, and topic-relevance policies. Provider order and
plan/region array order do not affect it. When any bound value changes,
normalization reprocesses every stored raw-observation revision, not only the
latest revision.
The replayed signal has `created_at` equal to the replay time. If that exact raw
revision was already extracted, its new signal also has `available_at` equal to
the replay time so a historical forecast cannot see an extractor result that did
not yet exist.

Consumers select one current extraction for an exact observation revision and
then the latest observation revision, so extractor upgrades do not turn one post
into multiple votes. Selection chooses the newest extraction before applying
`feature_eligible`; therefore a new `irrelevant` or `pending_context` assessment
suppresses an older eligible interpretation instead of allowing it to survive.
Each current extraction may include a versioned `extraction.relevance` decision,
reason, basis, matched source segments, and exact context references. If the
corrected current claim changes a previously confirmed outcome interval,
adjudication appends a new outcome revision and points to the exact superseded
revision.

The optional `extraction.reset_review` field records `authority-reset-review/2`
(retaining schema compatibility for historical `authority-reset-review/1` records):
model and policy/input/response hashes, the frozen knowledge cutoff, actual
completion time, a bounded uncertain event window, extraction confidence, and
verbatim citations to exact observation revisions. Its decision is `confirmed`
or `pending`; it is never a reset probability. Full input and response are retained
in immutable `semantic-reset-reviews` blobs. The anchor's own completed-reset
statement (evaluated clause-by-clause so later-sentence future teasers do not
invalidate a completed clause), authority identity, multi-hop native quote/reply
context (or a prior within-window non-banked authority reset announcement and its
quoted parent), and exact product/scope passages are independently checked before
normal outcome adjudication may confirm it. Banked/voucher/narrow resets and
anchors whose native parents are banked resets remain excluded; search summaries
cannot supply completion, scope, or product citations. A pending review is
feature-ineligible and censors overlapping negative training/evaluation/settlement
windows only after its actual `available_at`; it does not invent a reset outcome.
Retrospective review never backdates `available_at`, `known_at`, or replay labels.

Feature selection requires the exact signal `semantic_policy_hash`; old
extractions cannot survive a target or role-policy change. The complete extractor
contract is also included in the model contract hash. Feature snapshots copy
`extractor_model`, `extractor_model_version`, and `extractor_prompt_version`
alongside the other versioned provenance fields. They also retain the exact
`coverage_assertion_refs` used at the knowledge cutoff.

## Outcome grades

- `gold`: an explicit official completion that satisfies the current
  `label_policy_version` and exact extractor/source-identity contract.
- `silver`: an authenticated operator's explicit platform-completion assertion,
  linked to an exact current configured-authority reset candidate and stored as
  `operator_confirmation`. It is a usable recurrence/refractory anchor but is not
  an official completion statement.
- `rumor`: unverified information. It remains an input signal and cannot create a
  confirmed outcome.

`direct_platform_observation` is reserved for a future versioned and allowlisted
probe adapter. No such adapter is trusted in the current release, so records using
that verification kind are not label-eligible. A confirmed label must be produced
by the versioned outcome adjudicator, retain a stable event identity and candidate
reference, and resolve either to the exact official observation plus current
extraction (`gold`) or to a strict `operator_manual` observation created by the
offline confirmation path (`silver`). Operator assertions preserve their exact
source candidate, actor, assertion clock, and minute-level effective interval in
immutable raw payload provenance. They do not make community evidence, model
output, or personal quota state label-eligible.

If the outcome time is known only within an interval, retain that interval for
interval-censored training. If monitoring coverage is insufficient, do not create a
negative outcome.

## Outcome coverage assertions

Negative labels are governed by a separate append-only audit stream,
`audit/coverage_assertion.jsonl`. `state/coverage.json` is only its rebuildable
current projection. Each assertion includes:

- a stable assertion ID, revision, and exact superseded revision;
- provider, half-open UTC interval, mode, and asserted time;
- optional `replay_available_at`, distinct from the real `asserted_at`, when an
  independent completeness attestation proves when archived coverage was
  historically knowable;
- `adequacy`, either `outcome_only` or `negative_label_eligible`;
- structured evidence references and a rationale.

`outcome_only` means the source can help discover or verify positive events but says
nothing about hours with no item. `negative_label_eligible` requires completeness
evidence containing a payload reference, SHA-256 hash, method, and exhaustion time.
Training and negative settlement consume only current
`negative_label_eligible` assertions. A contiguous date grid, a successful search,
an exhausted account timeline, an account with no posts, or a green provider
health check is not completeness evidence by itself. Direct X additionally
requires a versioned outcome-exhaustiveness contract plus a hash-pinned,
independent immutable attestation that exactly covers target scope, the complete
confirmation identity set, the asserted interval, and its validity/expiry.
Live processing always uses `asserted_at`. Archive replay may use
`replay_available_at` only when the exact evidence entry is an independently
attested completeness manifest; otherwise it also falls back to `asserted_at`.

The Tibo-authority live profile defines one narrow completeness manifest:
`historical-daily-authority-ledger/1`. It applies only to the operational outcome
“qualifying completion statement from the configured Tibo identity” and never
claims exhaustive knowledge of physical backend resets. Its rules are:

- each assertion covers exactly one half-open UTC day from the archive's daily
  grid and binds the reconciled `data-count`, verified source items, target scope,
  identity set, policy, source HTML, and hashes;
- dates before the first grid date may discover positive outcomes but cannot
  create negative-label coverage;
- a new or changed day ledger begins as a pending candidate;
- promotion requires at least two actual fetch observations of the unchanged
  ledger spanning six hours or more, with the promoting fetch no earlier than 36
  hours after day-end;
- `asserted_at`, evidence exhaustion time, and `replay_available_at` all use that
  real promoting fetch time. They are never replaced with day-end or an earlier
  first-deployment time.

This contract permits an absent qualifying statement on a stable closed ledger to
form a negative label for that operational target only. A changed ledger
invalidates the prior evidence and begins a new stability window.

## Provider separation

`ingest_provider` describes how the record was collected. `subject.vendor` and
`subject.product` describe what it is about. A record collected through an X
provider about Anthropic is not an OpenAI label. Cross-vendor learning uses partial
pooling while preserving vendor-specific outcomes and baselines.
