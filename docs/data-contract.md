# Data contract

Canonical schema: `reset-intel/0.2` ([schemas/reset-intel.schema.json](../schemas/reset-intel.schema.json)).
Validated by `npm run validate` (`scripts/validate.mjs`) and `src/core/validate-record.mjs`.

## Storage Layout (`v4-sqlite`)

```text
<data_dir>/
├── canonical/
│   ├── canonical.sqlite        # WAL database: canonical_records, audit_events, normalization_cursors, store_meta
│   └── blobs/                  # Content-addressed raw payload & review audit blobs
├── state/                      # Provider cursors, reset-review cache, collector runtime, projection cursors
├── models/
│   ├── active-bundle.json      # Atomic activation pointer
│   ├── active-model.json       # Active portable-model/1 mirror
│   ├── artifacts/<hash>.json   # Immutable model archive
│   └── bundles/<hash>/         # Complete model-bundle/1 snapshots
├── published/                  # Read-only Plane 1 atomic read models
│   ├── serving-snapshot.json
│   ├── calibration-profiles.json
│   ├── evaluation-summary.json
│   ├── publication-events.jsonl
│   └── forecast-inputs.jsonl
└── delivery/                   # Plane 1 Web Push subscriptions (mutable delivery state)
```

## SQLite Tables (`canonical/canonical.sqlite`)

1. **`canonical_records`**: Append-only rows keyed by `(record_type, record_id, revision)`
   for the 4 canonical types: `raw_observation`, `normalized_signal`, `event_candidate`,
   and `reset_outcome`. Revisions are immutable; updates increment `revision` and set
   `supersedes: { record_id, revision }`.
2. **`audit_events`**: Append-only acquisition logs and `coverage_assertion` records
   (with exact revisions and optional revocations).
3. **`normalization_cursors`**: Tracks processed `(version_key, obs_key)` pairs and
   `context_signature` so incremental runs skip unchanged observations.
4. **`store_meta`**: Key-value store for `process_watermark` and `cursor_generation`.

## Core Record Semantics

- **Timestamps & intervals:** All timestamps are RFC 3339 UTC (`Z`); all intervals are
  half-open `[start, end)`. `published_at`, `first_seen_at`, `available_at`,
  `asserted_time_range`, `occurred_time_range`, and `known_at` stay strictly separate.
- **`raw_observation`:** Provider-neutral captured item with author identity, native
  relations (`in_reply_to`, `quotes`, `repost`, `links`), content hash, raw blob ref,
  and optional `availability_attestation`.
- **`normalized_signal`:** Extracted claim (`event_type`, `phase`, `stance`, `scope`,
  optional `asserted_time_range`, simplified `impact: { kind: "incident" | "degradation" | "quota_issue" | "recovery" }`,
  optional `competitive_context`), provenance (`root_evidence_id`, `independence_group_id`,
  `derivation`, `feature_eligible`), extraction contract (`semantic_policy_hash`),
  relevance decision (`reset-topic-relevance/7`), and optional `reset_review`
  (`authority-reset-review/4` deterministic post tagger, with read-only compatibility for
  `authority-reset-review/2` and `/3` plus historical `data.extraction.semantic_assistance`).
- **`event_candidate`:** Hypothesis cluster linking independent evidence roots within a
  bounded time span. Never settles a label on its own.
- **`reset_outcome`:** Confirmed (`gold` official or `silver` operator), rejected, or
  cancelled settlement with exact `verification` observation refs and `occurred_time_range`.

## Non-Canonical Projections

- **`prediction` (`reset-intel/0.2`):** 168 contiguous hourly slots embedded inside
  `published/serving-snapshot.json` (never persisted to SQLite).
- **`publication-event/1` ([schemas/publication-event.schema.json](../schemas/publication-event.schema.json)):**
  Append-only delivery ledger (`authority`, `outcome`, `experimental_probability`).
- **`training-bundle/1` & `model-bundle/1`:** Self-contained offline dataset and
  portable model interchange contracts (`schemas/training-bundle.schema.json`,
  `schemas/model-bundle.schema.json`).
