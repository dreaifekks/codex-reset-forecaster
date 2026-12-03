import assert from "node:assert/strict";
import test from "node:test";
import {
  createRecord,
  producer,
  targetScope,
} from "../src/core/records.mjs";
import { makeRecordId } from "../src/core/hash.mjs";
import { extractorContract } from "../src/core/extractor-contract.mjs";
import {
  IMPACT_EPISODE_POLICY_VERSION,
  projectImpactEpisodes,
} from "../src/pipeline/impact-episodes.mjs";

const SEMANTIC_POLICY_HASH = `sha256:${"a".repeat(64)}`;
const CONFIG = {
  impact_tracking: {
    version: IMPACT_EPISODE_POLICY_VERSION,
    enabled: true,
    cluster_gap_hours: 72,
    active_evidence_ttl_hours: 24,
    freshness_half_life_hours: 36,
  },
};

function impactSignal({
  id,
  availableAt,
  group = `ind_${id}`,
  eventType = "experience_issue",
  category = "tool_execution",
  severity = "medium",
  lifecycle = "active",
  affectedScope = "multiple_users",
  surfaces = ["cli", "mcp", "tool_use"],
  workaround = "unknown",
  evidenceBasis = "first_party_report",
  derivation = "primary_statement",
  sourceRole = "community",
  product = "codex",
}) {
  return createRecord({
    recordType: "normalized_signal",
    naturalKey: id,
    createdAt: new Date(availableAt),
    producer: producer("test-claim-extractor", "1.0.0"),
    data: {
      observation_refs: [
        {
          record_id: makeRecordId("obs", id),
          revision: 1,
        },
      ],
      available_at: new Date(availableAt).toISOString(),
      taxonomy_version: "reset-taxonomy/test",
      claim: {
        event_type: eventType,
        phase: lifecycle === "resolved" ? "completed" : "started",
        stance: "supports",
        scope: targetScope({
          product,
          population: "affected_users",
          plans: ["paid"],
        }),
        asserted_time_range: null,
        author_certainty: "explicit",
        impact: {
          category,
          severity,
          lifecycle,
          affected_scope: affectedScope,
          affected_surfaces: surfaces,
          workaround,
          evidence_basis: evidenceBasis,
        },
        competitive_context: null,
      },
      provenance: {
        source_identity_id: `source_${id}`,
        source_role: sourceRole,
        root_evidence_id: `root_${group}`,
        derivation,
        independence_group_id: group,
        feature_eligible: false,
        selection_bias: null,
        source_published_at: new Date(availableAt).toISOString(),
        first_seen_at: new Date(availableAt).toISOString(),
        recency_basis: "source_publication",
        canonical_source_url: `https://example.test/${id}`,
      },
      extraction: {
        model: "deterministic-rules",
        model_version: "test",
        prompt_version: "test",
        semantic_policy_hash: SEMANTIC_POLICY_HASH,
        confidence: 0.9,
        relevance: {
          policy_version: "test",
          decision: "relevant",
          reason_code: "target_operational_claim",
          basis: "self",
          matched_segments: ["test impact claim"],
          context_refs: [],
        },
      },
    },
  });
}

function rawObservation({ id, availableAt, text = "Codex MCP execution hangs" }) {
  return createRecord({
    recordType: "raw_observation",
    naturalKey: id,
    createdAt: new Date(availableAt),
    producer: producer("test-provider", "1.0.0"),
    data: {
      ingest_provider: "test",
      provider_item_id: id,
      canonical_url: `https://example.test/${id}`,
      published_at: new Date(availableAt).toISOString(),
      first_seen_at: new Date(availableAt).toISOString(),
      fetched_at: new Date(availableAt).toISOString(),
      availability_attestation: null,
      author: {
        provider_author_id: `author_${id}`,
        identity_id: `source_${id}`,
        display_handle: `@${id}`,
      },
      native_relations: [],
      content: {
        media_type: "text/plain",
        text,
        language: "en",
        content_hash: `hash_${id}`,
        raw_payload_ref: null,
      },
    },
  });
}

function makeEvidence(specifications) {
  return {
    observations: specifications.map(rawObservation),
    signals: specifications.map(impactSignal),
  };
}

test("projected impact episodes obey the cutoff and deduplicate derivative evidence roots", () => {
  const { signals, observations } = makeEvidence([
    {
      id: "primary",
      availableAt: "2026-07-29T00:00:00Z",
      group: "ind_shared",
      text: "Codex MCP execution hangs on tool return",
    },
    {
      id: "summary",
      availableAt: "2026-07-29T01:00:00Z",
      group: "ind_shared",
      derivation: "summarizes",
      text: "Summary of Codex MCP execution hangs",
    },
    {
      id: "independent",
      availableAt: "2026-07-29T02:00:00Z",
      group: "ind_independent",
      evidenceBasis: "independent_corroboration",
      text: "Codex MCP execution hangs for another account",
    },
    {
      id: "future",
      availableAt: "2026-07-29T08:00:00Z",
      group: "ind_future",
      severity: "critical",
      affectedScope: "platform",
      text: "Codex MCP execution hangs platform-wide",
    },
    {
      id: "wrong-event-type",
      availableAt: "2026-07-29T03:00:00Z",
      group: "ind_reset",
      eventType: "quota_reset",
      text: "Codex MCP execution hangs after reset",
    },
  ]);

  const result = projectImpactEpisodes({
    signals,
    observations,
    config: CONFIG,
    asOf: new Date("2026-07-29T04:00:00Z"),
  });
  assert.equal(result.enabled, true);
  assert.equal(result.episodes.length, 1);
  const [episode] = result.episodes;
  assert.equal(episode.evidence.length, 2);
  assert.deepEqual(
    episode.evidence.map((entry) => entry.independence_group_id),
    ["ind_shared", "ind_independent"],
  );
  assert.equal(episode.evidence[0].signal_ref.record_id, signals[0].record_id);
  assert.equal(episode.last_independent_update_at, "2026-07-29T02:00:00.000Z");
  assert.equal(episode.category, "tool_execution");
  assert.match(episode.topic_key, /^topic_[a-f0-9]{24}$/);
  assert.deepEqual(episode.episode_interval, {
    start: "2026-07-29T00:00:00.000Z",
    end: "2026-07-29T04:00:00.000Z",
    boundary: "[start,end)",
  });
  assert.equal(episode.peak_impact.severity, "medium");
});

test("bounded persistence rises, then stale evidence decays while preserving deterministic historical peak_pressure", () => {
  const { signals, observations } = makeEvidence([
    {
      id: "persistent",
      availableAt: "2026-07-29T00:00:00Z",
      group: "ind_persistent",
      severity: "high",
    },
  ]);

  const first = projectImpactEpisodes({
    signals,
    observations,
    config: CONFIG,
    asOf: new Date("2026-07-29T00:00:00Z"),
  }).episodes[0];
  assert.equal(first.update_kind, "opened");
  assert.equal(first.trend, "rising");

  const second = projectImpactEpisodes({
    signals,
    observations,
    config: CONFIG,
    asOf: new Date("2026-07-30T00:00:00Z"),
  }).episodes[0];
  assert.equal(second.episode_ref.record_id, first.episode_ref.record_id);
  assert.ok(second.current_pressure > first.current_pressure);
  assert.equal(second.pressure_components.active_duration_hours, 24);

  const stale = projectImpactEpisodes({
    signals,
    observations,
    config: CONFIG,
    asOf: new Date("2026-08-02T04:00:00Z"),
  }).episodes[0];
  assert.equal(stale.episode_ref.record_id, first.episode_ref.record_id);
  assert.equal(stale.pressure_components.active_duration_hours, 24);
  assert.ok(stale.pressure_components.freshness < 1);
  assert.ok(stale.current_pressure < second.current_pressure);
  assert.equal(stale.peak_pressure, second.peak_pressure);
  assert.equal(stale.trend, "falling");
});

test("independent widespread severe follow-up escalates deterministically in memory", () => {
  const base = makeEvidence([
    {
      id: "initial-medium",
      availableAt: "2026-07-29T00:00:00Z",
      group: "ind_initial",
      severity: "medium",
      affectedScope: "multiple_users",
      text: "Codex MCP execution hangs after tool return",
    },
  ]);
  const first = projectImpactEpisodes({
    ...base,
    config: CONFIG,
    asOf: new Date("2026-07-29T01:00:00Z"),
  }).episodes[0];

  const escalated = makeEvidence([
    {
      id: "initial-medium",
      availableAt: "2026-07-29T00:00:00Z",
      group: "ind_initial",
      severity: "medium",
      affectedScope: "multiple_users",
      text: "Codex MCP execution hangs after tool return",
    },
    {
      id: "widespread-high",
      availableAt: "2026-07-29T02:00:00Z",
      group: "ind_escalation",
      severity: "high",
      affectedScope: "platform",
      evidenceBasis: "independent_corroboration",
      text: "Widespread MCP execution hangs across accounts",
    },
  ]);
  const second = projectImpactEpisodes({
    ...escalated,
    config: CONFIG,
    asOf: new Date("2026-07-29T02:00:00Z"),
  }).episodes[0];

  assert.equal(second.episode_ref.record_id, first.episode_ref.record_id);
  assert.equal(second.update_kind, "escalated");
  assert.equal(second.trend, "rising");
  assert.equal(second.current_impact.severity, "high");
  assert.equal(second.current_impact.affected_scope, "platform");
  assert.ok(second.current_pressure > first.current_pressure);
  assert.equal(second.evidence.length, 2);
});

test("mitigation, sparse recovery wording, and reopening remain one episode", () => {
  const specs = [
    {
      id: "mcp-hang",
      availableAt: "2026-07-29T00:00:00Z",
      group: "ind_issue",
      severity: "high",
      surfaces: ["cli", "mcp", "tool_use"],
      text: "Codex CLI hangs whenever an MCP tool returns",
    },
    {
      id: "mcp-mitigation",
      availableAt: "2026-07-29T02:00:00Z",
      group: "ind_mitigation",
      severity: "unknown",
      lifecycle: "mitigating",
      surfaces: ["mcp"],
      workaround: "available",
      evidenceBasis: "official_incident",
      sourceRole: "official",
      text: "Investigating the MCP hang and applying mitigation",
    },
    {
      id: "fixed-now",
      availableAt: "2026-07-29T04:00:00Z",
      group: "ind_resolution",
      eventType: "experience_recovery",
      category: "other",
      severity: "unknown",
      lifecycle: "resolved",
      affectedScope: "unknown",
      surfaces: ["unknown"],
      workaround: "unknown",
      evidenceBasis: "official_incident",
      sourceRole: "official",
      text: "Codex is fixed now",
    },
    {
      id: "mcp-regression",
      availableAt: "2026-07-29T06:00:00Z",
      group: "ind_reopened",
      severity: "high",
      lifecycle: "active",
      affectedScope: "multiple_users",
      surfaces: ["mcp", "tool_use"],
      text: "The MCP hang has returned again",
    },
  ];
  const { signals, observations } = makeEvidence(specs);

  const active = projectImpactEpisodes({
    signals,
    observations,
    config: CONFIG,
    asOf: new Date("2026-07-29T01:00:00Z"),
  }).episodes[0];

  const mitigating = projectImpactEpisodes({
    signals,
    observations,
    config: CONFIG,
    asOf: new Date("2026-07-29T02:00:00Z"),
  }).episodes[0];
  assert.equal(mitigating.state, "mitigating");
  assert.equal(mitigating.update_kind, "mitigated");
  assert.equal(mitigating.official_acknowledged_at, "2026-07-29T02:00:00.000Z");
  assert.ok(mitigating.current_pressure < active.current_pressure);

  const resolvedSet = projectImpactEpisodes({
    signals,
    observations,
    config: CONFIG,
    asOf: new Date("2026-07-29T04:00:00Z"),
  }).episodes;
  assert.equal(resolvedSet.length, 1);
  const resolved = resolvedSet[0];
  assert.equal(resolved.episode_ref.record_id, active.episode_ref.record_id);
  assert.equal(resolved.state, "resolved");
  assert.equal(resolved.update_kind, "resolved");
  assert.equal(resolved.trend, "resolved");
  assert.equal(resolved.resolved_at, "2026-07-29T04:00:00.000Z");
  assert.ok(resolved.current_pressure < 0.05);
  assert.equal(resolved.evidence.at(-1).relation, "resolves");

  const reopenedSet = projectImpactEpisodes({
    signals,
    observations,
    config: CONFIG,
    asOf: new Date("2026-07-29T06:00:00Z"),
  }).episodes;
  assert.equal(reopenedSet.length, 1);
  const reopened = reopenedSet[0];
  assert.equal(reopened.episode_ref.record_id, active.episode_ref.record_id);
  assert.equal(reopened.state, "reopened");
  assert.equal(reopened.update_kind, "reopened");
  assert.equal(reopened.trend, "rising");
  assert.ok(reopened.current_pressure > resolved.current_pressure);
  assert.equal(reopened.evidence.at(-1).relation, "reopens");
});

test("a generic lifecycle follow-up cannot replace the episode category at peak", () => {
  const { signals, observations } = makeEvidence([
    {
      id: "low-tool-issue",
      availableAt: "2026-07-29T00:00:00Z",
      group: "ind_low_tool_issue",
      category: "tool_execution",
      severity: "low",
      affectedScope: "individual",
      surfaces: ["mcp"],
      text: "Codex MCP tool execution hangs",
    },
    {
      id: "generic-platform-recovery",
      availableAt: "2026-07-29T02:00:00Z",
      group: "ind_generic_recovery",
      eventType: "experience_recovery",
      category: "other",
      severity: "critical",
      lifecycle: "resolved",
      affectedScope: "platform",
      surfaces: ["unknown"],
      evidenceBasis: "official_incident",
      sourceRole: "official",
      text: "Codex is fixed now",
    },
  ]);

  const [episode] = projectImpactEpisodes({
    signals,
    observations,
    config: CONFIG,
    asOf: new Date("2026-07-29T02:00:00Z"),
  }).episodes;
  assert.equal(episode.state, "resolved");
  assert.equal(episode.current_impact.category, "other");
  assert.equal(episode.category, "tool_execution");
  assert.equal(episode.peak_impact.category, "tool_execution");
});

test("the temporal cluster gap starts a distinct episode after 72 hours", () => {
  const { signals, observations } = makeEvidence([
    {
      id: "old-issue",
      availableAt: "2026-07-25T00:00:00Z",
      group: "ind_old",
    },
    {
      id: "new-issue",
      availableAt: "2026-07-28T01:00:00Z",
      group: "ind_new",
    },
  ]);
  const { episodes } = projectImpactEpisodes({
    signals,
    observations,
    config: CONFIG,
    asOf: new Date("2026-07-28T01:00:00Z"),
  });
  assert.equal(episodes.length, 2);
  assert.notEqual(episodes[0].episode_id, episodes[1].episode_id);
});

test("unrelated issues with the same category and surfaces do not amplify each other", () => {
  const { signals, observations } = makeEvidence([
    {
      id: "mcp-hang-topic",
      availableAt: "2026-07-29T00:00:00Z",
      group: "ind_mcp_hang",
      text: "MCP execution hangs after a tool result",
    },
    {
      id: "destructive-tool-topic",
      availableAt: "2026-07-29T01:00:00Z",
      group: "ind_destructive_tool",
      text: "CLI deletes workspace files during cleanup",
    },
  ]);
  const { episodes } = projectImpactEpisodes({
    signals,
    observations,
    config: CONFIG,
    asOf: new Date("2026-07-29T02:00:00Z"),
  });
  assert.equal(episodes.length, 2);
  assert.notEqual(episodes[0].topic_key, episodes[1].topic_key);
  assert.ok(
    episodes.every(
      (episode) => episode.pressure_components.independent_evidence_count === 1,
    ),
  );
});

test("a same-root reply can resolve lifecycle without adding corroboration", () => {
  const { signals, observations } = makeEvidence([
    {
      id: "same-root-issue",
      availableAt: "2026-07-29T00:00:00Z",
      group: "ind_same_root",
      severity: "high",
      text: "Codex MCP execution hangs after tool return",
    },
    {
      id: "same-root-resolution",
      availableAt: "2026-07-29T02:00:00Z",
      group: "ind_same_root",
      eventType: "experience_recovery",
      category: "other",
      severity: "unknown",
      lifecycle: "resolved",
      affectedScope: "unknown",
      surfaces: ["unknown"],
      evidenceBasis: "official_incident",
      derivation: "reply",
      sourceRole: "official",
      text: "Fixed now",
    },
  ]);

  const active = projectImpactEpisodes({
    signals,
    observations,
    config: CONFIG,
    asOf: new Date("2026-07-29T00:00:00Z"),
  }).episodes[0];
  assert.equal(active.state, "active");
  assert.equal(active.evidence.length, 1);

  const resolved = projectImpactEpisodes({
    signals,
    observations,
    config: CONFIG,
    asOf: new Date("2026-07-29T02:00:00Z"),
  }).episodes[0];
  assert.equal(resolved.episode_ref.record_id, active.episode_ref.record_id);
  assert.equal(resolved.state, "resolved");
  assert.equal(resolved.update_kind, "resolved");
  assert.equal(resolved.evidence.length, 1);
  assert.equal(resolved.pressure_components.independent_evidence_count, 1);
  assert.equal(resolved.peak_impact.severity, "high");
  assert.equal(resolved.evidence[0].signal_ref.record_id, signals[1].record_id);
});

test("a same-root still-broken reply refreshes persistence without adding corroboration", () => {
  const { signals, observations } = makeEvidence([
    {
      id: "same-root-active",
      availableAt: "2026-07-29T00:00:00Z",
      group: "ind_same_active_root",
      severity: "high",
      text: "Codex MCP execution hangs after tool return",
    },
    {
      id: "same-root-still-broken",
      availableAt: "2026-07-29T06:00:00Z",
      group: "ind_same_active_root",
      severity: "high",
      derivation: "reply",
      text: "Still broken: the MCP execution hangs",
    },
  ]);

  const opened = projectImpactEpisodes({
    signals,
    observations,
    config: CONFIG,
    asOf: new Date("2026-07-29T00:00:00Z"),
  }).episodes[0];
  const followedUp = projectImpactEpisodes({
    signals,
    observations,
    config: CONFIG,
    asOf: new Date("2026-07-29T06:00:00Z"),
  }).episodes[0];

  assert.equal(followedUp.episode_ref.record_id, opened.episode_ref.record_id);
  assert.equal(followedUp.state, "active");
  assert.equal(followedUp.last_independent_update_at, "2026-07-29T06:00:00.000Z");
  assert.equal(followedUp.evidence.length, 1);
  assert.equal(followedUp.pressure_components.independent_evidence_count, 1);
  assert.equal(followedUp.pressure_components.hours_since_last_independent_update, 0);
});

test("one common timing token cannot merge unrelated same-surface issues", () => {
  const { signals, observations } = makeEvidence([
    {
      id: "auth-hang-after-update",
      availableAt: "2026-07-29T00:00:00Z",
      group: "ind_auth_hang",
      text: "Latest update: MCP tool hangs after authentication",
    },
    {
      id: "upload-crash-after-update",
      availableAt: "2026-07-29T01:00:00Z",
      group: "ind_upload_crash",
      text: "Latest update: tool execution crashes after file upload",
    },
  ]);

  const { episodes } = projectImpactEpisodes({
    signals,
    observations,
    config: CONFIG,
    asOf: new Date("2026-07-29T02:00:00Z"),
  });
  assert.equal(episodes.length, 2);
  assert.ok(
    episodes.every(
      (episode) => episode.pressure_components.independent_evidence_count === 1,
    ),
  );
});

test("impact episodes ignore incompatible extractor history and irrelevant current signals, and respect enabled=false", () => {
  const config = {
    ...CONFIG,
    taxonomy_version: "reset-taxonomy/test-current",
    deduplication_version: "reset-dedup/test-current",
    target: targetScope(),
    providers: {},
    outcome_definition: {
      version: "test",
      event_semantics: "actual_platform_reset",
      authority_identity_ids: [],
      scope_policy: "test",
    },
    extractor: {
      model: "deterministic-rules",
      model_version: "current",
      prompt_version: "current-prompt",
      topic_relevance_policy_version: "current-relevance",
    },
  };
  const expected = extractorContract(config);
  const specifications = [
    {
      id: "current-extractor",
      availableAt: "2026-07-29T00:00:00Z",
      group: "ind_current",
      text: "Codex MCP execution hangs after tool return",
    },
    {
      id: "old-extractor",
      availableAt: "2026-07-29T01:00:00Z",
      group: "ind_old_extractor",
      text: "Codex MCP execution hangs for another account",
    },
    {
      id: "current-but-irrelevant",
      availableAt: "2026-07-29T02:00:00Z",
      group: "ind_irrelevant",
      text: "Codex MCP execution hangs in unrelated context",
    },
  ];
  const observations = specifications.map(rawObservation);
  const [current, old, irrelevant] = specifications.map(impactSignal);
  for (const signal of [current, irrelevant]) {
    signal.producer.name = "rule-claim-extractor";
    signal.producer.version = expected.model_version;
    signal.data.taxonomy_version = config.taxonomy_version;
    Object.assign(signal.data.extraction, {
      model: expected.model,
      model_version: expected.model_version,
      prompt_version: expected.prompt_version,
      semantic_policy_hash: expected.semantic_policy_hash,
    });
    signal.data.extraction.relevance.policy_version =
      expected.topic_relevance_policy_version;
  }
  irrelevant.data.extraction.relevance.decision = "irrelevant";
  irrelevant.data.extraction.relevance.reason_code = "not_target";

  const projected = projectImpactEpisodes({
    signals: [current, old, irrelevant],
    observations,
    config,
    asOf: new Date("2026-07-29T03:00:00Z"),
  });
  assert.equal(projected.enabled, true);
  assert.equal(projected.episodes.length, 1);
  const [episode] = projected.episodes;
  assert.equal(episode.evidence.length, 1);
  assert.equal(episode.evidence[0].signal_ref.record_id, current.record_id);
  assert.equal(episode.taxonomy_version, config.taxonomy_version);
  assert.equal(
    episode.extractor_contract.semantic_policy_hash,
    expected.semantic_policy_hash,
  );

  const disabled = projectImpactEpisodes({
    signals: [current],
    observations,
    config: {
      ...config,
      impact_tracking: { ...config.impact_tracking, enabled: false },
    },
    asOf: new Date("2026-07-29T03:00:00Z"),
  });
  assert.equal(disabled.enabled, false);
  assert.deepEqual(disabled.episodes, []);
});
