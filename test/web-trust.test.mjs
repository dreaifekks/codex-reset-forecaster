import assert from "node:assert/strict";
import fs from "node:fs/promises";
import http from "node:http";
import os from "node:os";
import path from "node:path";
import test from "node:test";
import { createRecord, producer } from "../src/core/records.mjs";
import { extractorContract } from "../src/core/extractor-contract.mjs";
import { hashLabel, sha256, stableStringify } from "../src/core/hash.mjs";
import {
  OUTCOME_ADJUDICATOR_VERSION,
  OUTCOME_LABEL_POLICY_VERSION,
} from "../src/core/outcome-contract.mjs";
import {
  assessOfflineEvaluationCompatibility,
  getReadiness,
} from "../src/runtime/readiness.mjs";
import {
  createRequestHandler,
  isServingSnapshotUsable,
  SERVING_SNAPSHOT_SCHEMA_VERSION,
  servingSnapshotConfig,
} from "../src/web/app.mjs";
import {
  createServingSnapshotProvider,
} from "../src/runtime/serving-snapshot-provider.mjs";
import { createPublishedReader } from "../src/store/published-reader.mjs";
import { SqliteStore } from "../src/store/sqlite-store.mjs";
import {
  buildEvaluationEventViewsFromRecords,
  buildEvaluationResultView,
  buildRecentEvidenceProjection,
  collectAndProject,
} from "../src/pipeline/collect-and-project.mjs";
import { impactEpisodeContract } from "../src/pipeline/impact-episodes.mjs";
import {
  MODEL_ARTIFACT_VERSION,
  MODEL_VERSION_PREFIX,
  modelContractHash,
} from "../src/model/contract.mjs";
import { FEATURE_NAMES } from "../src/model/features.mjs";
import { deriveProbabilitySlots } from "../src/model/forecast.mjs";
import {
  COEFFICIENT_PRIOR_POLICY_VERSION,
  FEATURE_TRANSFORM_VERSION,
  predictHazard,
} from "../src/model/logistic-hazard.mjs";
import {
  OFFLINE_EVALUATION_SUMMARY_SCHEMA_VERSION,
  PORTABLE_MODEL_SCHEMA_VERSION,
  RIDGE_ARCHITECTURE,
  computePortableModelHash,
} from "../src/model/portable-model.mjs";

const HOUR_MS = 3_600_000;

class MemoryStore {
  constructor({
    records = {},
    states = {},
    models = {},
    blobs = {},
    published = {},
    audits = {},
  } = {}) {
    this.records = records;
    this.states = states;
    this.models = models;
    this.blobs = blobs;
    this.published = published;
    this.audits = audits;
  }

  async all(type, { latestOnly = true } = {}) {
    const records = [...(this.records[type] ?? [])];
    if (!latestOnly) return records;
    const latest = new Map();
    for (const record of records) {
      const previous = latest.get(record.record_id);
      if (!previous || record.revision > previous.revision) latest.set(record.record_id, record);
    }
    return [...latest.values()];
  }

  async allByRefs(type, refs) {
    const recordsByRef = new Map(
      (this.records[type] ?? []).map((record) => [
        `${record.record_id}@${record.revision}`,
        record,
      ]),
    );
    return refs
      .map((ref) => recordsByRef.get(`${ref.record_id}@${ref.revision}`))
      .filter(Boolean);
  }

  async allAudit(type) {
    return structuredClone(this.audits[type] ?? []);
  }

  async readState(name, fallback = {}) {
    return structuredClone(this.states[name] ?? fallback);
  }

  async writeState(name, value) {
    this.states[name] = structuredClone(value);
  }

  async readPublishedJson(name, fallback = null) {
    const key = String(name).replace(/\.json$/, "");
    return key in this.published ? structuredClone(this.published[key]) : fallback;
  }

  async writePublishedJson(name, value) {
    const key = String(name).replace(/\.json$/, "");
    this.published[key] = structuredClone(value);
  }

  async readModel(name = "active-model") {
    const value = this.models[name] ?? null;
    if (value instanceof Error) throw value;
    return structuredClone(value);
  }

  async readActiveModel({ invalidAsNull = false } = {}) {
    try {
      return await this.readModel("active-model");
    } catch (error) {
      if (invalidAsNull) return null;
      throw error;
    }
  }

  async readBlob(ref) {
    if (!(ref in this.blobs)) throw new Error(`missing blob: ${ref}`);
    return structuredClone(this.blobs[ref]);
  }
}

function config(overrides = {}) {
  return {
    config_hash: `sha256:${"a".repeat(64)}`,
    feature_schema_version: "features/test",
    deduplication_version: "dedup/test",
    taxonomy_version: "taxonomy/test",
    timezone_database_version: "tzdata-test",
    target: {
      vendor: "openai",
      product: "codex",
      population: "platform",
      plans: ["paid"],
      regions: ["global"],
      quota_bucket: null,
    },
    extractor: {
      model: "deterministic-rules",
      model_version: "test",
      prompt_version: "rules/test",
    },
    providers: {
      x: {
        enabled: true,
        confirmation_identities: [{
          identity_id: "person_tibo_sottiaux",
          source_role: "product_lead",
        }],
        context_identities: [],
        context_queries: [],
      },
    },
    impact_tracking: {
      version: "impact-episode-policy/1",
      enabled: true,
      cluster_gap_hours: 72,
      active_evidence_ttl_hours: 24,
      freshness_half_life_hours: 36,
    },
    model: {
      outcome_coverage_providers: ["x"],
      standardized_feature_clip: 8,
      minimum_live_evaluation_windows: 168,
      minimum_live_evaluation_events: 3,
      maximum_training_days: 180,
      promotion: {
        top_window_hours_per_week: 36,
        minimum_event_window_recall: 0.8,
        require_brier_skill_above: 0,
        maximum_expected_calibration_error: 0.1,
      },
    },
    runtime: {
      forecast_fresh_age_hours: 1.5,
      forecast_stale_age_hours: 3,
      scheduler_interval_minutes: 10,
    },
    ...overrides,
  };
}

function prediction({
  issuedAt = "2026-07-25T10:05:00.000Z",
  cutoff = "2026-07-25T10:00:00.000Z",
  horizonStart = null,
  appConfig = config(),
  modelMeta = null,
} = {}) {
  const issuedMs = Date.parse(issuedAt);
  const start = horizonStart
    ? Date.parse(horizonStart)
    : Math.ceil(issuedMs / HOUR_MS) * HOUR_MS;
  const slots = Array.from({ length: 168 }, (_, index) => ({
    start: new Date(start + index * HOUR_MS).toISOString(),
    end: new Date(start + (index + 1) * HOUR_MS).toISOString(),
    hazard: 0.01,
    first_reset_probability: 0.01 * (0.99 ** index),
    reset_by_end_probability: 1 - 0.99 ** (index + 1),
    rolling_4h_probability: index <= 164 ? 1 - 0.99 ** 4 : null,
    epistemic_interval_80: [0.005, 0.02],
  }));
  const extractor = extractorContract(appConfig);
  return createRecord({
    recordType: "prediction",
    naturalKey: `${issuedAt}:${cutoff}:${modelMeta?.version ?? "test"}`,
    createdAt: issuedAt,
    producer: producer("reset-forecaster", "0.8.0"),
    data: {
      issued_at: issuedAt,
      knowledge_cutoff: cutoff,
      event_process: "first_reset",
      scope: appConfig.target,
      horizon: {
        start: slots[0].start,
        end: slots.at(-1).end,
        boundary: "[start,end)",
      },
      base_slot: "PT1H",
      display_horizon: "PT4H",
      slots,
      no_reset_probability: 0.99 ** 168,
      post_outcome_refractory: {
        policy_version: "post-outcome-refractory-piecewise-hazard-multiplier/1",
        applied: false,
        status: "disabled",
        outcome_selection_basis: "latest_eligible_confirmed_outcome_available_at_cutoff",
        time_basis: "occurred_time_range_end",
        prior_basis: "versioned_non_learned_minimum_inter_event_prior",
        outcome_ref: null,
        outcome_known_at: null,
        outcome_available_at: null,
        outcome_occurred_time_range: null,
        as_of_mode: "live",
        recovery_end_at: null,
        first_slot_multiplier: null,
        base_horizon_probability: 1 - 0.99 ** 168,
        conditioned_horizon_probability: 1 - 0.99 ** 168,
      },
      data_quality: {
        score: 0.8,
        provider_coverage: 0.6,
        outcome_sample_count: 3,
        sample_sufficiency: 1,
        independent_evidence_groups: 1,
      },
      feature_summary: {
        feature_schema_version: appConfig.feature_schema_version,
        feature_vector_digest: `sha256:${"b".repeat(64)}`,
        slot_count: 168,
        feature_count: FEATURE_NAMES.length,
        config_hash: appConfig.config_hash,
        extractor_semantic_policy_hash: extractor.semantic_policy_hash,
        source_record_count: 0,
        coverage_assertion_refs: [],
      },
      model: modelMeta ?? {
        family: "ridge_logistic_discrete_time_hazard",
        version: `${MODEL_VERSION_PREFIX}-test`,
        artifact_hash: "c".repeat(64),
        model_contract_hash: modelContractHash(appConfig),
        validation_status: "validated",
        training_cutoff: "2026-07-20T00:00:00.000Z",
        calibrator_version: null,
        training_data_hash: `sha256:${"d".repeat(64)}`,
      },
    },
  });
}

function portableModelFixture(appConfig, {
  validationStatus = "provisional",
  issuedAt = "2026-07-25T10:05:00.000Z",
  cutoff = "2026-07-25T10:00:00.000Z",
} = {}) {
  const model = {
    schema_version: PORTABLE_MODEL_SCHEMA_VERSION,
    artifact_version: MODEL_ARTIFACT_VERSION,
    architecture: RIDGE_ARCHITECTURE,
    family: "ridge_logistic_discrete_time_hazard",
    compute_backend: "node-cpu",
    model_version: `${MODEL_VERSION_PREFIX}-${validationStatus}-test`,
    validation_status: validationStatus,
    trained_at: "2026-07-20T00:05:00.000Z",
    training_cutoff: "2026-07-20T00:00:00.000Z",
    training_data_hash: `sha256:${"d".repeat(64)}`,
    event_count: 10,
    example_count: 240,
    feature_schema_version: appConfig.feature_schema_version,
    model_contract_hash: modelContractHash(appConfig),
    feature_names: [...FEATURE_NAMES],
    feature_transform: {
      version: FEATURE_TRANSFORM_VERSION,
      mean: FEATURE_NAMES.map(() => 0),
      scale: FEATURE_NAMES.map(() => 1),
      standardized_feature_clip: appConfig.model.standardized_feature_clip,
      active_mask: FEATURE_NAMES.map(() => true),
    },
    parameters: {
      intercept: -4,
      weights: FEATURE_NAMES.map(() => 0),
      covariance: null,
    },
    uncertainty: {
      status: "unavailable",
      reason: "test_fixture",
    },
    calibrator_version: "identity-hourly-hazard/1",
    calibrator: { method: "identity" },
    converged: true,
    stop_reason: "gradient_tolerance",
  };
  model.artifact_hash = computePortableModelHash(model);
  const start = Math.ceil(Date.parse(issuedAt) / HOUR_MS) * HOUR_MS;
  const legacyForHazard = {
    feature_names: FEATURE_NAMES,
    means: model.feature_transform.mean,
    scales: model.feature_transform.scale,
    weights: [-4, ...FEATURE_NAMES.map(() => 0)],
    covariance: null,
    uncertainty: model.uncertainty,
    feature_transform: {
      version: FEATURE_TRANSFORM_VERSION,
      standardized_feature_clip: appConfig.model.standardized_feature_clip,
    },
  };
  const probabilities = deriveProbabilitySlots(Array.from({ length: 168 }, (_, index) => {
    const result = predictHazard(legacyForHazard, FEATURE_NAMES.map(() => 0));
    return {
      start: new Date(start + index * HOUR_MS).toISOString(),
      end: new Date(start + (index + 1) * HOUR_MS).toISOString(),
      hazard: result.probability,
      interval80: result.interval80,
    };
  }));
  const basePrediction = prediction({
    issuedAt,
    cutoff,
    appConfig,
    modelMeta: {
      family: model.family,
      architecture: model.architecture,
      version: model.model_version,
      artifact_hash: model.artifact_hash,
      model_contract_hash: model.model_contract_hash,
      validation_status: validationStatus,
      training_cutoff: model.training_cutoff,
      calibrator_version: "identity-hourly-hazard/1",
      training_data_hash: model.training_data_hash,
      compute_backend: model.compute_backend,
    },
  });
  basePrediction.data.slots = probabilities.slots;
  basePrediction.data.no_reset_probability = probabilities.noResetProbability;
  basePrediction.data.post_outcome_refractory.base_horizon_probability =
    1 - probabilities.noResetProbability;
  basePrediction.data.post_outcome_refractory.conditioned_horizon_probability =
    1 - probabilities.noResetProbability;
  return { model, forecast: basePrediction };
}

function makeServingSnapshot(appConfig, {
  materializedAt = "2026-07-25T10:10:00.000Z",
  savedPrediction = null,
  readiness = null,
  historyResults = [],
  evidenceProjection = null,
  evaluationResult = null,
  evaluationEventViews = null,
  providerStates = {},
  collectorRuntime = {},
} = {}) {
  const snapConfig = servingSnapshotConfig(appConfig);
  return {
    schema_version: SERVING_SNAPSHOT_SCHEMA_VERSION,
    config_hash: snapConfig.config_hash,
    serving_config_hash: snapConfig.serving_config_hash,
    materialized_at: materializedAt,
    prediction_ref: savedPrediction
      ? {
          record_id: savedPrediction.record_id,
          revision: savedPrediction.revision,
          issued_at: savedPrediction.data.issued_at,
          knowledge_cutoff: savedPrediction.data.knowledge_cutoff,
          snapshot_url: `/api/forecast/snapshots/${savedPrediction.record_id}/${savedPrediction.revision}`,
        }
      : null,
    prediction: savedPrediction,
    prediction_hash: savedPrediction ? hashLabel(savedPrediction) : null,
    runtime_watermark: {
      last_status: collectorRuntime.last_status ?? "completed",
      last_success_at: collectorRuntime.last_success_at ?? materializedAt,
      state_hash: hashLabel(collectorRuntime),
    },
    readiness: readiness ?? {
      serving_ready: Boolean(savedPrediction),
      serving_stage: savedPrediction
        ? (savedPrediction.data?.model?.validation_status ?? "validated")
        : "blocked",
      publication_ready: false,
      synthetic_only: false,
      serving_blockers: savedPrediction ? [] : ["forecast_missing"],
      publication_blockers: savedPrediction ? [] : ["forecast_missing"],
      pipeline_status: collectorRuntime.last_status ?? "completed",
      model: {
        active_available: Boolean(savedPrediction),
        champion_available: savedPrediction?.data?.model?.validation_status === "validated",
        version: savedPrediction?.data?.model?.version ?? null,
        artifact_hash: savedPrediction?.data?.model?.artifact_hash ?? null,
        compatibility: { compatible: true, reason: null },
        walk_forward_gate_passed: false,
        real_walk_forward_acceptance_proven: false,
      },
      prediction_integrity: { valid: Boolean(savedPrediction), reasons: [] },
      provisional_model: { available: false, eligibility: { enabled: false, eligible: false } },
      current_forecast: savedPrediction
        ? {
            status: "fresh",
            effective_stale: false,
            issued_at: savedPrediction.data.issued_at,
            knowledge_cutoff: savedPrediction.data.knowledge_cutoff,
          }
        : { status: "missing", effective_stale: false },
    },
    history_results: historyResults,
    evidence_projection: evidenceProjection ?? {
      knowledge_cutoff: savedPrediction?.data?.knowledge_cutoff ?? null,
      items: [],
      core: [],
      experience: [],
      competition: [],
      other_context: [],
      timeline: [],
      impact_episodes: [],
      pending_next_forecast: { items: [], core: [], experience: [], competition: [], other_context: [] },
    },
    evaluation_result: evaluationResult ?? {
      evaluation: null,
      compatibility: null,
      invalidated: [],
    },
    evaluation_event_views: evaluationEventViews ?? {
      all_history: [],
      reporting: [],
    },
    provider_states: providerStates,
    collector_runtime: collectorRuntime,
  };
}

function observation(id, revision, text, publishedAt) {
  return {
    record_id: id,
    revision,
    created_at: publishedAt,
    data: {
      canonical_url: `https://x.com/example/status/${id}-${revision}`,
      published_at: publishedAt,
      ingest_provider: "x",
      author: { display_handle: `@source-r${revision}` },
      content: { text },
    },
  };
}

function timelineObservation({
  id,
  statusId,
  text,
  publishedAt,
  identity = "person_tibo_sottiaux",
  provider = "rsshub_x_timeline",
  mediaType = "text/plain",
}) {
  const item = observation(id, 1, text, publishedAt);
  item.data.provider_item_id = statusId;
  item.data.canonical_url = `https://x.com/thsottiaux/status/${statusId}`;
  item.data.ingest_provider = provider;
  item.data.first_seen_at = publishedAt;
  item.data.fetched_at = publishedAt;
  item.data.author = {
    identity_id: identity,
    display_handle: identity === "person_tibo_sottiaux"
      ? "@thsottiaux"
      : "@someone_else",
  };
  item.data.content.media_type = mediaType;
  return item;
}

function impactEpisode(
  id,
  currentPressure,
  lastUpdate,
  runConfig = config(),
) {
  const contractHash = hashLabel(impactEpisodeContract(runConfig));
  const impact = {
    category: "tool_execution",
    severity: "medium",
    lifecycle: "active",
    affected_scope: "multiple_users",
    affected_surfaces: ["cli", "tool_use"],
    workaround: "unknown",
    evidence_basis: "first_party_report",
  };
  return {
    record_id: id,
    revision: 1,
    created_at: lastUpdate,
    producer: {
      name: "impact-episode-builder",
      version: "0.1.0",
      config_hash: contractHash,
    },
    data: {
      as_of: lastUpdate,
      policy_version: "impact-episode-policy/1",
      policy_config_hash: contractHash,
      policy_parameters: {
        cluster_gap_hours: 72,
        active_evidence_ttl_hours: 24,
        freshness_half_life_hours: 36,
      },
      state: "active",
      trend: "rising",
      category: "tool_execution",
      update_kind: "evidence_added",
      current_pressure: currentPressure,
      peak_pressure: Math.max(currentPressure, 0.9),
      pressure_components: {
        independent_evidence_count: 1,
      },
      current_impact: impact,
      peak_impact: impact,
      first_observed_at: "2026-07-24T00:00:00.000Z",
      last_independent_update_at: lastUpdate,
      evidence: [{ record_id: `signal_${id}`, revision: 1 }],
    },
  };
}

function signal({
  id,
  observationRef,
  availableAt,
  role,
  derivation,
  identity = null,
  group = id,
  eventType = "release",
  impact = null,
  competitiveContext = null,
  runConfig = config(),
}) {
  const extractor = extractorContract(runConfig);
  return {
    record_id: id,
    revision: 1,
    created_at: availableAt,
    producer: {
      name: "rule-claim-extractor",
      version: extractor.model_version,
    },
    data: {
      available_at: availableAt,
      observation_refs: [observationRef],
      claim: {
        event_type: eventType,
        phase: "completed",
        scope: { vendor: "openai", product: "codex" },
        impact,
        competitive_context: competitiveContext,
      },
      extraction: {
        model: extractor.model,
        model_version: extractor.model_version,
        prompt_version: extractor.prompt_version,
        semantic_policy_hash: extractor.semantic_policy_hash,
        relevance: {
          policy_version: "reset-topic-relevance/test",
          decision: "relevant",
          reason_code: "test_signal",
          basis: "self",
          matched_segments: [],
          context_refs: [],
        },
      },
      provenance: {
        source_role: role,
        source_identity_id: identity,
        derivation,
        independence_group_id: group,
      },
    },
  };
}

async function serverForSnapshot(t, snapshot, appConfig, now) {
  const provider = createServingSnapshotProvider(snapshot);
  const server = http.createServer(createRequestHandler({
    servingSnapshotProvider: provider,
    config: appConfig,
    now: () => (typeof now === "function" ? now() : new Date(now)),
  }));
  await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
  t.after(() => new Promise((resolve) => server.close(resolve)));
  return { base: `http://127.0.0.1:${server.address().port}`, provider };
}

function requestThroughProxy(base, {
  path: requestPath = "/api/live",
  method = "GET",
  headers = {},
} = {}) {
  const target = new URL(base);
  return new Promise((resolve, reject) => {
    const request = http.request({
      hostname: target.hostname,
      port: target.port,
      path: requestPath,
      method,
      headers,
    }, (response) => {
      response.resume();
      response.once("end", () => resolve(response));
    });
    request.once("error", reject);
    request.end();
  });
}

test("serving snapshot reuse is bound to the current outcome contract", () => {
  const snapshotConfig = servingSnapshotConfig(config());
  assert.equal(
    snapshotConfig.outcome_label_policy_version,
    OUTCOME_LABEL_POLICY_VERSION,
  );
  assert.equal(
    snapshotConfig.outcome_adjudicator_version,
    OUTCOME_ADJUDICATOR_VERSION,
  );
  assert.match(snapshotConfig.serving_config_hash, /^sha256:[a-f0-9]{64}$/);
});

test("startup snapshot validation rejects changed provider and serving configuration", () => {
  const appConfig = config();
  const snapshotConfig = servingSnapshotConfig(appConfig);
  const snapshot = {
    schema_version: SERVING_SNAPSHOT_SCHEMA_VERSION,
    config_hash: snapshotConfig.config_hash,
    serving_config_hash: snapshotConfig.serving_config_hash,
    materialized_at: "2026-09-13T00:00:00.000Z",
    prediction_ref: null,
    prediction: null,
    prediction_hash: null,
  };
  assert.equal(isServingSnapshotUsable(snapshot, { config: appConfig }), true);
  assert.equal(isServingSnapshotUsable(snapshot, {
    config: { ...appConfig, config_hash: "maintenance-provider-config" },
  }), false);
  assert.equal(isServingSnapshotUsable(snapshot, {
    config: { ...appConfig, runtime: { ...appConfig.runtime, forecast_fresh_age_hours: 7 } },
  }), false);
});

test("Toy can read public projections without exposing writes or operations through CORS", async (t) => {
  const origin = "https://www.bilibilitoy.com";
  const { base } = await serverForSnapshot(
    t,
    null,
    config(),
    "2026-07-25T10:10:00.000Z",
  );
  for (const requestPath of [
    "/api/health",
    "/api/history/results",
    "/api/evidence/recent",
    "/api/forecast/snapshots/pred_missing/1",
  ]) {
    const response = await requestThroughProxy(base, { path: requestPath, headers: { origin } });
    assert.equal(response.headers["access-control-allow-origin"], origin, requestPath);
    assert.equal(response.headers.vary, "Origin", requestPath);
    assert.equal(response.headers["access-control-allow-credentials"], undefined);
  }
  for (const headers of [{}, { origin: "https://example.com" }, { origin: "https://www.bilibilitoy.com.example.com" }]) {
    const response = await requestThroughProxy(base, { path: "/api/health", headers });
    assert.equal(response.headers["access-control-allow-origin"], undefined);
    assert.equal(response.headers.vary, "Origin");
  }
  for (const [method, requestPath] of [
    ["POST", "/api/health"],
    ["POST", "/api/web-push/subscriptions"],
    ["GET", "/api/operations/traffic"],
    ["GET", "/"],
  ]) {
    const response = await requestThroughProxy(base, { method, path: requestPath, headers: { origin } });
    assert.equal(response.headers["access-control-allow-origin"], undefined, `${method} ${requestPath}`);
  }
});

test("public HTTP requests redirect to the configured HTTPS origin", async (t) => {
  const publicHost = "codexreset.dreaife.tokyo";
  const { base } = await serverForSnapshot(
    t,
    null,
    config({
      runtime: {
        public_base_url: `https://${publicHost}`,
        forecast_fresh_age_hours: 1.5,
        forecast_stale_age_hours: 3,
      },
    }),
    "2026-07-25T10:10:00.000Z",
  );

  const redirected = await requestThroughProxy(base, {
    path: "/en/accuracy?ref=gsc%2Fmanual",
    headers: {
      host: publicHost,
      "x-forwarded-proto": "http",
    },
  });
  assert.equal(redirected.statusCode, 308);
  assert.equal(
    redirected.headers.location,
    `https://${publicHost}/en/accuracy?ref=gsc%2Fmanual`,
  );
  assert.equal(redirected.headers["cache-control"], "public, max-age=3600");

  const secure = await requestThroughProxy(base, {
    headers: { host: publicHost, "x-forwarded-proto": "https" },
  });
  assert.equal(secure.statusCode, 200);

  const local = await requestThroughProxy(base, {
    headers: { "x-forwarded-proto": "http" },
  });
  assert.equal(local.statusCode, 200);

  const spoofedForwardedHost = await requestThroughProxy(base, {
    headers: {
      host: "attacker.example",
      "x-forwarded-host": publicHost,
      "x-forwarded-proto": "http",
    },
  });
  assert.equal(spoofedForwardedHost.statusCode, 200);

  const ambiguousProto = await requestThroughProxy(base, {
    headers: {
      host: publicHost,
      "x-forwarded-proto": "http, https",
    },
  });
  assert.equal(ambiguousProto.statusCode, 200);

  const post = await requestThroughProxy(base, {
    method: "POST",
    headers: { host: publicHost, "x-forwarded-proto": "http" },
  });
  assert.equal(post.statusCode, 308);
});

test("exact forecast snapshots are immutable while current forecasts remain no-store", async (t) => {
  const appConfig = config();
  const savedPrediction = prediction({ appConfig });
  const snapshot = makeServingSnapshot(appConfig, {
    materializedAt: "2026-07-25T10:10:00.000Z",
    savedPrediction,
    providerStates: {
      x: { last_success_at: "2026-07-25T10:05:00.000Z", last_error: null },
    },
  });
  const { base } = await serverForSnapshot(
    t,
    snapshot,
    appConfig,
    "2026-07-25T10:10:00.000Z",
  );
  const healthResponse = await fetch(`${base}/api/health`);
  const health = await healthResponse.json();
  const snapshotUrl =
    `${base}/api/forecast/snapshots/${savedPrediction.record_id}/${savedPrediction.revision}`;
  const response = await fetch(snapshotUrl);
  assert.equal(response.status, 200);
  assert.equal(
    response.headers.get("cache-control"),
    "public, max-age=31536000, immutable",
  );
  const etag = response.headers.get("etag");
  assert.match(etag, /^"[a-f0-9]{64}"$/);
  assert.deepEqual(await response.json(), savedPrediction);

  const conditional = await fetch(snapshotUrl, {
    headers: { "if-none-match": etag },
  });
  assert.equal(conditional.status, 304);
  assert.equal(conditional.headers.get("etag"), etag);
  assert.equal(
    conditional.headers.get("cache-control"),
    "public, max-age=31536000, immutable",
  );
  assert.equal(await conditional.text(), "");

  const missing = await fetch(
    `${base}/api/forecast/snapshots/${savedPrediction.record_id}/2`,
  );
  assert.equal(missing.status, 404);
  assert.equal(missing.headers.get("cache-control"), "no-store");

  const current = await fetch(`${base}/api/forecast/current`);
  assert.equal(current.headers.get("cache-control"), "no-store");
  assert.deepEqual(health.current_prediction_ref, {
    record_id: savedPrediction.record_id,
    revision: savedPrediction.revision,
    issued_at: savedPrediction.data.issued_at,
    knowledge_cutoff: savedPrediction.data.knowledge_cutoff,
    snapshot_url:
      `/api/forecast/snapshots/${savedPrediction.record_id}/${savedPrediction.revision}`,
  });
  assert.equal(health.synthetic_only, false);
});

test("forecaster-web dynamically recomputes clock freshness and hot-reloads serving-snapshot.json via fs.stat", async (t) => {
  const dir = await fs.mkdtemp(path.join(os.tmpdir(), "reset-web-dynamic-"));
  t.after(() => fs.rm(dir, { recursive: true, force: true }));
  const store = await new SqliteStore(dir).init();
  const appConfig = config();
  const savedPrediction = prediction({ appConfig });
  const initialSnapshot = makeServingSnapshot(appConfig, {
    materializedAt: "2026-07-25T10:10:00.000Z",
    savedPrediction,
    providerStates: {
      x: { last_success_at: "2026-07-25T10:05:00.000Z", last_error: null },
    },
    collectorRuntime: {
      last_success_at: "2026-07-25T10:06:00.000Z",
      last_status: "completed",
      last_error: null,
    },
  });
  await store.writePublishedJson("serving-snapshot", initialSnapshot);

  let requestNow = new Date("2026-07-25T10:10:00.000Z");
  const publishedReader = createPublishedReader(dir);
  const server = http.createServer(createRequestHandler({
    publishedReader,
    config: appConfig,
    now: () => new Date(requestNow),
  }));
  await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
  t.after(() => new Promise((resolve) => server.close(resolve)));
  const base = `http://127.0.0.1:${server.address().port}`;

  const freshHealth = await (await fetch(`${base}/api/health`)).json();
  assert.equal(freshHealth.provider_freshness.exact.status, "fresh");
  assert.equal(freshHealth.effective_stale, false);

  // Advance wall clock by 5 hours without changing published/serving-snapshot.json
  requestNow = new Date("2026-07-25T15:10:00.000Z");
  const staleRes = await fetch(`${base}/api/health`);
  assert.equal(staleRes.status, 503);
  const staleHealth = await staleRes.json();
  assert.equal(staleHealth.status, "stale");
  assert.equal(staleHealth.effective_stale, true);
  assert.equal(staleHealth.provider_freshness.exact.status, "stale");

  // Collector writes a new snapshot -> web hot-reloads on next request
  const refreshedPrediction = prediction({
    issuedAt: "2026-07-25T15:05:00.000Z",
    cutoff: "2026-07-25T15:00:00.000Z",
    appConfig,
  });
  refreshedPrediction.record_id = "pred_refreshed";
  await store.writePublishedJson(
    "serving-snapshot",
    makeServingSnapshot(appConfig, {
      materializedAt: "2026-07-25T15:06:00.000Z",
      savedPrediction: refreshedPrediction,
      providerStates: {
        x: { last_success_at: "2026-07-25T15:05:00.000Z", last_error: null },
      },
      collectorRuntime: {
        last_success_at: "2026-07-25T15:06:00.000Z",
        last_status: "completed",
        last_error: null,
      },
    }),
  );
  const reloadedHealth = await (await fetch(`${base}/api/health`)).json();
  assert.equal(reloadedHealth.current_prediction_ref.record_id, "pred_refreshed");
  assert.equal(reloadedHealth.effective_stale, false);
});

test("health returns warming when published serving-snapshot.json is missing", async (t) => {
  const appConfig = config();
  const { base, provider } = await serverForSnapshot(
    t,
    null,
    appConfig,
    "2026-07-25T10:10:00.000Z",
  );
  const warmingResponse = await fetch(`${base}/api/health`);
  assert.equal(warmingResponse.status, 503);
  assert.equal(warmingResponse.headers.get("cache-control"), "no-store");
  const warming = await warmingResponse.json();
  assert.equal(warming.status, "warming");
  assert.equal(warming.error, "forecast_warming");
  assert.equal(warming.pipeline_status, "warming");
  assert.equal(warming.current_prediction_ref, null);
  assert.deepEqual(warming.serving_blockers, ["serving_snapshot_warming"]);

  const savedPrediction = prediction({ appConfig });
  provider.publish(makeServingSnapshot(appConfig, {
    materializedAt: "2026-07-25T10:10:00.000Z",
    savedPrediction,
    providerStates: {
      x: { last_success_at: "2026-07-25T10:05:00.000Z", last_error: null },
    },
  }));
  const readyHealth = await (await fetch(`${base}/api/health`)).json();
  assert.notEqual(readyHealth.status, "warming");
  assert.equal(readyHealth.current_prediction_ref.record_id, savedPrediction.record_id);
  const exactResponse = await fetch(`${base}${readyHealth.current_prediction_ref.snapshot_url}`);
  assert.equal(exactResponse.status, 200);
  assert.deepEqual(await exactResponse.json(), savedPrediction);
});

test("last-good published read model serves every public display route without canonical scans", async (t) => {
  const appConfig = config();
  const savedPrediction = prediction({ appConfig });
  const agedSnapshot = makeServingSnapshot(appConfig, {
    materializedAt: "2026-07-25T09:00:00.000Z",
    savedPrediction,
    providerStates: {
      x: { last_success_at: "2026-07-25T10:05:00.000Z", last_error: null },
    },
    collectorRuntime: {
      last_success_at: "2026-07-25T09:00:00.000Z",
      last_status: "completed",
      last_prediction_id: savedPrediction.record_id,
      last_error: null,
    },
  });
  const { base } = await serverForSnapshot(
    t,
    agedSnapshot,
    appConfig,
    "2026-07-25T10:10:00.000Z",
  );

  const healthResponse = await fetch(`${base}/api/health`);
  const health = await healthResponse.json();
  assert.equal(health.display_available, true);
  assert.equal(health.display_snapshot_status, "last_good");
  assert.equal(health.current_prediction_ref.record_id, savedPrediction.record_id);

  const [
    snapshotResponse,
    currentResponse,
    readinessResponse,
    historyResponse,
    evaluationResponse,
    evaluationEventsResponse,
    evidenceResponse,
  ] = await Promise.all([
    fetch(`${base}${health.current_prediction_ref.snapshot_url}`),
    fetch(`${base}/api/forecast/current`),
    fetch(`${base}/api/readiness`),
    fetch(`${base}/api/history/results`),
    fetch(`${base}/api/evaluation/summary`),
    fetch(`${base}/api/evaluation/events`),
    fetch(`${base}/api/evidence/recent`),
  ]);
  assert.equal(snapshotResponse.status, 200);
  assert.deepEqual(await snapshotResponse.json(), savedPrediction);
  assert.ok([200, 503].includes(currentResponse.status));
  assert.equal(readinessResponse.status, 200);
  assert.equal(historyResponse.status, 200);
  assert.ok(Array.isArray((await historyResponse.json()).results));
  assert.ok([200, 503].includes(evaluationResponse.status));
  assert.equal(evaluationEventsResponse.status, 200);
  assert.ok(Array.isArray((await evaluationEventsResponse.json()).events));
  assert.equal(evidenceResponse.status, 200);
  assert.equal(
    (await evidenceResponse.json()).knowledge_cutoff,
    savedPrediction.data.knowledge_cutoff,
  );
});

async function serveProjectedEvidence(t, { store, appConfig, savedPrediction, now = "2026-07-25T10:10:00.000Z" }) {
  const evidenceProjection = await buildRecentEvidenceProjection(
    store,
    appConfig,
    { prediction: savedPrediction, at: new Date(now) },
  );
  const snapshot = makeServingSnapshot(appConfig, {
    materializedAt: now,
    savedPrediction,
    evidenceProjection,
  });
  const { base } = await serverForSnapshot(t, snapshot, appConfig, now);
  const response = await fetch(`${base}/api/evidence/recent`);
  assert.equal(response.status, 200);
  return response.json();
}

test("recent evidence is aligned to the forecast cutoff and aggregator summaries never become core", async (t) => {
  const appConfig = config();
  const savedPrediction = prediction({ appConfig });
  const before = observation(
    "obs_before",
    1,
    "Codex released a new coding model.",
    "2026-07-25T09:30:00.000Z",
  );
  const afterAggregator = observation(
    "obs_after_aggregator",
    1,
    "Summary of a Tibo Codex update.",
    "2026-07-25T10:01:00.000Z",
  );
  const afterCommunity = observation(
    "obs_after_community",
    1,
    "Community report about Codex.",
    "2026-07-25T10:02:00.000Z",
  );
  const duplicateAggregator = observation(
    "obs_duplicate_aggregator",
    1,
    "Summary of the same exact Codex source.",
    "2026-07-25T09:59:00.000Z",
  );
  const obsolete = observation(
    "obs_obsolete_extractor",
    1,
    "Obsolete extraction that the current topic policy rejects.",
    "2026-07-25T09:58:00.000Z",
  );
  const obsoleteSignal = signal({
    id: "sig_obsolete_extractor",
    observationRef: { record_id: obsolete.record_id, revision: 1 },
    availableAt: obsolete.created_at,
    role: "aggregator",
    derivation: "summarizes",
    runConfig: appConfig,
  });
  obsoleteSignal.producer.version = "old-extractor";
  obsoleteSignal.data.extraction.model_version = "old-extractor";
  obsoleteSignal.data.extraction.prompt_version = "old-rules";
  obsoleteSignal.data.extraction.semantic_policy_hash =
    "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
  const store = new MemoryStore({
    records: {
      raw_observation: [
        duplicateAggregator,
        before,
        afterAggregator,
        afterCommunity,
        obsolete,
      ],
      normalized_signal: [
        obsoleteSignal,
        signal({
          id: "sig_duplicate_aggregator",
          observationRef: { record_id: duplicateAggregator.record_id, revision: 1 },
          availableAt: duplicateAggregator.created_at,
          role: "aggregator",
          derivation: "summarizes",
          identity: "person_tibo_sottiaux",
          group: "ind_shared_exact",
          runConfig: appConfig,
        }),
        signal({
          id: "sig_before",
          observationRef: { record_id: before.record_id, revision: 1 },
          availableAt: before.created_at,
          role: "product_lead",
          derivation: "primary_statement",
          identity: "person_tibo_sottiaux",
          group: "ind_shared_exact",
          runConfig: appConfig,
        }),
        signal({
          id: "sig_after_aggregator",
          observationRef: { record_id: afterAggregator.record_id, revision: 1 },
          availableAt: afterAggregator.created_at,
          role: "aggregator",
          derivation: "summarizes",
          identity: "person_tibo_sottiaux",
          runConfig: appConfig,
        }),
        signal({
          id: "sig_after_community",
          observationRef: { record_id: afterCommunity.record_id, revision: 1 },
          availableAt: afterCommunity.created_at,
          role: "community",
          derivation: "independent_observation",
          runConfig: appConfig,
        }),
      ],
    },
  });
  const evidence = await serveProjectedEvidence(t, { store, appConfig, savedPrediction });
  assert.equal(evidence.knowledge_cutoff, "2026-07-25T10:00:00.000Z");
  assert.equal("community" in evidence, false);
  assert.deepEqual(evidence.core.map((item) => item.signal_ref.record_id), ["sig_before"]);
  assert.ok(!evidence.other_context.some((item) =>
    item.signal_ref.record_id === "sig_duplicate_aggregator"
  ));
  assert.ok(!evidence.items.some((item) =>
    item.signal_ref.record_id === "sig_obsolete_extractor"
  ));
  assert.equal(
    evidence.items.filter((item) => item.independence_group_id === "ind_shared_exact").length,
    1,
  );
  assert.equal(evidence.core[0].source.canonical_url, before.data.canonical_url);
  assert.equal(evidence.core[0].source.published_at, before.data.published_at);
  assert.ok(evidence.items.every((item) => item.available_at <= evidence.knowledge_cutoff));
  assert.deepEqual(
    new Set(evidence.pending_next_forecast.items.map((item) => item.signal_ref.record_id)),
    new Set(["sig_after_aggregator", "sig_after_community"]),
  );
  assert.equal(evidence.pending_next_forecast.core.length, 0);
  assert.ok(evidence.pending_next_forecast.items.every((item) =>
    item.pending_next_forecast && !item.included_in_forecast,
  ));
});

test("recent evidence partitions experience impact and competition by semantics", async (t) => {
  const appConfig = config();
  const savedPrediction = prediction({ appConfig });
  const experienceObservation = observation(
    "obs_experience",
    1,
    "Codex CLI hangs during MCP tool execution.",
    "2026-07-25T09:20:00.000Z",
  );
  const competitionObservation = observation(
    "obs_competition",
    1,
    "Anthropic released Claude Code 5.",
    "2026-07-25T09:25:00.000Z",
  );
  const experience = signal({
    id: "sig_experience",
    observationRef: { record_id: experienceObservation.record_id, revision: 1 },
    availableAt: experienceObservation.created_at,
    role: "community",
    derivation: "independent_observation",
    eventType: "experience_issue",
    impact: {
      category: "tool_execution",
      severity: "medium",
      lifecycle: "active",
      affected_scope: "individual",
      affected_surfaces: ["cli", "mcp"],
      workaround: "unknown",
      evidence_basis: "first_party_report",
    },
    runConfig: appConfig,
  });
  experience.data.provenance.feature_eligible = false;
  const competition = signal({
    id: "sig_competition",
    observationRef: { record_id: competitionObservation.record_id, revision: 1 },
    availableAt: competitionObservation.created_at,
    role: "official",
    derivation: "primary_statement",
    eventType: "competitor_model_release",
    competitiveContext: {
      kind: "coding_agent_release",
      relevance: "direct",
      stage: "rolled_out",
    },
    runConfig: appConfig,
  });
  competition.data.claim.scope = {
    vendor: "other",
    product: "competing_model",
  };
  const store = new MemoryStore({
    records: {
      raw_observation: [experienceObservation, competitionObservation],
      normalized_signal: [experience, competition],
    },
  });
  const evidence = await serveProjectedEvidence(t, { store, appConfig, savedPrediction });
  assert.equal("community" in evidence, false);
  assert.deepEqual(
    evidence.experience.map((item) => item.signal_ref.record_id),
    ["sig_experience"],
  );
  assert.deepEqual(
    evidence.competition.map((item) => item.signal_ref.record_id),
    ["sig_competition"],
  );
  assert.equal(evidence.experience[0].impact.severity, "medium");
  assert.equal(evidence.experience[0].forecast_feature_eligible, false);
  assert.equal(evidence.experience[0].known_at_forecast_cutoff, true);
  assert.equal(evidence.experience[0].included_in_forecast, false);
  assert.equal(evidence.competition[0].included_in_forecast, true);
  assert.equal(evidence.competition[0].competitive_context.relevance, "direct");
});

test("recent evidence exposes unclassified Tibo originals and ranked impact episodes", async (t) => {
  const appConfig = config();
  const savedPrediction = prediction({ appConfig });
  const matched = timelineObservation({
    id: "obs_timeline_matched",
    statusId: "2075657265508647008",
    text: "Codex released an exact product update.",
    publishedAt: "2026-07-25T09:30:00.000Z",
  });
  const unmatched = timelineObservation({
    id: "obs_timeline_unmatched",
    statusId: "2075657266508647008",
    text: "A Tibo post with no reset or extraction keywords.",
    publishedAt: "2026-07-25T09:35:00.000Z",
  });
  const duplicate = timelineObservation({
    id: "obs_timeline_duplicate",
    statusId: "2075657266508647008",
    text: "Historical duplicate of the same Tibo post.",
    publishedAt: "2026-07-25T09:35:00.000Z",
    provider: "historical_monitor",
  });
  duplicate.data.first_seen_at = "2026-07-25T09:20:00.000Z";
  const otherIdentity = timelineObservation({
    id: "obs_timeline_other",
    statusId: "2075657267508647008",
    text: "Another identity should not enter the Tibo timeline.",
    publishedAt: "2026-07-25T09:40:00.000Z",
    identity: "someone_else",
  });
  const quarantined = timelineObservation({
    id: "obs_timeline_quarantined",
    statusId: "2075657267608647008",
    text: JSON.stringify({
      schema_version: "rsshub-x-relation-quarantine/1",
      reason_code: "ambiguous_reply_metadata",
      reason: "reply marker lacks an exact parent",
      source_text: "Re @someone relation awaiting exact context.",
    }),
    publishedAt: "2026-07-25T09:42:00.000Z",
    mediaType: "application/vnd.reset-provider-quarantine+json",
  });
  const summary = timelineObservation({
    id: "obs_timeline_summary",
    statusId: "2075657268508647008",
    text: "A summary is not an exact original post.",
    publishedAt: "2026-07-25T09:45:00.000Z",
    mediaType: "application/vnd.x-search-summary+text",
  });
  const matchedSignal = signal({
    id: "sig_timeline_matched",
    observationRef: { record_id: matched.record_id, revision: 1 },
    availableAt: matched.created_at,
    role: "product_lead",
    derivation: "primary_statement",
    identity: "person_tibo_sottiaux",
    eventType: "release",
    runConfig: appConfig,
  });
  const categories = [
    "availability",
    "performance",
    "correctness",
    "tool_execution",
    "session_state",
    "quota_accounting",
    "auth",
    "client_ux",
    "security_privacy",
    "data_integrity",
  ];
  const extractor = extractorContract(appConfig);
  const impactObs = [];
  const impactSigs = [];
  for (let index = 0; index < 10; index += 1) {
    const isTopPair = index < 2;
    const severity = isTopPair ? "critical" : index < 5 ? "high" : index < 8 ? "medium" : "low";
    const affectedScope = isTopPair ? "platform" : "multiple_users";
    const availableAt = index === 0
      ? "2026-07-25T09:50:00.000Z"
      : index === 1
        ? "2026-07-25T09:40:00.000Z"
        : `2026-07-25T0${index - 1}:00:00.000Z`;
    const obsId = `obs_impact_${index}`;
    const obsRec = {
      record_type: "raw_observation",
      record_id: obsId,
      revision: 1,
      created_at: availableAt,
      data: {
        ingest_provider: "rsshub_x_timeline",
        provider_item_id: `impact_item_${index}`,
        canonical_url: `https://x.com/example/status/90000000000000000${index}`,
        published_at: availableAt,
        first_seen_at: availableAt,
        fetched_at: availableAt,
        author: { identity_id: `impact_user_${index}`, display_handle: `@impact${index}` },
        content: {
          media_type: "text/plain",
          text: `Distinct codex ${categories[index]} regression token_${index} alpha_${index}`,
        },
      },
    };
    const sigRec = {
      record_type: "normalized_signal",
      record_id: `sig_impact_${index}`,
      revision: 1,
      created_at: availableAt,
      producer: {
        name: "rule-claim-extractor",
        version: extractor.model_version,
      },
      data: {
        available_at: availableAt,
        observation_refs: [{ record_id: obsId, revision: 1 }],
        claim: {
          event_type: "experience_issue",
          phase: "started",
          scope: { vendor: "openai", product: "codex", population: "affected_users" },
          impact: {
            category: categories[index],
            severity,
            lifecycle: "active",
            affected_scope: affectedScope,
            affected_surfaces: ["cli"],
            workaround: "none",
            evidence_basis: "first_party_report",
          },
          competitive_context: null,
        },
        provenance: {
          source_role: "community",
          source_identity_id: `impact_user_${index}`,
          derivation: "primary_statement",
          independence_group_id: `ind_impact_${index}`,
          feature_eligible: false,
        },
        extraction: {
          model: extractor.model,
          model_version: extractor.model_version,
          prompt_version: extractor.prompt_version,
          semantic_policy_hash: extractor.semantic_policy_hash,
          relevance: {
            policy_version: extractor.topic_relevance_policy_version,
            decision: "relevant",
            reason_code: "target_operational_claim",
          },
        },
      },
    };
    impactObs.push(obsRec);
    impactSigs.push(sigRec);
  }
  const store = new MemoryStore({
    records: {
      raw_observation: [matched, duplicate, unmatched, quarantined, otherIdentity, summary, ...impactObs],
      normalized_signal: [matchedSignal, ...impactSigs],
    },
  });
  const evidence = await serveProjectedEvidence(t, { store, appConfig, savedPrediction });

  assert.deepEqual(
    evidence.timeline.map((item) => item.status_id),
    [
      "2075657267608647008",
      "2075657266508647008",
      "2075657265508647008",
    ],
  );
  assert.equal(evidence.timeline[0].matched_signal, false);
  assert.equal(evidence.timeline[0].event_type, null);
  assert.equal(evidence.timeline[0].relevance, "pending_context");
  assert.equal(evidence.timeline[0].relevance_reason, "ambiguous_reply_metadata");
  assert.equal(evidence.timeline[0].quarantined_relation, true);
  assert.equal(
    evidence.timeline[0].text,
    "Re @someone relation awaiting exact context.",
  );
  assert.equal(evidence.timeline[0].forecast_feature_eligible, false);
  assert.equal(evidence.timeline[0].ingest_provider, "rsshub_x_timeline");
  assert.equal(evidence.timeline[1].first_seen_at, duplicate.data.first_seen_at);
  assert.equal(evidence.timeline[1].quarantined_relation, false);
  assert.equal(evidence.timeline[2].matched_signal, true);
  assert.equal(evidence.timeline[2].event_type, "release");
  assert.equal(evidence.timeline[2].relevance, "relevant");

  assert.equal(evidence.impact_episodes.length, 8);
  assert.deepEqual(evidence.impact_tracking, {
    enabled: true,
    policy_version: "impact-episode-policy/1",
    contract_hash: hashLabel(impactEpisodeContract(appConfig)),
    latest_episode_as_of: "2026-07-25T10:10:00.000Z",
    episode_count: 8,
  });
  assert.deepEqual(
    evidence.impact_episodes.slice(0, 2).map((item) => item.last_independent_update_at),
    ["2026-07-25T09:50:00.000Z", "2026-07-25T09:40:00.000Z"],
  );
  assert.ok(
    evidence.impact_episodes.every((item, index, all) =>
      index === 0 ||
      Number(all[index - 1].current_pressure) >= Number(item.current_pressure)
    ),
  );
});

test("disabled impact tracking does not project episodes from impact signals", async (t) => {
  const appConfig = config({
    impact_tracking: {
      version: "impact-episode-policy/1",
      enabled: false,
      cluster_gap_hours: 72,
      active_evidence_ttl_hours: 24,
      freshness_half_life_hours: 36,
    },
  });
  const savedPrediction = prediction({ appConfig });
  const extractor = extractorContract(appConfig);
  const store = new MemoryStore({
    records: {
      raw_observation: [{
        record_type: "raw_observation",
        record_id: "obs_disabled_impact",
        revision: 1,
        created_at: "2026-07-24T09:50:00.000Z",
        data: {
          ingest_provider: "rsshub_x_timeline",
          provider_item_id: "disabled_impact",
          canonical_url: "https://x.com/example/status/9990001",
          published_at: "2026-07-24T09:50:00.000Z",
          first_seen_at: "2026-07-24T09:50:00.000Z",
          fetched_at: "2026-07-24T09:50:00.000Z",
          author: { identity_id: "u1", display_handle: "@u1" },
          content: { media_type: "text/plain", text: "Codex MCP hangs on tool return" },
        },
      }],
      normalized_signal: [{
        record_type: "normalized_signal",
        record_id: "sig_disabled_impact",
        revision: 1,
        created_at: "2026-07-24T09:50:00.000Z",
        producer: { name: "rule-claim-extractor", version: extractor.model_version },
        data: {
          available_at: "2026-07-24T09:50:00.000Z",
          observation_refs: [{ record_id: "obs_disabled_impact", revision: 1 }],
          claim: {
            event_type: "experience_issue",
            phase: "started",
            scope: { vendor: "openai", product: "codex", population: "affected_users" },
            impact: {
              category: "tool_execution",
              severity: "high",
              lifecycle: "active",
              affected_scope: "platform",
              affected_surfaces: ["cli"],
              workaround: "none",
              evidence_basis: "first_party_report",
            },
            competitive_context: null,
          },
          provenance: {
            source_role: "community",
            source_identity_id: "u1",
            derivation: "primary_statement",
            independence_group_id: "ind_disabled_impact",
            feature_eligible: false,
          },
          extraction: {
            model: extractor.model,
            model_version: extractor.model_version,
            prompt_version: extractor.prompt_version,
            semantic_policy_hash: extractor.semantic_policy_hash,
            relevance: {
              policy_version: extractor.topic_relevance_policy_version,
              decision: "relevant",
              reason_code: "target_operational_claim",
            },
          },
        },
      }],
    },
  });
  const evidence = await serveProjectedEvidence(t, { store, appConfig, savedPrediction });
  assert.deepEqual(evidence.impact_episodes, []);
  assert.deepEqual(evidence.impact_tracking, {
    enabled: false,
    policy_version: "impact-episode-policy/1",
    contract_hash: hashLabel(impactEpisodeContract(appConfig)),
    latest_episode_as_of: null,
    episode_count: 0,
  });
});

test("recent evidence sorts reprocessed exact sources by publication time before slicing", async (t) => {
  const appConfig = config();
  const savedPrediction = prediction({ appConfig });
  const availableAt = "2026-07-25T09:58:00.000Z";
  const exactObservations = Array.from({ length: 7 }, (_, index) => observation(
    `obs_exact_${index + 1}`,
    1,
    `Exact Codex source ${index + 1}.`,
    `2026-07-${String(index + 1).padStart(2, "0")}T12:00:00.000Z`,
  ));
  const store = new MemoryStore({
    records: {
      raw_observation: exactObservations,
      normalized_signal: exactObservations.map((item, index) => signal({
        id: `sig_exact_${index + 1}`,
        observationRef: { record_id: item.record_id, revision: 1 },
        availableAt,
        role: "product_lead",
        derivation: "primary_statement",
        identity: "person_tibo_sottiaux",
        group: `ind_exact_${index + 1}`,
        runConfig: appConfig,
      })),
    },
  });
  const evidence = await serveProjectedEvidence(t, { store, appConfig, savedPrediction });
  assert.deepEqual(
    evidence.core.map((item) => item.signal_ref.record_id),
    [
      "sig_exact_7",
      "sig_exact_6",
      "sig_exact_5",
      "sig_exact_4",
      "sig_exact_3",
      "sig_exact_2",
    ],
  );
  assert.deepEqual(
    evidence.core.map((item) => item.source.published_at),
    [...evidence.core.map((item) => item.source.published_at)].sort().reverse(),
  );
});

test("recent evidence derives a stable X publication time when a summary timestamp varies", async (t) => {
  const appConfig = config();
  const savedPrediction = prediction({ appConfig });
  const statusId = "2075657265508647008";
  const summary = observation(
    "obs_summary_without_time",
    1,
    "Community summary about a Codex release.",
    "2026-07-25T09:30:00.000Z",
  );
  summary.data.canonical_url = `https://x.com/example/status/${statusId}`;
  summary.data.published_at = "2026-07-25T00:00:00.000Z";
  const store = new MemoryStore({
    records: {
      raw_observation: [summary],
      normalized_signal: [signal({
        id: "sig_summary_without_time",
        observationRef: { record_id: summary.record_id, revision: 1 },
        availableAt: summary.created_at,
        role: "aggregator",
        derivation: "summarizes",
        group: "ind_summary_without_time",
        runConfig: appConfig,
      })],
    },
  });
  const evidence = await serveProjectedEvidence(t, { store, appConfig, savedPrediction });
  assert.equal("community" in evidence, false);
  assert.equal(evidence.other_context.length, 1);
  assert.equal(
    evidence.other_context[0].source.published_at,
    "2026-07-10T19:03:50.601Z",
  );
  assert.equal(
    evidence.other_context[0].available_at,
    "2026-07-25T09:30:00.000Z",
  );
});

test("a fresh compatible provisional active model is served provisionally without claiming publication readiness", async (t) => {
  const appConfig = config({
    runtime: {
      forecast_fresh_age_hours: 1.5,
      forecast_stale_age_hours: 3,
      scheduler_interval_minutes: 10,
      provisional_bootstrap: {
        enabled: true,
        minimum_outcomes: 3,
      },
    },
  });
  const fixture = portableModelFixture(appConfig, {
    validationStatus: "provisional",
  });
  const now = new Date("2026-07-25T10:10:00.000Z");
  const providerStates = {
    x: { last_success_at: "2026-07-25T09:55:00.000Z", last_error: null },
  };
  const collectorRuntime = {
    last_success_at: "2026-07-25T10:06:00.000Z",
    last_status: "completed",
    last_error: null,
  };
  const store = new MemoryStore({
    records: {
      raw_observation: [observation(
        "obs_provisional",
        1,
        "Exact X source",
        "2026-07-25T09:30:00.000Z",
      )],
    },
    states: {
      "x-provider": providerStates.x,
      "collector-runtime": collectorRuntime,
    },
    models: {
      "active-model": fixture.model,
    },
    published: {
      "serving-snapshot": makeServingSnapshot(appConfig, {
        materializedAt: now.toISOString(),
        savedPrediction: fixture.forecast,
        providerStates,
        collectorRuntime,
      }),
    },
  });
  const readiness = await getReadiness(store, appConfig, { now });
  assert.equal(readiness.forecast_available, true);
  assert.equal(readiness.serving_ready, true);
  assert.equal(readiness.serving_stage, "provisional");
  assert.deepEqual(readiness.serving_blockers, []);
  assert.equal(readiness.publication_ready, false);
  assert.ok(readiness.publication_blockers.includes("forecast_not_validated"));
  assert.equal(readiness.prediction_integrity.valid, true);
  assert.equal(
    readiness.prediction_integrity.checked_model_version,
    fixture.model.model_version,
  );

  const snapshot = makeServingSnapshot(appConfig, {
    materializedAt: now.toISOString(),
    savedPrediction: fixture.forecast,
    readiness,
    providerStates,
    collectorRuntime,
  });
  const { base } = await serverForSnapshot(t, snapshot, appConfig, now);
  const [forecastResponse, healthResponse] = await Promise.all([
    fetch(`${base}/api/forecast/current`),
    fetch(`${base}/api/health`),
  ]);
  assert.equal(forecastResponse.status, 200);
  const forecast = await forecastResponse.json();
  assert.equal(forecast.serving.status, "provisional");
  assert.equal(forecast.serving.ready, true);
  assert.equal(forecast.serving.stage, "provisional");
  assert.equal(forecast.serving.publication_ready, false);
  assert.equal(forecast.data.model.validation_status, "provisional");

  assert.equal(healthResponse.status, 200);
  const health = await healthResponse.json();
  assert.equal(health.status, "degraded");
  assert.equal(health.serving_ready, true);
  assert.equal(health.serving_stage, "provisional");
  assert.equal(health.publication_ready, false);
});

test("stale forecasts are explicit and cannot make health or publication readiness green", async (t) => {
  const appConfig = config();
  const fixture = portableModelFixture(appConfig, {
    validationStatus: "validated",
    issuedAt: "2026-07-25T05:05:00.000Z",
    cutoff: "2026-07-25T05:00:00.000Z",
  });
  const now = new Date("2026-07-25T10:10:00.000Z");
  const providerStates = {
    x: { last_success_at: "2026-07-25T09:55:00.000Z", last_error: null },
  };
  const collectorRuntime = {
    last_success_at: "2026-07-25T09:56:00.000Z",
    last_status: "completed",
    last_error: null,
  };
  const store = new MemoryStore({
    records: {
      raw_observation: [observation(
        "obs_x",
        1,
        "Exact X source",
        "2026-07-25T09:30:00.000Z",
      )],
    },
    states: {
      "x-provider": providerStates.x,
      "collector-runtime": collectorRuntime,
    },
    models: { "active-model": fixture.model },
    published: {
      "serving-snapshot": makeServingSnapshot(appConfig, {
        materializedAt: "2026-07-25T10:05:00.000Z",
        savedPrediction: fixture.forecast,
        providerStates,
        collectorRuntime,
      }),
    },
  });
  const readiness = await getReadiness(store, appConfig, { now });
  assert.equal(readiness.current_forecast.status, "stale");
  assert.equal(readiness.current_forecast.effective_stale, true);
  assert.equal(readiness.provider_freshness.groups.exact.status, "fresh");
  assert.equal(readiness.publication_ready, false);
  assert.ok(readiness.publication_blockers.includes("forecast_stale"));

  const snapshot = makeServingSnapshot(appConfig, {
    materializedAt: "2026-07-25T10:05:00.000Z",
    savedPrediction: fixture.forecast,
    readiness,
    providerStates,
    collectorRuntime,
  });
  const { base } = await serverForSnapshot(t, snapshot, appConfig, now);
  const [forecastResponse, healthResponse] = await Promise.all([
    fetch(`${base}/api/forecast/current`),
    fetch(`${base}/api/health`),
  ]);
  assert.equal(forecastResponse.status, 503);
  const forecast = await forecastResponse.json();
  assert.equal(forecast.serving.status, "stale");
  assert.equal(forecast.data, undefined);
  assert.deepEqual(forecast.saved_prediction_ref, {
    record_id: fixture.forecast.record_id,
    revision: fixture.forecast.revision,
    issued_at: fixture.forecast.data.issued_at,
    knowledge_cutoff: fixture.forecast.data.knowledge_cutoff,
  });
  assert.equal(healthResponse.status, 503);
  const health = await healthResponse.json();
  assert.equal(health.status, "stale");
  assert.equal(health.effective_stale, true);
  assert.equal(health.publication_ready, false);
});

test("coverage stability observation is a machine-readable wait, not a pipeline error", async (t) => {
  const providerWaiting = {
    schema_version: "coverage-waiting/1",
    status: "observing",
    reason_code: "coverage_stability_observation_pending",
    provider_id: "authority_ledger",
    candidate_count: 180,
    earliest_first_observed_at: "2026-07-25T20:00:00.000Z",
    earliest_recheck_at: "2026-07-26T02:00:00.000Z",
    observed_at: "2026-07-25T20:00:00.000Z",
  };
  const appConfig = config({
    providers: {
      authority_adapter: {
        enabled: true,
        provider_name: "authority_ledger",
        freshness_max_age_hours: 2,
        confirmation_identities: [],
        context_identities: [],
        context_queries: [],
      },
    },
    model: {
      ...config().model,
      outcome_coverage_providers: ["authority_ledger"],
    },
  });
  const providerStates = {
    authority_adapter: {
      provider: "authority_ledger",
      last_success_at: "2026-07-25T20:00:00.000Z",
      last_error: null,
      coverage_waiting: providerWaiting,
    },
  };
  const collectorRuntime = {
    last_success_at: "2026-07-25T20:00:00.000Z",
    last_status: "waiting_for_coverage",
    last_error: null,
  };
  const store = new MemoryStore({
    states: {
      "authority-adapter-provider": providerStates.authority_adapter,
      "collector-runtime": collectorRuntime,
    },
  });
  const now = new Date("2026-07-25T21:00:00.000Z");
  const readiness = await getReadiness(store, appConfig, { now });
  assert.equal(readiness.pipeline_status, "waiting_for_coverage");
  assert.equal(readiness.outcome_coverage.status, "waiting_for_stability");
  assert.equal(readiness.coverage_waiting.candidate_count, 180);
  assert.equal(
    readiness.coverage_waiting.earliest_first_observed_at,
    "2026-07-25T20:00:00.000Z",
  );
  assert.equal(
    readiness.coverage_waiting.earliest_recheck_at,
    "2026-07-26T02:00:00.000Z",
  );
  assert.equal(readiness.coverage_waiting.recheck_due, false);
  assert.equal(readiness.publication_ready, false);
  assert.ok(readiness.publication_blockers.includes("negative_label_coverage_pending"));
  assert.ok(!readiness.publication_blockers.includes("negative_label_coverage_missing"));
  assert.ok(!readiness.publication_blockers.includes("pipeline_error"));

  const snapshot = makeServingSnapshot(appConfig, {
    materializedAt: now.toISOString(),
    savedPrediction: null,
    readiness,
    providerStates,
    collectorRuntime,
  });
  const { base } = await serverForSnapshot(t, snapshot, appConfig, now);
  const [healthResponse, forecastResponse] = await Promise.all([
    fetch(`${base}/api/health`),
    fetch(`${base}/api/forecast/current`),
  ]);
  assert.equal(healthResponse.status, 503);
  const health = await healthResponse.json();
  assert.equal(health.status, "waiting");
  assert.equal(health.pipeline_status, "waiting_for_coverage");
  assert.equal(health.pipeline_last_error, null);
  assert.equal(health.coverage_waiting.candidate_count, 180);
  assert.equal(forecastResponse.status, 503);
  const forecast = await forecastResponse.json();
  assert.equal(forecast.pipeline_status, "waiting_for_coverage");
  assert.equal(forecast.coverage_waiting.candidate_count, 180);
});

test("a corrupt active model is reported as incompatible instead of crashing collector or health", async (t) => {
  const dir = await fs.mkdtemp(path.join(os.tmpdir(), "reset-corrupt-model-"));
  t.after(() => fs.rm(dir, { recursive: true, force: true }));
  const store = await new SqliteStore(dir).init();
  const appConfig = config();
  const fixture = portableModelFixture(appConfig, { validationStatus: "validated" });
  const tampered = { ...fixture.model, model_version: "tampered/version" };
  await fs.writeFile(
    store.activeModelPath(),
    `${JSON.stringify(tampered)}\n`,
    "utf8",
  );

  const now = new Date("2026-07-25T10:10:00.000Z");
  const round = await collectAndProject(store, appConfig, {
    now,
    collect: false,
    process: false,
    projectNotifications: false,
  });
  assert.equal(round.status, "no_active_model");

  const publishedReader = createPublishedReader(dir);
  const server = http.createServer(createRequestHandler({
    publishedReader,
    config: appConfig,
    now: () => now,
  }));
  await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
  t.after(() => new Promise((resolve) => server.close(resolve)));
  const base = `http://127.0.0.1:${server.address().port}`;

  const [readinessResponse, healthResponse] = await Promise.all([
    fetch(`${base}/api/readiness`),
    fetch(`${base}/api/health`),
  ]);
  assert.equal(readinessResponse.status, 200);
  const readiness = await readinessResponse.json();
  assert.equal(readiness.model.compatibility.compatible, false);
  assert.match(readiness.model.compatibility.reason, /hash does not match/i);
  assert.equal(healthResponse.status, 503);
  assert.notEqual((await healthResponse.json()).error, "internal_error");
});

test("offline evaluation compatibility verifies contract, model binding, and event views", async (t) => {
  const appConfig = config();
  const fixture = portableModelFixture(appConfig, { validationStatus: "validated" });
  const outcomeV1 = {
    record_id: "out_test",
    revision: 1,
    data: {
      status: "confirmed",
      occurred_time_range: {
        start: "2026-07-20T10:00:00.000Z",
        end: "2026-07-20T11:00:00.000Z",
        precision: "hour",
      },
      known_at: "2026-07-20T11:05:00.000Z",
      label_grade: "gold",
      verification: [{
        observation_ref: { record_id: "obs_source", revision: 1 },
      }],
    },
  };
  const evalSummary = {
    schema_version: OFFLINE_EVALUATION_SUMMARY_SCHEMA_VERSION,
    evaluation_version: "offline-walk-forward/0.8.0",
    mode: "walk_forward",
    evidence_mode: "historical_walk_forward",
    validation_status: "validated",
    evaluated_at: "2026-07-25T10:00:00.000Z",
    evaluation_cutoff: "2026-07-25T10:00:00.000Z",
    model: {
      model_version: fixture.model.model_version,
      artifact_hash: fixture.model.artifact_hash,
      architecture: fixture.model.architecture,
      compute_backend: fixture.model.compute_backend,
      feature_schema_version: fixture.model.feature_schema_version,
      model_contract_hash: fixture.model.model_contract_hash,
    },
    metrics: {
      evaluated_windows: 2,
      evaluated_events: 1,
      brier_score: 0.05,
      baseline_brier_score: 0.25,
      brier_skill: 0.8,
      event_window_recall: 1,
      expected_calibration_error: 0.02,
    },
    gate: {
      passed: false,
      minimum_live_evaluation_windows: 168,
      minimum_live_evaluation_events: 3,
    },
    events: [{
      fold_origin: "2026-07-20T00:00:00.000Z",
      outcome_ref: { record_id: "out_test", revision: 1 },
      hit: true,
      settlement: "hit",
      useful_lead_hours: 2,
      maximum_prior_probability: 0.95,
      highest_prior_rank: 1,
      alert_rank_cutoff: 1,
      forecast_issued_at: "2026-07-20T08:00:00.000Z",
      ranked_window: {
        start: "2026-07-20T08:00:00.000Z",
        end: "2026-07-20T12:00:00.000Z",
        probability: 0.95,
      },
      occurred_time_range: outcomeV1.data.occurred_time_range,
      model_version: fixture.model.model_version,
    }],
  };

  assert.equal(
    assessOfflineEvaluationCompatibility(evalSummary, appConfig, fixture.model).compatible,
    true,
  );
  assert.ok(
    assessOfflineEvaluationCompatibility(
      { ...evalSummary, schema_version: "offline-evaluation-summary/999" },
      appConfig,
      fixture.model,
    ).reasons.includes("evaluation_schema_version_unsupported"),
  );
  assert.ok(
    assessOfflineEvaluationCompatibility(
      { ...evalSummary, model: { ...evalSummary.model, artifact_hash: "0".repeat(64) } },
      appConfig,
      fixture.model,
    ).reasons.includes("active_model_artifact_mismatch"),
  );

  const evaluationResult = buildEvaluationResultView(
    evalSummary,
    appConfig,
    fixture.model,
  );
  const evaluationEventViews = buildEvaluationEventViewsFromRecords({
    outcomes: [outcomeV1],
    observations: [
      observation("obs_source", 1, "original revision", "2026-07-20T11:00:00.000Z"),
      observation("obs_source", 2, "corrected revision", "2026-07-21T11:00:00.000Z"),
    ],
    signals: [],
    config: appConfig,
    evaluationResult,
  });
  const snapshot = makeServingSnapshot(appConfig, {
    materializedAt: "2026-07-25T10:10:00.000Z",
    savedPrediction: fixture.forecast,
    evaluationResult,
    evaluationEventViews,
  });
  const { base } = await serverForSnapshot(t, snapshot, appConfig, "2026-07-25T10:10:00.000Z");
  const [summaryResponse, eventsResponse] = await Promise.all([
    fetch(`${base}/api/evaluation/summary`),
    fetch(`${base}/api/evaluation/events`),
  ]);
  const summary = await summaryResponse.json();
  assert.equal(summaryResponse.status, 200, JSON.stringify(summary));
  assert.equal(summary.compatibility.compatible, true);
  const events = await eventsResponse.json();
  const scoredRevision = events.events.find((event) =>
    event.outcome_ref.record_id === "out_test" && event.outcome_ref.revision === 1,
  );
  assert.equal(scoredRevision.source.text, "original revision");
  assert.equal(scoredRevision.evaluation.outcome_ref.revision, 1);

  // Invalidated offline summary returns 503 evaluation_invalidated
  const invalidatedResult = buildEvaluationResultView(
    { ...evalSummary, schema_version: "offline-evaluation-summary/999" },
    appConfig,
    fixture.model,
  );
  const { base: invalidBase } = await serverForSnapshot(
    t,
    makeServingSnapshot(appConfig, {
      materializedAt: "2026-07-25T10:10:00.000Z",
      savedPrediction: fixture.forecast,
      evaluationResult: invalidatedResult,
    }),
    appConfig,
    "2026-07-25T10:10:00.000Z",
  );
  const invalidatedResponse = await fetch(`${invalidBase}/api/evaluation/summary`);
  assert.equal(invalidatedResponse.status, 503);
  const invalidated = await invalidatedResponse.json();
  assert.equal(invalidated.error, "evaluation_invalidated");
  assert.ok(invalidated.invalidated[0].reasons.includes("evaluation_schema_version_unsupported"));
});
