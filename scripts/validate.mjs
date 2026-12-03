#!/usr/bin/env node

import fs from "node:fs";
import path from "node:path";
import process from "node:process";
import { fileURLToPath } from "node:url";
import { extractorContract } from "../src/core/extractor-contract.mjs";
import { FEATURE_NAMES } from "../src/model/features.mjs";
import { MODEL_VERSION_PREFIX } from "../src/model/model-version.mjs";
import {
  FORECAST_PRODUCER_NAME,
  FORECAST_PRODUCER_VERSION,
} from "../src/core/prediction-contract.mjs";
import { assertCanonicalRecord } from "../src/core/validate-record.mjs";
import { publicationDeliveryKey } from "../src/notifications/ledger.mjs";
import { rawObservationFromItem } from "../src/providers/raw.mjs";
import { extractSignal } from "../src/pipeline/extract.mjs";
import { buildRecentEvidenceProjection } from "../src/pipeline/collect-and-project.mjs";

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const schemaPath = path.join(root, "schemas", "reset-intel.schema.json");
const providerSchemaPath = path.join(root, "schemas", "provider-config.schema.json");
const publicationSchemaPath = path.join(
  root,
  "schemas",
  "publication-event.schema.json",
);
const trainingBundleSchemaPath = path.join(
  root,
  "schemas",
  "training-bundle.schema.json",
);
const modelBundleSchemaPath = path.join(
  root,
  "schemas",
  "model-bundle.schema.json",
);
const publicationExamplePath = path.join(
  root,
  "examples",
  "publication-event.json",
);
const examplesDir = path.join(root, "examples");

function fail(message) {
  throw new Error(message);
}

function readJson(filePath) {
  try {
    return JSON.parse(fs.readFileSync(filePath, "utf8"));
  } catch (error) {
    fail(`${path.relative(root, filePath)} is not valid JSON: ${error.message}`);
  }
}

function isUtc(value) {
  return typeof value === "string" && value.endsWith("Z") && !Number.isNaN(Date.parse(value));
}

function assertProbability(value, label) {
  if (typeof value !== "number" || value < 0 || value > 1) {
    fail(`${label} must be a probability, got ${JSON.stringify(value)}`);
  }
}

function validateRecordRef(reference, label) {
  if (
    !reference ||
    typeof reference.record_id !== "string" ||
    reference.record_id.length === 0 ||
    !Number.isInteger(reference.revision) ||
    reference.revision < 1
  ) {
    fail(`${label}: invalid exact record reference`);
  }
}

function validatePublicationEvent(event, fileName) {
  const eventContract = new Map([
    ["forecast.authority_window.opened.v1", {
      topic: "authority",
      refs: ["prediction_ref", "signal_ref"],
      supersedes: false,
    }],
    ["forecast.reset_watch.opened.v1", {
      topic: "experimental_probability",
      refs: ["prediction_ref"],
      supersedes: false,
    }],
    ["forecast.reset_watch.closed.v1", {
      topic: "experimental_probability",
      refs: ["prediction_ref"],
      supersedes: true,
    }],
    ["outcome.reset_confirmed.v1", {
      topic: "outcome",
      refs: ["outcome_ref", "verification_ref"],
      supersedes: false,
    }],
    ["outcome.reset_corrected.v1", {
      topic: "outcome",
      refs: ["outcome_ref", "verification_ref"],
      supersedes: true,
    }],
    ["outcome.reset_retracted.v1", {
      topic: "outcome",
      refs: ["outcome_ref"],
      supersedes: true,
    }],
    ["outcome.verification_withdrawn.v1", {
      topic: "outcome",
      refs: ["outcome_ref"],
      supersedes: true,
    }],
  ]).get(event.event_type);
  if (
    event.schema_version !== "publication-event/1" ||
    Object.hasOwn(event, "record_type") ||
    !/^pub_[a-f0-9]{64}$/.test(event.event_id ?? "") ||
    !/^delivery_[a-f0-9]{64}$/.test(event.delivery_key ?? "") ||
    event.delivery_key !== publicationDeliveryKey(event) ||
    !eventContract ||
    !Number.isSafeInteger(event.sequence) ||
    event.sequence < 1 ||
    event.revision !== 1 ||
    event.supersedes !== null ||
    !isUtc(event.emitted_at) ||
    !isUtc(event.expires_at) ||
    Date.parse(event.expires_at) <= Date.parse(event.emitted_at)
  ) {
    fail(`${fileName}: invalid non-canonical publication envelope`);
  }
  if (event.topic !== eventContract.topic) {
    fail(`${fileName}: event type and publication topic are inconsistent`);
  }
  const hasSupersededEvent = /^pub_[a-f0-9]{64}$/.test(
    event.supersedes_event_id ?? "",
  );
  if (
    hasSupersededEvent !== eventContract.supersedes ||
    (!eventContract.supersedes && event.supersedes_event_id !== null)
  ) {
    fail(`${fileName}: invalid publication correction link`);
  }
  const experimental = event.topic === "experimental_probability";
  if (
    event.experimental !== experimental ||
    event.report?.default_delivery !== !experimental
  ) {
    fail(`${fileName}: topic delivery class is inconsistent`);
  }
  if (
    !["publication-policy/1", "publication-policy/2"].includes(
      event.policy?.version,
    ) ||
    !/^sha256:[a-f0-9]{64}$/.test(event.policy?.hash ?? "")
  ) {
    fail(`${fileName}: publication policy binding is invalid`);
  }
  const references = Object.entries(event.source ?? {})
    .filter(([, reference]) => reference !== null);
  if (references.length === 0) {
    fail(`${fileName}: publication source requires an exact canonical reference`);
  }
  for (const [name, reference] of references) {
    validateRecordRef(reference, `${fileName}: source.${name}`);
  }
  for (const name of eventContract.refs) {
    validateRecordRef(event.source?.[name], `${fileName}: source.${name}`);
  }
  if (
    typeof event.notification?.title !== "string" ||
    typeof event.notification?.body !== "string" ||
    typeof event.notification?.url !== "string" ||
    typeof event.notification?.tag !== "string" ||
    event.title !== event.notification.title ||
    event.summary !== event.notification.body ||
    event.url !== event.notification.url
  ) {
    fail(`${fileName}: notification projection is incomplete or inconsistent`);
  }
}

const schema = readJson(schemaPath);
if (schema.$schema !== "https://json-schema.org/draft/2020-12/schema") {
  fail("schemas/reset-intel.schema.json must declare JSON Schema draft 2020-12");
}
if (
  !schema.$defs?.envelope ||
  !schema.$defs?.prediction ||
  !schema.$defs?.impactEpisode ||
  !schema.$defs?.impactClassification ||
  !schema.$defs?.prediction?.properties?.feature_summary
) {
  fail("schemas/reset-intel.schema.json is missing core definitions");
}
if (schema.$defs.envelope.properties?.record_type?.enum?.includes("impact_episode")) {
  fail("schemas/reset-intel.schema.json must not include impact_episode as a canonical record type");
}
const providerSchema = readJson(providerSchemaPath);
const publicationSchema = readJson(publicationSchemaPath);
const trainingBundleSchema = readJson(trainingBundleSchemaPath);
const modelBundleSchema = readJson(modelBundleSchemaPath);

if (
  trainingBundleSchema.$schema !== "https://json-schema.org/draft/2020-12/schema" ||
  trainingBundleSchema.$id !== "training-bundle.schema.json" ||
  trainingBundleSchema.properties?.schema_version?.const !== "training-bundle/1" ||
  !trainingBundleSchema.$defs?.trainDataset ||
  !trainingBundleSchema.$defs?.walkForwardFolds
) {
  fail("schemas/training-bundle.schema.json is missing the training-bundle/1 contract");
}
if (
  modelBundleSchema.$schema !== "https://json-schema.org/draft/2020-12/schema" ||
  modelBundleSchema.$id !== "model-bundle.schema.json" ||
  modelBundleSchema.properties?.schema_version?.const !== "model-bundle/1" ||
  !modelBundleSchema.$defs?.portableModel ||
  !modelBundleSchema.$defs?.evaluationSummary ||
  !modelBundleSchema.$defs?.calibrationProfiles
) {
  fail("schemas/model-bundle.schema.json is missing the model-bundle/1 contract");
}
if (
  publicationSchema.$schema !==
    "https://json-schema.org/draft/2020-12/schema" ||
  publicationSchema.$id !== "publication-event.schema.json" ||
  publicationSchema.properties?.schema_version?.const !==
    "publication-event/1" ||
  publicationSchema.properties?.topic?.enum?.length !== 3 ||
  !publicationSchema.$defs?.recordRef
) {
  fail("schemas/publication-event.schema.json is missing the publication contract");
}
if (
  providerSchema.$schema !== "https://json-schema.org/draft/2020-12/schema" ||
  !providerSchema.$defs?.xOutcomeExhaustivenessContract ||
  !providerSchema.$defs?.xOutcomeExhaustivenessAttestation ||
  !providerSchema.$defs?.historicalDailyLedgerAttestation ||
  !providerSchema.$defs?.outcomeDefinition ||
  !providerSchema.$defs?.liveEvidencePolicy ||
  !providerSchema.$defs?.extractorPolicy ||
  !providerSchema.$defs?.semanticAssistancePolicy ||
  !providerSchema.$defs?.resetReviewPolicy ||
  !providerSchema.$defs?.impactTrackingPolicy ||
  !providerSchema.$defs?.authorityTimingPolicy
) {
  fail("schemas/provider-config.schema.json is missing an outcome coverage contract");
}
if (
  !providerSchema.properties?.providers?.properties?.rsshub_x_timeline ||
  providerSchema.properties.providers.properties.rsshub_x_timeline
    .properties?.include_replies?.const !== true ||
  !schema.$defs?.normalizedSignal?.properties?.provenance?.properties
    ?.derivation?.enum?.includes("reply") ||
  !schema.$defs?.eventCandidate?.properties?.evidence?.items?.properties
    ?.provenance_relation?.enum?.includes("reply") ||
  !schema.$defs?.normalizedSignal?.properties?.claim?.properties?.event_type?.enum
    ?.includes("experience_issue") ||
  !schema.$defs.normalizedSignal.properties.claim.properties.event_type.enum
    .includes("experience_recovery") ||
  !schema.$defs.normalizedSignal.properties.claim.properties.event_type.enum
    .includes("competitor_model_release") ||
  !schema.$defs.impactClassification.properties.category.enum
    .includes("security_privacy") ||
  !schema.$defs.impactClassification.properties.category.enum
    .includes("data_integrity") ||
  !schema.$defs.impactClassification.properties.category.enum
    .includes("compatibility") ||
  schema.$defs.impactEpisode.properties.policy_version?.const !==
    "impact-episode-policy/1" ||
  !schema.$defs.prediction.properties.authority_conditioning.properties
    ?.policy_version?.enum?.includes(
      "authority-timing-first-event-mixture/2",
    ) ||
  schema.$defs.prediction.properties.authority_conditioning.properties
    ?.within_window_mass_basis?.const !==
      "tempered_baseline_first_event_mass" ||
  providerSchema.$defs?.impactTrackingPolicy?.properties?.version?.const !==
    "impact-episode-policy/1" ||
  providerSchema.$defs?.authorityTimingPolicy?.properties?.version?.const !==
    "authority-timing-first-event-mixture/2" ||
  providerSchema.$defs?.authorityTimingPolicy?.properties
    ?.within_window_mass_basis?.const !==
      "tempered_baseline_first_event_mass" ||
  providerSchema.$defs?.postOutcomeRefractoryPolicy?.properties?.version
    ?.const !==
      "post-outcome-refractory-piecewise-hazard-multiplier/1" ||
  providerSchema.$defs?.evidenceCarryoverPolicy?.properties?.version?.const !==
    "post-outcome-evidence-carryover/1" ||
  providerSchema.$defs?.featureSupportPolicy?.properties?.version?.const !==
    "feature-support-gate/1" ||
  providerSchema.$defs?.liveForecastPromotionGuardPolicy?.properties?.version
    ?.const !== "live-forecast-promotion-guard/2"
) {
  fail("schemas are missing the RSSHub or experience/competition contracts");
}

const defaultConfig = readJson(path.join(root, "config", "default.json"));
const defaultExtractor = extractorContract(defaultConfig);
if (
  defaultConfig.config_version !== "provider-config/0.3.9" ||
  defaultConfig.taxonomy_version !== "reset-taxonomy/0.3.1" ||
  defaultConfig.feature_schema_version !== "reset-features/0.3.1" ||
  defaultConfig.deduplication_version !== "reset-dedup/0.2.3" ||
  defaultExtractor.model_version !== "0.3.7" ||
  defaultExtractor.prompt_version !== "reset-extract/rules-0.3.7" ||
  defaultExtractor.topic_relevance_policy_version !== "reset-topic-relevance/6" ||
  !Array.isArray(defaultConfig.extractor?.authority_reply_identity_ids) ||
  defaultConfig.extractor.authority_reply_identity_ids.length !== 0 ||
  defaultConfig.extractor?.semantic_assistance?.policy_version !==
    "semantic-timing-assistance/1" ||
  defaultConfig.extractor.semantic_assistance.enabled !== false ||
  defaultConfig.extractor?.reset_review?.policy_version !==
    "authority-reset-review/2" ||
  defaultConfig.extractor.reset_review.window_hours !== 36 ||
  defaultConfig.extractor.reset_review.transient_retry_minutes !== 10 ||
  defaultConfig.extractor.reset_review.maximum_posts !== 32 ||
  defaultConfig.model?.standardized_feature_clip !== 3 ||
  defaultConfig.model?.authority_timing?.version !==
    "authority-timing-first-event-mixture/2" ||
  defaultConfig.model?.authority_timing?.within_window_mass_basis !==
    "tempered_baseline_first_event_mass" ||
  defaultConfig.model?.authority_timing?.within_window_baseline_power !== 0.5 ||
  defaultConfig.model?.evidence_carryover?.version !==
    "post-outcome-evidence-carryover/1" ||
  defaultConfig.model?.feature_support?.version !==
    "feature-support-gate/1" ||
  defaultConfig.model?.live_forecast_promotion_guard?.version !==
    "live-forecast-promotion-guard/2"
) {
  fail("config/default.json version contracts are stale");
}
if (Object.hasOwn(defaultConfig.runtime ?? {}, "lite_mode")) {
  fail("config/default.json must not retain removed lite_mode setting");
}
if (
  defaultConfig.runtime?.scheduler_interval_minutes !== 10 ||
  defaultConfig.runtime?.publication?.forecast_input_retention !== 2016
) {
  fail("config/default.json runtime cadence or forecast_input_retention is stale");
}
if (
  FEATURE_NAMES.length !== 14 ||
  !FEATURE_NAMES.includes("competitor_model_release_decay") ||
  FEATURE_NAMES.some((name) =>
    ["community_momentum", "community_disagreement"].includes(name)
  )
) {
  fail("model features must exclude community resonance and retain competitor release context");
}

const publicationExample = readJson(publicationExamplePath);
validatePublicationEvent(publicationExample, "publication-event.json");

const exampleFiles = fs.readdirSync(examplesDir)
  .filter((name) => name.endsWith(".json") && name !== "publication-event.json")
  .sort();
if (exampleFiles.length === 0) fail("No JSON examples found");

for (const fileName of exampleFiles) {
  const record = readJson(path.join(examplesDir, fileName));
  try {
    assertCanonicalRecord(record);
  } catch (error) {
    fail(`${fileName}: ${error.message}`);
  }
  if (record.record_type === "normalized_signal") {
    if (
      record.producer.name !== "rule-claim-extractor" ||
      record.producer.version !== defaultExtractor.model_version ||
      record.data.taxonomy_version !== defaultConfig.taxonomy_version ||
      record.data.extraction?.model !== defaultExtractor.model ||
      record.data.extraction?.model_version !== defaultExtractor.model_version ||
      record.data.extraction?.prompt_version !== defaultExtractor.prompt_version ||
      record.data.extraction?.semantic_policy_hash !== defaultExtractor.semantic_policy_hash ||
      record.data.extraction?.relevance?.policy_version !== defaultExtractor.topic_relevance_policy_version
    ) {
      fail(`${fileName}: normalized signal extractor contract is stale`);
    }
    if (
      !Object.hasOwn(record.data.claim ?? {}, "impact") ||
      !Object.hasOwn(record.data.claim ?? {}, "competitive_context")
    ) {
      fail(`${fileName}: normalized signal must demonstrate semantic context fields`);
    }
  }
  if (record.record_type === "event_candidate") {
    for (const [index, evidence] of record.data.evidence.entries()) {
      assertProbability(evidence.link_confidence, `${fileName}: evidence ${index} link confidence`);
    }
  }
  if (record.record_type === "prediction") {
    if (
      record.producer.name !== FORECAST_PRODUCER_NAME ||
      record.producer.version !== FORECAST_PRODUCER_VERSION ||
      record.data.model.family !== "ridge_logistic_discrete_time_hazard" ||
      !record.data.model.version.startsWith(`${MODEL_VERSION_PREFIX}-`) ||
      !/^sha256:[a-f0-9]{64}$/.test(record.data.model.model_contract_hash) ||
      !record.data.feature_summary?.feature_vector_digest
    ) {
      fail(`${fileName}: prediction model, producer version, or inline feature_summary is stale`);
    }
  }
}

function assertExactObjectKeys(value, expectedKeys, label) {
  if (!value || typeof value !== "object" || Array.isArray(value)) {
    fail(`${label} must be a JSON object`);
  }
  const actual = Object.keys(value).sort();
  const expected = [...expectedKeys].sort();
  if (
    actual.length !== expected.length ||
    actual.some((key, idx) => key !== expected[idx])
  ) {
    fail(
      `${label} keys mismatch: expected [${expected.join(", ")}], got [${actual.join(", ")}]`,
    );
  }
}

function validateProjectedImpactEpisode(episode, impactSchema, impactClassSchema, label) {
  assertExactObjectKeys(episode, impactSchema.required, label);
  assertExactObjectKeys(
    episode,
    Object.keys(impactSchema.properties),
    `${label} properties`,
  );
  validateRecordRef(episode.episode_ref, `${label}.episode_ref`);
  if (!impactSchema.properties.state.enum.includes(episode.state)) {
    fail(`${label}.state is invalid: ${episode.state}`);
  }
  if (!impactSchema.properties.trend.enum.includes(episode.trend)) {
    fail(`${label}.trend is invalid: ${episode.trend}`);
  }
  if (!impactSchema.properties.category.enum.includes(episode.category)) {
    fail(`${label}.category is invalid: ${episode.category}`);
  }
  if (!isUtc(episode.as_of)) fail(`${label}.as_of must be UTC`);
  if (episode.policy_version !== impactSchema.properties.policy_version.const) {
    fail(`${label}.policy_version mismatch`);
  }
  if (!/^sha256:[a-f0-9]{64}$/.test(episode.policy_config_hash ?? "")) {
    fail(`${label}.policy_config_hash invalid`);
  }
  if (!impactSchema.properties.update_kind.enum.includes(episode.update_kind)) {
    fail(`${label}.update_kind is invalid: ${episode.update_kind}`);
  }
  assertProbability(episode.current_pressure, `${label}.current_pressure`);
  assertProbability(episode.peak_pressure, `${label}.peak_pressure`);
  const pcSchema = impactSchema.properties.pressure_components;
  assertExactObjectKeys(episode.pressure_components, pcSchema.required, `${label}.pressure_components`);
  for (const field of [
    "severity",
    "affected_scope",
    "lifecycle",
    "persistence",
    "corroboration",
    "freshness",
    "workaround",
  ]) {
    assertProbability(episode.pressure_components[field], `${label}.pressure_components.${field}`);
  }
  if (
    !Number.isInteger(episode.pressure_components.independent_evidence_count) ||
    episode.pressure_components.independent_evidence_count < 1 ||
    typeof episode.pressure_components.active_duration_hours !== "number" ||
    episode.pressure_components.active_duration_hours < 0 ||
    typeof episode.pressure_components.hours_since_last_independent_update !== "number" ||
    episode.pressure_components.hours_since_last_independent_update < 0
  ) {
    fail(`${label}.pressure_components numeric fields invalid`);
  }
  assertExactObjectKeys(
    episode.current_impact,
    impactClassSchema.required,
    `${label}.current_impact`,
  );
  if (!isUtc(episode.first_observed_at) || !isUtc(episode.last_independent_update_at)) {
    fail(`${label} timestamps must be UTC`);
  }
  if (!Array.isArray(episode.evidence) || episode.evidence.length < 1) {
    fail(`${label}.evidence must be a non-empty array`);
  }
  const evItemSchema = impactSchema.properties.evidence.items;
  for (const [idx, item] of episode.evidence.entries()) {
    assertExactObjectKeys(item, evItemSchema.required, `${label}.evidence[${idx}]`);
    validateRecordRef(item.signal_ref, `${label}.evidence[${idx}].signal_ref`);
    if (typeof item.independence_group_id !== "string" || item.independence_group_id.length === 0) {
      fail(`${label}.evidence[${idx}].independence_group_id invalid`);
    }
    if (!evItemSchema.properties.relation.enum.includes(item.relation)) {
      fail(`${label}.evidence[${idx}].relation invalid`);
    }
  }
}

const impactSampleObs = rawObservationFromItem(
  {
    provider_item_id: "2099000000000000001",
    canonical_url: "https://x.com/thsottiaux/status/2099000000000000001",
    published_at: "2026-07-20T12:00:00.000Z",
    author: {
      identity_id: "person_tibo_sottiaux",
      display_handle: "@thsottiaux",
    },
    content: {
      media_type: "text/plain",
      text: "We are investigating an elevated Codex outage affecting multiple users.",
    },
  },
  {
    providerName: "rsshub_x_timeline",
    providerVersion: "0.8.0",
    config: { validate: true },
    firstSeenAt: "2026-07-20T12:02:00.000Z",
    fetchedAt: "2026-07-20T12:02:00.000Z",
  },
);
const impactSampleSignal = extractSignal(impactSampleObs, defaultConfig, {
  createdAt: "2026-07-20T12:02:00.000Z",
  availableAt: "2026-07-20T12:02:00.000Z",
});
if (!impactSampleSignal) {
  fail("Failed to extract synthetic impact signal for impactEpisode projection contract check");
}
const projectedEvidence = await buildRecentEvidenceProjection(null, defaultConfig, {
  at: new Date("2026-07-20T12:30:00.000Z"),
  observations: [impactSampleObs],
  signals: [impactSampleSignal],
});
if (!Array.isArray(projectedEvidence.impact_episodes) || projectedEvidence.impact_episodes.length === 0) {
  fail("buildRecentEvidenceProjection produced zero impact_episodes for contract check");
}
for (const [idx, episode] of projectedEvidence.impact_episodes.entries()) {
  validateProjectedImpactEpisode(
    episode,
    schema.$defs.impactEpisode,
    schema.$defs.impactClassification,
    `projectedEvidence.impact_episodes[${idx}]`,
  );
}

console.log(
  `Validated 5 JSON schemas, ${exampleFiles.length} canonical example records, ` +
  `${projectedEvidence.impact_episodes.length} projected impact episode, and ` +
  "1 non-canonical publication event.",
);
