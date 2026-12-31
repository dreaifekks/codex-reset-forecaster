import assert from "node:assert/strict";
import test from "node:test";
import { createRecord, producer } from "../src/core/records.mjs";
import { extractorContract } from "../src/core/extractor-contract.mjs";
import {
  OUTCOME_ADJUDICATOR_VERSION,
  OUTCOME_LABEL_POLICY_VERSION,
} from "../src/core/outcome-contract.mjs";
import { hashLabel, sha256, stableStringify } from "../src/core/hash.mjs";
import { addHours } from "../src/core/time.mjs";
import {
  FEATURE_NAMES,
  featureVectorAt,
  featuresToArray,
  matchesExpectedExtractor,
} from "../src/model/features.mjs";
import { deriveProbabilitySlots, issueForecast } from "../src/model/forecast.mjs";
import { assertPortableModel, buildPortableRidgeModel } from "../src/model/portable-model.mjs";
import {
  COEFFICIENT_PRIOR_POLICY_VERSION,
  FEATURE_TRANSFORM_VERSION,
  predictHazard,
  trainLogisticHazard,
} from "../src/model/logistic-hazard.mjs";
import {
  assessFoldCoverage,
  causalWindowLabel,
  foldSourceExclusionsAtAnchor,
  fourHourAnchorsWithinFold,
  selectFixedBudgetAlerts,
  summarizeFoldDispositions,
} from "../src/model/evaluation.mjs";
import {
  buildTrainingExamples,
  intervalExposure,
} from "../src/model/training.mjs";
import {
  evaluationArtifactHash,
  evaluationContractHash,
  MODEL_ARTIFACT_VERSION,
  MODEL_VERSION_PREFIX,
  modelContractHash,
  modelVersionFor,
} from "../src/model/contract.mjs";
import { assessPredictionIntegrity } from "../src/model/prediction-integrity.mjs";
import {
  AS_OF_MODE,
  latestObservationsAsOf,
  latestOutcomesAsOf,
  latestSignalsAsOf,
  outcomeAvailableAt,
} from "../src/model/as-of.mjs";
import { selectAuthorityTimingSignalAsOf } from "../src/model/authority-timing.mjs";
import { COVERAGE_AS_OF_MODE } from "../src/model/coverage-as-of.mjs";
import {
  adequateCoverageAssertionsAsOf,
  latestCoverageAssertionsAsOf,
} from "../src/model/coverage-as-of.mjs";
import { outcomeAdjudicationContract } from "../src/pipeline/outcomes.mjs";

const frozenEvaluationBlobs = new Map();
const testCoverageEvidence = {
  method: "test_complete_poll",
  complete: true,
};
const testCoverageEvidenceRef = "blob://test/coverage-evidence.json";
const testCoverageEvidenceHash = hashLabel(testCoverageEvidence);

function testCompletenessEvidence(exhaustedAt) {
  return [{
    ref: testCoverageEvidenceRef,
    sha256: testCoverageEvidenceHash,
    method: testCoverageEvidence.method,
    exhausted_at: exhaustedAt,
  }];
}


function observation(id, {
  publishedAt = "2026-07-25T10:00:00.000Z",
  firstSeenAt = "2026-07-25T10:00:00.000Z",
  availabilityAttestation = null,
  ingestProvider = "fixture",
} = {}) {
  return createRecord({
    recordType: "raw_observation",
    naturalKey: id,
    createdAt: firstSeenAt,
    producer: producer("test", "1"),
    data: {
      ingest_provider: ingestProvider,
      provider_item_id: id,
      canonical_url: `https://example.test/${id}`,
      published_at: publishedAt,
      first_seen_at: firstSeenAt,
      fetched_at: firstSeenAt,
      author: {},
      native_relations: [],
      content: { media_type: "text/plain", text: id, language: "en" },
      availability_attestation: availabilityAttestation,
    },
  });
}

function signal(id, source, {
  availableAt = source.data.first_seen_at,
  role = "product_lead",
  eventType = "quota_reset",
  phase = "completed",
  assertedRange = null,
  vendor = "openai",
  createdAt = availableAt,
  competitiveContext = null,
  derivation = role === "aggregator" ? "summarizes" : "primary_statement",
  independenceGroupId = `ind_${id}`,
} = {}) {
  return createRecord({
    recordType: "normalized_signal",
    naturalKey: id,
    createdAt,
    producer: producer("rule-claim-extractor", "test"),
    data: {
      available_at: availableAt,
      observation_refs: [{ record_id: source.record_id, revision: source.revision }],
      claim: {
        event_type: eventType,
        phase,
        stance: "supports",
        asserted_time_range: assertedRange,
        competitive_context: competitiveContext,
        scope: {
          vendor,
          product: "codex",
          population: "platform",
          plans: ["paid"],
          regions: ["global"],
          quota_bucket: null,
        },
      },
      provenance: {
        source_identity_id: "person_tibo_sottiaux",
        source_role: role,
        independence_group_id: independenceGroupId,
        derivation,
      },
      extraction: {
        model: "rule_claim_extractor",
        model_version: "test",
        prompt_version: "test",
        semantic_policy_hash: extractorContract(modelConfig()).semantic_policy_hash,
      },
    },
  });
}

function outcome(id, source, range, knownAt = range.end, {
  replayAvailableAt = null,
  config = modelConfig(),
  independenceGroupId = `ind_${id}`,
} = {}) {
  return createRecord({
    recordType: "reset_outcome",
    naturalKey: id,
    createdAt: knownAt,
    producer: producer(
      "outcome-adjudicator",
      OUTCOME_ADJUDICATOR_VERSION,
      outcomeAdjudicationContract(config),
    ),
    data: {
      status: "confirmed",
      label_policy_version: OUTCOME_LABEL_POLICY_VERSION,
      event_identity: `evt_${id}`,
      event_type: "quota_reset",
      scope: {
        vendor: "openai",
        product: "codex",
        population: "platform",
        plans: ["paid"],
        regions: ["global"],
        quota_bucket: null,
      },
      occurred_time_range: range,
      known_at: knownAt,
      replay_available_at: replayAvailableAt,
      verification: [{
        kind: "official_confirmation",
        observation_ref: { record_id: source.record_id, revision: source.revision },
        independence_group_id: independenceGroupId,
      }],
      candidate_refs: [{ record_id: `candidate_${id}`, revision: 1 }],
    },
  });
}

function modelConfig(overrides = {}) {
  return {
    config_hash: "sha256:test-config",
    taxonomy_version: "reset-taxonomy/test",
    feature_schema_version: "reset-features/test",
    deduplication_version: "reset-dedup/test",
    timezone_database_version: "tzdata-test",
    extractor: {
      model: "rule_claim_extractor",
      model_version: "test",
      prompt_version: "test",
    },
    target: { vendor: "openai", product: "codex", population: "platform" },
    providers: {
      fixture: {
        confirmation_identities: [{ identity_id: "person_tibo_sottiaux" }],
        context_identities: [],
      },
    },
    model: {
      family: "ridge_logistic_discrete_time_hazard",
      outcome_coverage_providers: ["fixture"],
      lambda: 1,
      learning_rate: 0.08,
      gradient_tolerance: 1e-5,
      objective_tolerance: 1e-10,
      hessian_step: 1e-4,
      standardized_feature_clip: 8,
      max_iterations: 250,
      post_outcome_refractory: {
        version:
          "post-outcome-refractory-piecewise-hazard-multiplier/1",
        enabled: false,
        outcome_selection_basis:
          "latest_eligible_confirmed_outcome_available_at_cutoff",
        time_basis: "occurred_time_range_end",
        prior_basis:
          "versioned_non_learned_minimum_inter_event_prior",
        recovery_curve: [
          { elapsed_hours: 0, multiplier: 0.001 },
          { elapsed_hours: 1, multiplier: 0.002 },
          { elapsed_hours: 4, multiplier: 0.01 },
          { elapsed_hours: 8, multiplier: 0.1 },
          { elapsed_hours: 12, multiplier: 1 },
        ],
      },
      coefficient_priors: {},
      minimum_outcomes: 1,
      minimum_live_evaluation_windows: 2,
      minimum_live_evaluation_events: 1,
      maximum_training_days: 30,
      promotion: {
        minimum_event_window_recall: 0,
        top_window_hours_per_week: 2,
        require_brier_skill_above: -1,
        maximum_expected_calibration_error: 1,
      },
      ...overrides,
    },
  };
}

test("partially overlapping event hours use exposure-weighted censoring and purge own confirmation", async () => {
  const confirming = observation("confirm", {
    publishedAt: "2026-07-25T10:30:00.000Z",
    firstSeenAt: "2026-07-25T10:30:00.000Z",
  });
  const range = {
    start: "2026-07-25T10:30:00.000Z",
    end: "2026-07-25T11:30:00.000Z",
  };
  const confirmingSignal = signal("confirmation-signal", confirming, {
    availableAt: range.start,
    assertedRange: range,
  });
  const confirmed = outcome("confirmation-signal", confirming, range, range.end);
  const records = {
    raw_observation: [confirming],
    normalized_signal: [confirmingSignal],
    reset_outcome: [confirmed],
  };
  const store = {
    async all(type) {
      return records[type] ?? [];
    },
  };
  const dataset = await buildTrainingExamples(store, modelConfig(), {
    trainingCutoff: "2026-07-25T13:00:00.000Z",
    coverageIntervals: [{
      start: "2026-07-25T09:00:00.000Z",
      end: "2026-07-25T13:00:00.000Z",
    }],
  });
  const event = dataset.examples.find((example) => example.type === "event_interval");
  assert.deepEqual(event.exposures, [0.5, 0.5]);
  assert.equal(event.interval_assignment, "exposure_weighted_interval_censoring");
  assert.equal(dataset.censoredSlotCount, 2);
  assert.equal(dataset.negativeCount, 2);
  assert.equal(dataset.eventExposureHours, 1);
  assert.ok(event.rows.every((row) => row[FEATURE_NAMES.indexOf("asserted_time_overlap")] === 0));
  assert.equal(
    intervalExposure(
      "2026-07-25T10:00:00.000Z",
      "2026-07-25T11:00:00.000Z",
      range,
    ),
    0.5,
  );
  assert.equal(
    [
      ["2026-07-25T10:00:00.000Z", "2026-07-25T11:00:00.000Z"],
      ["2026-07-25T11:00:00.000Z", "2026-07-25T12:00:00.000Z"],
      ["2026-07-25T12:00:00.000Z", "2026-07-25T13:00:00.000Z"],
    ].reduce((sum, [start, end]) => sum + intervalExposure(start, end, {
      start: "2026-07-25T10:15:00.000Z",
      end: "2026-07-25T12:45:00.000Z",
    }), 0),
    2.5,
  );
});

test("training skips hourly feature scans when the causal event count is insufficient", async () => {
  const observations = [];
  let observationScans = 0;
  observations[Symbol.iterator] = function* () {
    observationScans += 1;
    yield* Array.prototype.values.call(this);
  };
  const store = {
    async all(type) {
      return type === "raw_observation" ? observations : [];
    },
  };
  const result = await buildTrainingExamples(store, modelConfig(), {
    trainingCutoff: "2026-07-25T00:00:00.000Z",
    coverageIntervals: [{
      start: "2026-06-25T00:00:00.000Z",
      end: "2026-07-25T00:00:00.000Z",
    }],
    minimumEventCount: 1,
  });
  assert.equal(result.eventCount, 0);
  assert.equal(observationScans, 1, "only select observations at the fold cutoff; do not scan per hour");
  assert.equal(result.examples, undefined, "an ineligible fold has no materialized feature rows");

});

test("training event preflight preserves interval exposure, cutoff, and lookback semantics", async () => {
  const source = observation("event-preflight", {
    publishedAt: "2026-07-25T10:30:00.000Z",
    firstSeenAt: "2026-07-25T10:30:00.000Z",
  });
  const range = {
    start: "2026-07-25T10:30:00.000Z",
    end: "2026-07-25T11:30:00.000Z",
  };
  const confirmed = outcome("event-preflight", source, range, range.end);
  const records = {
    raw_observation: [source],
    normalized_signal: [signal("event-preflight", source, { assertedRange: range })],
    reset_outcome: [confirmed],
  };
  const store = { async all(type) { return records[type] ?? []; } };
  const options = {
    trainingCutoff: "2026-07-25T13:00:00.000Z",
    coverageIntervals: [{ start: "2026-07-25T09:00:00.000Z", end: "2026-07-25T10:00:00.000Z" }],
    asOfMode: AS_OF_MODE.LIVE,
  };
  const expected = await buildTrainingExamples(store, modelConfig(), options);
  assert.equal(expected.eventCount, 1, "positives need not overlap negative-label coverage");
  assert.deepEqual(
    await buildTrainingExamples(store, modelConfig(), { ...options, minimumEventCount: 1 }),
    expected,
  );
  assert.deepEqual(
    await buildTrainingExamples(store, modelConfig(), { ...options, minimumEventCount: 2 }),
    { eventCount: 1 },
  );
  assert.deepEqual(
    await buildTrainingExamples(store, modelConfig(), {
      ...options, trainingCutoff: "2026-07-25T11:00:00.000Z", minimumEventCount: 1,
    }),
    { eventCount: 0 },
    "an event learned after the cutoff must not admit the fold",
  );
  assert.deepEqual(
    await buildTrainingExamples(store, modelConfig({ maximum_training_days: 1 }), {
      ...options,
      trainingCutoff: "2026-07-27T00:00:00.000Z",
      minimumEventCount: 1,
    }),
    { eventCount: 0 },
    "an event outside the training lookback must not admit the fold",
  );
});

test("confirmed positives outside covered negative-label hours still enter training", async () => {
  const confirming = observation("recent-confirmation", {
    publishedAt: "2026-07-25T14:30:00.000Z",
    firstSeenAt: "2026-07-25T14:35:00.000Z",
  });
  const range = {
    start: "2026-07-25T14:30:00.000Z",
    end: "2026-07-25T15:30:00.000Z",
  };
  const confirmingSignal = signal("recent-confirmation", confirming, {
    availableAt: "2026-07-25T14:35:00.000Z",
    assertedRange: range,
  });
  const confirmed = outcome(
    "recent-confirmation",
    confirming,
    range,
    "2026-07-25T15:35:00.000Z",
  );
  const records = {
    raw_observation: [confirming],
    normalized_signal: [confirmingSignal],
    reset_outcome: [confirmed],
  };
  const dataset = await buildTrainingExamples({
    async all(type) {
      return records[type] ?? [];
    },
  }, modelConfig(), {
    trainingCutoff: "2026-07-25T16:00:00.000Z",
    coverageIntervals: [{
      start: "2026-07-25T09:00:00.000Z",
      end: "2026-07-25T13:00:00.000Z",
    }],
  });

  const event = dataset.examples.find((example) => example.type === "event_interval");
  assert.equal(dataset.eventCount, 1);
  assert.deepEqual(event.exposures, [0.5, 0.5]);
  assert.equal(event.outcome_ref.record_id, confirmed.record_id);
  assert.equal(dataset.negativeCount, 4);
  assert.equal(dataset.censoredSlotCount, 0);
});

test("legacy started confirmations are censored instead of becoming labels or negatives", async () => {
  const source = observation("legacy-started", {
    publishedAt: "2026-07-25T10:00:00.000Z",
    firstSeenAt: "2026-07-25T10:00:00.000Z",
  });
  const range = {
    start: "2026-07-25T10:00:00.000Z",
    end: "2026-07-25T11:00:00.000Z",
  };
  const started = signal("legacy-started", source, {
    availableAt: range.start,
    phase: "started",
    assertedRange: range,
  });
  started.data.claim.scope.population = "platform";
  const legacy = outcome("legacy-started", source, range, range.end);
  legacy.data.event_type = "quota_reset";
  legacy.data.verification[0].kind = "official_confirmation";
  const records = {
    raw_observation: [source],
    normalized_signal: [started],
    reset_outcome: [legacy],
  };
  const dataset = await buildTrainingExamples({
    async all(type) {
      return records[type] ?? [];
    },
  }, modelConfig(), {
    trainingCutoff: "2026-07-25T12:00:00.000Z",
    coverageIntervals: [{
      start: "2026-07-25T09:00:00.000Z",
      end: "2026-07-25T12:00:00.000Z",
    }],
  });
  assert.equal(dataset.eventCount, 0);
  assert.equal(dataset.ambiguousOutcomeCount, 1);
  assert.equal(dataset.censoredSlotCount, 1);
  assert.equal(dataset.negativeCount, 2);
});

test("archive training uses attested replay clocks while live features keep canonical clocks", async () => {
  const archiveAvailableAt = "2026-06-10T10:00:00.000Z";
  const importedAt = "2026-07-25T10:00:00.000Z";
  const source = observation("archive-completion", {
    publishedAt: archiveAvailableAt,
    firstSeenAt: importedAt,
    availabilityAttestation: {
      available_at: archiveAvailableAt,
      basis: "direct_source_publication",
      attestor_url: "https://example.test/archive-completion",
      verified_at: importedAt,
      method: "test",
    },
  });
  const range = {
    start: archiveAvailableAt,
    end: "2026-06-10T11:00:00.000Z",
  };
  const archivedSignal = signal("archive-completion", source, {
    availableAt: archiveAvailableAt,
    createdAt: importedAt,
    assertedRange: range,
  });
  const archivedOutcome = outcome(
    "archive-completion",
    source,
    range,
    importedAt,
    { replayAvailableAt: range.end },
  );
  const records = {
    raw_observation: [source],
    normalized_signal: [archivedSignal],
    reset_outcome: [archivedOutcome],
  };
  const store = {
    async all(type) {
      return records[type] ?? [];
    },
  };
  const dataset = await buildTrainingExamples(store, modelConfig(), {
    trainingCutoff: "2026-06-10T13:00:00.000Z",
    coverageIntervals: [{
      start: "2026-06-10T09:00:00.000Z",
      end: "2026-06-10T13:00:00.000Z",
    }],
  });
  assert.equal(dataset.asOfMode, AS_OF_MODE.ARCHIVE_REPLAY);
  assert.equal(dataset.eventCount, 1);

  const featureArgs = {
    targetTime: "2026-06-10T12:00:00.000Z",
    knowledgeCutoff: "2026-06-10T12:00:00.000Z",
    signals: [archivedSignal],
    outcomes: [archivedOutcome],
    observations: [source],
    confirmationIdentityIds: new Set(["person_tibo_sottiaux"]),
    expectedExtractor: extractorContract(modelConfig()),
    targetScope: modelConfig().target,
  };
  const live = featureVectorAt(featureArgs).features;
  const replay = featureVectorAt({
    ...featureArgs,
    asOfMode: AS_OF_MODE.ARCHIVE_REPLAY,
  }).features;
  assert.equal(live.renewal_periodic_kernel, 0);
  assert.ok(replay.renewal_periodic_kernel > 0);
});

test("event-time risk sets censor anchors inside an outcome and fixed alerts spend one budget", () => {
  const event = {
    data: {
      occurred_time_range: {
        start: "2026-07-25T10:30:00.000Z",
        end: "2026-07-25T11:30:00.000Z",
      },
    },
  };
  assert.equal(
    causalWindowLabel(
      "2026-07-25T10:00:00.000Z",
      "2026-07-25T14:00:00.000Z",
      [event],
    ),
    1,
  );
  assert.equal(
    causalWindowLabel(
      "2026-07-25T11:00:00.000Z",
      "2026-07-25T15:00:00.000Z",
      [event],
    ),
    null,
  );
  const rows = [
    { anchor: "2026-07-25T00:00:00.000Z", probability: 0.8 },
    { anchor: "2026-07-25T01:00:00.000Z", probability: 0.9 },
    { anchor: "2026-07-25T02:00:00.000Z", probability: 0.7 },
  ];
  assert.deepEqual(
    selectFixedBudgetAlerts(rows, 2).map((row) => row.anchor),
    ["2026-07-25T01:00:00.000Z", "2026-07-25T00:00:00.000Z"],
  );
});

test("walk-forward exclusions release a fold outcome after its as-of availability boundary", () => {
  const foldOutcome = {
    record_id: "out_fold_event",
    revision: 1,
    supersedes: null,
    data: {
      known_at: "2026-07-10T11:00:00.000Z",
      replay_available_at: "2026-07-10T10:00:00.000Z",
      verification: [{
        observation_ref: {
          record_id: "obs_fold_event",
          revision: 1,
        },
        independence_group_id: "ind_fold_event",
      }],
    },
  };
  const beforeLive = foldSourceExclusionsAtAnchor(
    [foldOutcome],
    "2026-07-10T10:30:00.000Z",
    AS_OF_MODE.LIVE,
  );
  const afterLive = foldSourceExclusionsAtAnchor(
    [foldOutcome],
    "2026-07-10T11:00:00.000Z",
    AS_OF_MODE.LIVE,
  );
  const afterArchiveReplay = foldSourceExclusionsAtAnchor(
    [foldOutcome],
    "2026-07-10T10:00:00.000Z",
    AS_OF_MODE.ARCHIVE_REPLAY,
  );

  assert.equal(beforeLive.recordIds.has(foldOutcome.record_id), true);
  assert.equal(beforeLive.independenceGroupIds.has("ind_fold_event"), true);
  assert.equal(afterLive.recordIds.size, 0);
  assert.equal(afterArchiveReplay.recordIds.size, 0);
});

test("walk-forward four-hour windows stay inside their frozen fold", () => {
  const origin = new Date("2026-07-20T00:00:00.000Z");
  const end = new Date("2026-07-27T00:00:00.000Z");
  const anchors = fourHourAnchorsWithinFold(origin, end);
  assert.equal(anchors.length, 165);
  assert.equal(anchors.at(-1).toISOString(), "2026-07-26T20:00:00.000Z");
  assert.equal(
    new Date(anchors.at(-1).getTime() + 4 * 3_600_000).toISOString(),
    end.toISOString(),
  );
  const lastFoldEvent = {
    data: {
      occurred_time_range: {
        start: "2026-07-26T23:30:00.000Z",
        end: "2026-07-27T00:00:00.000Z",
      },
    },
  };
  assert.equal(
    causalWindowLabel(anchors.at(-1), end, [lastFoldEvent]),
    1,
  );
  const complete = assessFoldCoverage(origin, end, [{
    start: origin.toISOString(),
    end: end.toISOString(),
  }]);
  assert.equal(complete.requiredAnchorCount, 165);
  assert.equal(complete.coveredAnchorCount, 165);
  assert.equal(complete.coverageFraction, 1);
  assert.equal(complete.eligible, true);
  const sparse = assessFoldCoverage(origin, end, [{
    start: origin.toISOString(),
    end: new Date(origin.getTime() + 10 * 3_600_000).toISOString(),
  }]);
  assert.ok(sparse.coverageFraction < 0.1);
  assert.equal(sparse.eligible, false);
  const dispositions = summarizeFoldDispositions([
    {
      origin: origin.toISOString(),
      end: end.toISOString(),
      status: "accepted",
      evaluated_window_hash: "sha256:accepted",
    },
    {
      origin: end.toISOString(),
      end: new Date(end.getTime() + 168 * 3_600_000).toISOString(),
      status: "rejected",
      reason: "challenger_nonconverged",
      diagnostic_hash: "sha256:diagnostic",
    },
  ]);
  assert.equal(dispositions.count, 2);
  assert.equal(dispositions.rejected_count, 1);
  assert.equal(dispositions.passed, false);
  assert.equal(dispositions.disposition_hash, hashLabel([
    {
      origin: origin.toISOString(),
      end: end.toISOString(),
      status: "accepted",
      evaluated_window_hash: "sha256:accepted",
    },
    {
      origin: end.toISOString(),
      end: new Date(end.getTime() + 168 * 3_600_000).toISOString(),
      status: "rejected",
      reason: "challenger_nonconverged",
      diagnostic_hash: "sha256:diagnostic",
    },
  ]));
});

test("aggregator recency comes from source publication time, never current first_seen time", () => {
  const oldSource = observation("old-summary", {
    publishedAt: "2026-06-01T00:00:00.000Z",
    firstSeenAt: "2026-07-25T10:00:00.000Z",
  });
  const unknownTimeSource = observation("unknown-summary", {
    publishedAt: null,
    firstSeenAt: "2026-07-25T10:00:00.000Z",
  });
  const features = featureVectorAt({
    targetTime: "2026-07-25T12:00:00.000Z",
    knowledgeCutoff: "2026-07-25T12:00:00.000Z",
    signals: [
      signal("old-release", oldSource, {
        role: "aggregator",
        eventType: "release",
        phase: "observed",
        vendor: "other",
      }),
      signal("unknown-release", unknownTimeSource, {
        role: "aggregator",
        eventType: "release",
        phase: "observed",
        vendor: "other",
      }),
    ],
    outcomes: [],
    observations: [oldSource, unknownTimeSource],
  }).features;
  assert.equal(features.competitor_model_release_decay, 0);
});

test("competition context uses actual releases and is not amplified by post volume", () => {
  const firstSource = observation("competition-release-1", {
    publishedAt: "2026-07-25T10:00:00.000Z",
    firstSeenAt: "2026-07-25T10:05:00.000Z",
  });
  const secondSource = observation("competition-release-2", {
    publishedAt: "2026-07-25T10:00:00.000Z",
    firstSeenAt: "2026-07-25T10:06:00.000Z",
  });
  const context = {
    kind: "model_release",
    relevance: "adjacent",
    stage: "rolled_out",
  };
  const first = signal("competition-release-1", firstSource, {
    role: "official",
    eventType: "competitor_model_release",
    vendor: "other",
    competitiveContext: context,
  });
  const second = signal("competition-release-2", secondSource, {
    role: "community",
    eventType: "competitor_model_release",
    vendor: "other",
    competitiveContext: context,
  });
  const args = {
    targetTime: "2026-07-25T12:00:00.000Z",
    knowledgeCutoff: "2026-07-25T12:00:00.000Z",
    outcomes: [],
    observations: [firstSource, secondSource],
  };
  const one = featureVectorAt({ ...args, signals: [first] }).features;
  const repeated = featureVectorAt({
    ...args,
    signals: [first, second],
  }).features;
  assert.ok(one.competitor_model_release_decay > 0);
  assert.equal(
    repeated.competitor_model_release_decay,
    one.competitor_model_release_decay,
  );

  const rumor = structuredClone(first);
  rumor.data.claim.competitive_context.stage = "rumor";
  assert.equal(
    featureVectorAt({ ...args, signals: [rumor] }).features
      .competitor_model_release_decay,
    0,
  );
});

test("reposts never inherit an authority source's reset or incident weight", () => {
  const source = observation("authority-repost", {
    publishedAt: "2026-07-25T10:00:00.000Z",
    firstSeenAt: "2026-07-25T10:05:00.000Z",
  });
  const common = {
    targetTime: "2026-07-25T12:00:00.000Z",
    knowledgeCutoff: "2026-07-25T12:00:00.000Z",
    outcomes: [],
    observations: [source],
    confirmationIdentityIds: new Set(["person_tibo_sottiaux"]),
    expectedExtractor: extractorContract(modelConfig()),
    targetScope: modelConfig().target,
  };
  const incidentPrimary = signal("incident-primary", source, {
    eventType: "incident",
  });
  const incidentRepost = signal("incident-repost", source, {
    eventType: "incident",
    derivation: "repost",
  });
  const primaryIncidentFeatures = featureVectorAt({
    ...common,
    signals: [incidentPrimary],
  }).features;
  const repostIncidentFeatures = featureVectorAt({
    ...common,
    signals: [incidentRepost],
  }).features;
  assert.ok(primaryIncidentFeatures.official_incident_decay > 0);
  assert.equal(repostIncidentFeatures.official_incident_decay, 0);

  const assertedRange = {
    start: "2026-07-25T12:00:00.000Z",
    end: "2026-07-25T13:00:00.000Z",
  };
  const resetPrimary = signal("reset-primary", source, {
    phase: "scheduled",
    assertedRange,
  });
  const resetRepost = signal("reset-repost", source, {
    phase: "scheduled",
    assertedRange,
    derivation: "repost",
  });
  const primaryResetFeatures = featureVectorAt({
    ...common,
    signals: [resetPrimary],
  }).features;
  const repostResetFeatures = featureVectorAt({
    ...common,
    signals: [resetRepost],
  }).features;
  assert.equal(primaryResetFeatures.asserted_time_overlap, 1);
  assert.equal(repostResetFeatures.asserted_time_overlap, 0.35);
});

test("coverage asserted in the future cannot alter an older feature cutoff", () => {
  const args = {
    targetTime: "2026-07-20T12:00:00.000Z",
    knowledgeCutoff: "2026-07-20T12:00:00.000Z",
    signals: [],
    outcomes: [],
    observations: [],
    coverageIntervals: [{
      start: "2026-07-20T00:00:00.000Z",
      end: "2026-07-21T00:00:00.000Z",
    }],
  };
  const baseline = featureVectorAt({
    ...args,
    coverageAssertionRecords: [],
  }).dataQuality;
  const withFutureAssertion = featureVectorAt({
    ...args,
    coverageAssertionRecords: [{
      assertion_id: "future-coverage",
      revision: 1,
      adequacy: "negative_label_eligible",
      revoked: false,
      start: "2026-07-20T00:00:00.000Z",
      end: "2026-07-21T00:00:00.000Z",
      asserted_at: "2026-07-22T00:00:00.000Z",
    }],
  }).dataQuality;
  assert.equal(
    withFutureAssertion.provider_coverage,
    baseline.provider_coverage,
  );
  assert.equal(
    withFutureAssertion.max_delay_seconds,
    baseline.max_delay_seconds,
  );

  const firstRevision = {
    assertion_id: "revised-coverage",
    revision: 1,
    provider: "fixture",
    adequacy: "negative_label_eligible",
    revoked: false,
    start: "2026-07-20T00:00:00.000Z",
    end: "2026-07-21T00:00:00.000Z",
    asserted_at: "2026-07-20T10:00:00.000Z",
  };
  const futureRevocation = {
    ...firstRevision,
    revision: 2,
    revoked: true,
    asserted_at: "2026-07-22T00:00:00.000Z",
  };
  const beforeRevocation = featureVectorAt({
    ...args,
    coverageAssertionRecords: [firstRevision, futureRevocation],
  }).dataQuality;
  assert.equal(beforeRevocation.provider_coverage, 1);
  const visibleRevocation = featureVectorAt({
    ...args,
    coverageAssertionRecords: [
      firstRevision,
      { ...futureRevocation, asserted_at: "2026-07-20T11:00:00.000Z" },
    ],
  }).dataQuality;
  assert.equal(visibleRevocation.provider_coverage, 0.1);
});

test("feature selection filters extractor rollback revisions before selecting the current signal", () => {
  const source = observation("extractor-rollback", {
    publishedAt: "2026-07-25T10:00:00.000Z",
    firstSeenAt: "2026-07-25T10:00:00.000Z",
  });
  const expectedExtractor = {
    model: "rules-v2",
    model_version: "2",
    prompt_version: "prompt-v2",
    semantic_policy_hash: "sha256:test-semantic-policy",
  };
  const valid = signal("extractor-v2", source, {
    availableAt: "2026-07-25T10:00:00.000Z",
    phase: "scheduled",
    createdAt: "2026-07-25T10:00:00.000Z",
  });
  valid.producer.version = "2";
  valid.data.extraction = { ...expectedExtractor };
  const rollback = signal("extractor-rollback-v1", source, {
    availableAt: "2026-07-25T11:00:00.000Z",
    eventType: "release",
    vendor: "other",
    createdAt: "2026-07-25T11:00:00.000Z",
  });
  rollback.producer.version = "1";
  rollback.data.extraction = {
    model: expectedExtractor.model,
    model_version: expectedExtractor.model_version,
    prompt_version: expectedExtractor.prompt_version,
  };
  assert.equal(matchesExpectedExtractor(valid, expectedExtractor), true);
  assert.equal(matchesExpectedExtractor(rollback, expectedExtractor), false);
  const vector = featureVectorAt({
    targetTime: "2026-07-25T12:00:00.000Z",
    knowledgeCutoff: "2026-07-25T12:00:00.000Z",
    signals: [valid, rollback],
    outcomes: [],
    observations: [source],
    confirmationIdentityIds: new Set(["person_tibo_sottiaux"]),
    expectedExtractor,
  });
  assert.deepEqual(vector.sourceRecords, [valid]);
  assert.equal(vector.features.competitor_model_release_decay, 0);
});

test("archive coverage replay requires an independently attested availability clock", () => {
  const assertion = {
    assertion_id: "archive-coverage",
    revision: 1,
    provider: "archive",
    start: "2026-07-01T00:00:00.000Z",
    end: "2026-07-08T00:00:00.000Z",
    adequacy: "negative_label_eligible",
    asserted_at: "2026-07-25T00:00:00.000Z",
    replay_available_at: "2026-07-08T01:00:00.000Z",
    evidence_refs: [{
      kind: "independent_completeness_attestation",
      method: "signed-archive-manifest",
      replay_available_at: "2026-07-08T01:00:00.000Z",
    }],
  };
  assert.equal(
    adequateCoverageAssertionsAsOf(
      [assertion],
      "2026-07-09T00:00:00.000Z",
      ["archive"],
      COVERAGE_AS_OF_MODE.LIVE,
    ).length,
    0,
  );
  assert.equal(
    adequateCoverageAssertionsAsOf(
      [assertion],
      "2026-07-08T00:30:00.000Z",
      ["archive"],
      COVERAGE_AS_OF_MODE.ARCHIVE_REPLAY,
    ).length,
    0,
  );
  assert.equal(
    adequateCoverageAssertionsAsOf(
      [assertion],
      "2026-07-09T00:00:00.000Z",
      ["archive"],
      COVERAGE_AS_OF_MODE.ARCHIVE_REPLAY,
    ).length,
    1,
  );
  const millisecondAssertion = {
    ...assertion,
    assertion_id: "live-coverage-millisecond-cutoff",
    asserted_at: "2026-07-25T00:00:00.293Z",
  };
  assert.equal(
    latestCoverageAssertionsAsOf(
      [millisecondAssertion],
      new Date("2026-07-25T00:00:00.293Z"),
      ["archive"],
      COVERAGE_AS_OF_MODE.LIVE,
    ).length,
    1,
  );
});

test("training negatives use the latest coverage revision available at the training cutoff", async () => {
  const revisionOne = {
    assertion_id: "training-coverage",
    revision: 1,
    provider: "fixture",
    start: "2026-07-25T09:00:00.000Z",
    end: "2026-07-25T13:00:00.000Z",
    adequacy: "negative_label_eligible",
    revoked: false,
    asserted_at: "2026-07-25T13:07:18.000Z",
    evidence_refs: testCompletenessEvidence(
      "2026-07-25T13:00:00.000Z",
    ),
  };
  const futureRevocation = {
    ...revisionOne,
    revision: 2,
    revoked: true,
    asserted_at: "2026-07-26T00:00:00.000Z",
  };
  const records = [revisionOne, futureRevocation];
  const store = {
    async all() {
      return [];
    },
    async allAudit() {
      return records;
    },
    async readBlob() {
      return testCoverageEvidence;
    },
  };
  const dataset = await buildTrainingExamples(store, modelConfig(), {
    trainingCutoff: "2026-07-25T13:07:30.000Z",
  });
  assert.equal(dataset.negativeCount, 4);
  assert.equal(dataset.trainingCutoff, "2026-07-25T13:07:30.000Z");
  assert.deepEqual(
    dataset.coverageAssertionSnapshot.map((assertion) => assertion.revision),
    [1],
  );

  await assert.rejects(
    buildTrainingExamples({
      ...store,
      async allAudit() {
        return [{
          ...revisionOne,
          asserted_at: "2026-07-26T00:00:00.000Z",
        }];
      },
    }, modelConfig(), {
      trainingCutoff: "2026-07-25T13:07:30.000Z",
    }),
    /No adequate outcome coverage/,
  );
});

test("renewal kernel represents outcome intervals by midpoint rather than lower bound", () => {
  const source = observation("renewal-source", {
    publishedAt: "2025-12-01T00:00:00.000Z",
    firstSeenAt: "2025-12-01T00:00:00.000Z",
  });
  const make = (id, start, end) => outcome(id, source, { start, end }, end);
  const narrow = [
    make("n1", "2026-01-01T10:00:00.000Z", "2026-01-01T12:00:00.000Z"),
    make("n2", "2026-01-08T10:00:00.000Z", "2026-01-08T12:00:00.000Z"),
  ];
  const wide = [
    make("w1", "2026-01-01T09:00:00.000Z", "2026-01-01T13:00:00.000Z"),
    make("w2", "2026-01-08T08:00:00.000Z", "2026-01-08T14:00:00.000Z"),
  ];
  const renewalSignal = signal("renewal-source", source, {
    availableAt: source.data.first_seen_at,
  });
  const args = {
    targetTime: "2026-01-10T11:00:00.000Z",
    knowledgeCutoff: "2026-01-10T11:00:00.000Z",
    signals: [renewalSignal],
    observations: [source],
    confirmationIdentityIds: new Set(["person_tibo_sottiaux"]),
    expectedExtractor: extractorContract(modelConfig()),
    targetScope: modelConfig().target,
  };
  const narrowVector = featureVectorAt({ ...args, outcomes: narrow });
  const wideVector = featureVectorAt({ ...args, outcomes: wide });
  assert.equal(
    narrowVector.features.renewal_periodic_kernel,
    wideVector.features.renewal_periodic_kernel,
  );
  assert.deepEqual(
    narrowVector.sourceRecords
      .filter((record) => record.record_type === "reset_outcome")
      .map((record) => `${record.record_id}@${record.revision}`)
      .sort(),
    narrow.map((record) => `${record.record_id}@${record.revision}`).sort(),
  );
});

test("confirmed outcomes without strict verification never enter reset-history features", () => {
  const source = observation("strict-feature-outcome", {
    publishedAt: "2026-01-01T10:00:00.000Z",
    firstSeenAt: "2026-01-01T10:00:00.000Z",
  });
  const strictSignal = signal("strict-feature-outcome", source, {
    availableAt: "2026-01-01T10:00:00.000Z",
  });
  const eligible = outcome("strict-feature-outcome", source, {
    start: "2026-01-01T10:00:00.000Z",
    end: "2026-01-01T11:00:00.000Z",
  }, "2026-01-01T11:00:00.000Z");
  const malformed = outcome("malformed-feature-outcome", source, {
    start: "2026-01-08T10:00:00.000Z",
    end: "2026-01-08T11:00:00.000Z",
  }, "2026-01-08T11:00:00.000Z");
  delete malformed.data.verification;
  const common = {
    targetTime: "2026-01-10T11:00:00.000Z",
    knowledgeCutoff: "2026-01-10T11:00:00.000Z",
    signals: [strictSignal],
    observations: [source],
    confirmationIdentityIds: new Set(["person_tibo_sottiaux"]),
    expectedExtractor: extractorContract(modelConfig()),
    targetScope: modelConfig().target,
  };
  const strictOnly = featureVectorAt({
    ...common,
    outcomes: [eligible],
  });
  const withMalformed = featureVectorAt({
    ...common,
    outcomes: [eligible, malformed],
  });
  assert.deepEqual(withMalformed.features, strictOnly.features);
  assert.equal(
    withMalformed.sourceRecords.some((record) =>
      record.record_id === malformed.record_id
    ),
    false,
  );
});

test("outcome eligibility retains a verification signal removed by feature evidence deduplication", () => {
  const independenceGroupId = "ind_same_reset_across_providers";
  const verifiedSource = observation("dedup-outcome-historical", {
    publishedAt: "2026-01-01T10:00:00.000Z",
    firstSeenAt: "2026-01-01T10:00:00.000Z",
    ingestProvider: "historical_monitor",
  });
  const preferredFeatureSource = observation("dedup-outcome-rsshub", {
    publishedAt: "2026-01-01T10:00:00.000Z",
    firstSeenAt: "2026-01-01T10:05:00.000Z",
    ingestProvider: "rsshub_x",
  });
  const verifiedSignal = signal("dedup-outcome-historical", verifiedSource, {
    availableAt: "2026-01-01T10:00:00.000Z",
    independenceGroupId,
  });
  const preferredFeatureSignal = signal(
    "dedup-outcome-rsshub",
    preferredFeatureSource,
    {
      availableAt: "2026-01-01T10:05:00.000Z",
      independenceGroupId,
    },
  );
  const verifiedOutcome = outcome(
    "dedup-outcome",
    verifiedSource,
    {
      start: "2026-01-01T10:00:00.000Z",
      end: "2026-01-01T11:00:00.000Z",
    },
    "2026-01-01T11:00:00.000Z",
    { independenceGroupId },
  );

  const vector = featureVectorAt({
    targetTime: "2026-01-02T11:00:00.000Z",
    knowledgeCutoff: "2026-01-02T11:00:00.000Z",
    signals: [verifiedSignal, preferredFeatureSignal],
    outcomes: [verifiedOutcome],
    observations: [verifiedSource, preferredFeatureSource],
    confirmationIdentityIds: new Set(["person_tibo_sottiaux"]),
    expectedExtractor: extractorContract(modelConfig()),
    targetScope: modelConfig().target,
  });

  assert.equal(vector.dataQuality.outcome_sample_count, 1);
  assert.equal(
    vector.sourceRecords.some((record) =>
      record.record_id === verifiedOutcome.record_id
    ),
    true,
  );
  assert.deepEqual(
    vector.sourceRecords
      .filter((record) => record.record_type === "normalized_signal")
      .map((record) => record.record_id),
    [preferredFeatureSignal.record_id],
  );
});

test("feature construction consumes completed lineage and discounts only older independent evidence", () => {
  const config = modelConfig();
  const completionSource = observation("epoch-completion", {
    publishedAt: "2026-07-29T04:09:00.000Z",
    firstSeenAt: "2026-07-29T04:10:00.000Z",
  });
  const completionSignal = signal("epoch-completion", completionSource, {
    availableAt: "2026-07-29T04:10:00.000Z",
  });
  const completed = outcome(
    "epoch-completion",
    completionSource,
    {
      start: "2026-07-29T04:00:00.000Z",
      end: "2026-07-29T05:00:00.000Z",
    },
    "2026-07-29T05:00:00.000Z",
    { config },
  );
  const olderSource = observation("epoch-older-independent", {
    publishedAt: "2026-07-29T03:00:00.000Z",
    firstSeenAt: "2026-07-29T03:00:00.000Z",
  });
  const olderSignal = signal("epoch-older-independent", olderSource, {
    eventType: "release",
    phase: "completed",
    role: "employee",
    assertedRange: {
      start: "2026-07-29T06:00:00.000Z",
      end: "2026-07-29T07:00:00.000Z",
    },
  });
  const newerSource = observation("epoch-newer-independent", {
    publishedAt: "2026-07-29T05:30:00.000Z",
    firstSeenAt: "2026-07-29T05:30:00.000Z",
  });
  const newerSignal = signal("epoch-newer-independent", newerSource, {
    eventType: "release",
    phase: "completed",
    role: "employee",
    assertedRange: {
      start: "2026-07-29T06:00:00.000Z",
      end: "2026-07-29T07:00:00.000Z",
    },
  });
  const common = {
    targetTime: "2026-07-29T06:00:00.000Z",
    knowledgeCutoff: "2026-07-29T06:00:00.000Z",
    confirmationIdentityIds: new Set(["person_tibo_sottiaux"]),
    expectedExtractor: extractorContract(config),
    targetScope: config.target,
    evidenceCarryoverPolicy: {
      version: "post-outcome-evidence-carryover/1",
      consume_outcome_lineage: true,
      pre_outcome_multiplier: 0.5,
    },
  };
  const olderBaseline = featureVectorAt({
    ...common,
    signals: [olderSignal],
    outcomes: [],
    observations: [olderSource],
  }).features;
  const olderAfterOutcome = featureVectorAt({
    ...common,
    signals: [completionSignal, olderSignal],
    outcomes: [completed],
    observations: [completionSource, olderSource],
  }).features;
  const newerBaseline = featureVectorAt({
    ...common,
    signals: [newerSignal],
    outcomes: [],
    observations: [newerSource],
  }).features;
  const newerAfterOutcome = featureVectorAt({
    ...common,
    signals: [completionSignal, newerSignal],
    outcomes: [completed],
    observations: [completionSource, newerSource],
  }).features;

  assert.equal(olderBaseline.asserted_time_overlap, 0.35);
  assert.equal(olderAfterOutcome.asserted_time_overlap, 0.175);
  assert.equal(newerBaseline.asserted_time_overlap, 0.35);
  assert.equal(newerAfterOutcome.asserted_time_overlap, 0.35);
});

test("the model design includes smoothed weekly and daily Fourier baselines", () => {
  const common = {
    knowledgeCutoff: "2026-07-20T00:00:00.000Z",
    signals: [],
    outcomes: [],
    observations: [],
  };
  const monday = featuresToArray(featureVectorAt({
    ...common,
    targetTime: "2026-07-20T00:00:00.000Z",
  }).features);
  const tuesdayEvening = featuresToArray(featureVectorAt({
    ...common,
    targetTime: "2026-07-21T18:00:00.000Z",
  }).features);
  for (const name of [
    "daily_sin_1",
    "daily_cos_1",
    "daily_sin_2",
    "daily_cos_2",
  ]) {
    assert.ok(FEATURE_NAMES.includes(name));
  }
  for (const name of [
    "weekly_sin_1",
    "weekly_cos_1",
    "weekly_sin_2",
    "weekly_cos_2",
    "weekly_sin_3",
    "weekly_cos_3",
    "provider_coverage",
    "provider_health",
    "source_delay_hours",
    "community_momentum",
    "community_disagreement",
  ]) {
    assert.equal(
      FEATURE_NAMES.includes(name),
      false,
      `${name} should not be in the 8-feature basis`,
    );
  }
  assert.equal(FEATURE_NAMES.length, 8);
  assert.ok(FEATURE_NAMES.includes("competitor_model_release_decay"));
  assert.notDeepEqual(monday, tuesdayEvening);
  const dimension = FEATURE_NAMES.length + 1;
  const model = {
    feature_names: FEATURE_NAMES,
    means: FEATURE_NAMES.map(() => 0),
    scales: FEATURE_NAMES.map(() => 1),
    weights: Array(dimension).fill(0),
    covariance: Array.from({ length: dimension }, () => Array(dimension).fill(0)),
    converged: true,
  };
  model.weights[FEATURE_NAMES.indexOf("daily_sin_1") + 1] = 1;
  assert.notEqual(
    predictHazard(model, monday).probability,
    predictHazard(model, tuesdayEvening).probability,
  );
});

test("optimizer reports convergence diagnostics and max-iteration failure", () => {
  const examples = Array.from({ length: 80 }, (_, index) => ({
    type: "negative",
    row: [index % 3 === 0 ? 0.1 : 0],
  }));
  examples.push(...Array.from({ length: 10 }, () => ({
    type: "event_interval",
    rows: [[1], [0.9]],
    exposures: [0.5, 0.5],
  })));
  const converged = trainLogisticHazard(examples, ["signal"], {
    lambda: 1,
    learningRate: 0.25,
    gradientTolerance: 1e-5,
    objectiveTolerance: 1e-10,
    hessianStep: 1e-4,
    maxIterations: 200,
  });
  assert.equal(converged.converged, true);
  assert.ok(["gradient_tolerance", "objective_tolerance"].includes(converged.stop_reason));
  assert.ok(Number.isFinite(converged.objective));
  assert.ok(converged.gradient_norm <= 1e-4);
  assert.equal(converged.optimizer.initial_step, 0.25);
  assert.equal(converged.optimizer.gradient_tolerance, 1e-5);
  assert.equal(converged.optimizer.objective_tolerance, 1e-10);
  assert.equal(converged.optimizer.hessian_step, 1e-4);
  assert.equal(converged.uncertainty.status, "available");

  const stopped = trainLogisticHazard(examples, ["signal"], {
    lambda: 1,
    maxIterations: 0,
  });
  assert.equal(stopped.converged, false);
  assert.equal(stopped.stop_reason, "max_iterations");

  const singularExamples = [
    ...Array.from({ length: 20 }, () => ({ type: "negative", row: [0] })),
    {
      type: "event_interval",
      rows: [[0]],
      exposures: [1],
    },
  ];
  const singular = trainLogisticHazard(singularExamples, ["constant"], {
    lambda: 0,
    maxIterations: 200,
  });
  assert.equal(singular.converged, true);
  assert.equal(singular.covariance, null);
  assert.equal(singular.uncertainty.status, "unavailable");
  assert.equal(predictHazard(singular, [0]).interval80, null);
});

test("published horizon has 168 slots and marks incomplete trailing four-hour windows null", () => {
  const entries = Array.from({ length: 168 }, (_, index) => ({
    start: new Date(Date.UTC(2026, 0, 1, index)).toISOString(),
    end: new Date(Date.UTC(2026, 0, 1, index + 1)).toISOString(),
    hazard: 0.1,
    interval80: [0.05, 0.15],
  }));
  const result = deriveProbabilitySlots(entries);
  assert.equal(result.slots.length, 168);
  assert.ok(Math.abs(result.slots[164].rolling_4h_probability - 0.3439) < 1e-12);
  assert.deepEqual(
    result.slots.slice(165).map((slot) => slot.rolling_4h_probability),
    [null, null, null],
  );
  assert.ok(Math.abs(result.noResetProbability - 0.9 ** 168) < 1e-15);
});

test("no-reset probability retains tiny survival mass without subtractive cancellation", () => {
  const entries = Array.from({ length: 172 }, (_, index) => ({
    start: new Date(Date.UTC(2026, 0, 1, index)).toISOString(),
    end: new Date(Date.UTC(2026, 0, 1, index + 1)).toISOString(),
    hazard: 0.5,
    interval80: null,
  }));
  const result = deriveProbabilitySlots(entries, {
    publishedSlotCount: 168,
  });

  assert.equal(result.slots.at(-1).reset_by_end_probability, 1);
  assert.equal(result.noResetProbability, 2 ** -168);
  assert.ok(result.noResetProbability > 0);
  assert.notEqual(result.noResetProbability, 2 ** -172);
});

test("forecast preserves its cutoff and rolls a crossed horizon forward before publication", async () => {
  const config = {
    ...modelConfig(),
    config_hash: `sha256:${"0".repeat(64)}`,
  };
  const dimension = FEATURE_NAMES.length + 1;
  const champion = buildPortableRidgeModel({
    artifact_version: MODEL_ARTIFACT_VERSION,
    family: config.model.family,
    model_version: `${MODEL_VERSION_PREFIX}-test`,
    training_cutoff: "2026-07-01T00:00:00.000Z",
    training_data_hash: `sha256:${"1".repeat(64)}`,
    feature_schema_version: config.feature_schema_version,
    model_contract_hash: modelContractHash(config),
    feature_names: FEATURE_NAMES,
    means: FEATURE_NAMES.map(() => 0),
    scales: FEATURE_NAMES.map(() => 1),
    weights: Array(dimension).fill(0),
    feature_transform: {
      version: FEATURE_TRANSFORM_VERSION,
      standardized_feature_clip: config.model.standardized_feature_clip,
    },
    coefficient_prior_policy: COEFFICIENT_PRIOR_POLICY_VERSION,
    raw_coefficient_priors: Array(dimension).fill(0),
    coefficient_priors: Array(dimension).fill(0),
    covariance: Array.from({ length: dimension }, () => Array(dimension).fill(0)),
    converged: true,
    event_count: 5,
    example_count: 200,
  });
  const store = {
    async readModel() {
      return champion;
    },
    async all() {
      return [];
    },
    async allAudit() {
      return [];
    },
    async readState(_name, fallback) {
      return fallback;
    },
    async appendOrReuseMany() {
      throw new Error("v0.8.0 in-memory forecast must never persist feature_snapshot records");
    },
    async append() {
      throw new Error("v0.8.0 in-memory forecast must never persist prediction.jsonl records");
    },
  };
  const result = await issueForecast(store, config, {
    knowledgeCutoff: "2026-07-25T12:34:56.000Z",
    horizonStart: "2026-07-25T13:00:00.000Z",
    clock: () => new Date("2026-07-25T13:05:00.000Z"),
  });
  const firstPrediction = result.prediction;
  assert.equal(firstPrediction.data.knowledge_cutoff, "2026-07-25T12:34:56.000Z");
  assert.equal(firstPrediction.data.horizon.start, "2026-07-25T14:00:00.000Z");
  assert.equal(firstPrediction.data.issued_at, "2026-07-25T13:05:00.000Z");
  assert.ok(Date.parse(firstPrediction.data.issued_at) <= Date.parse(firstPrediction.data.horizon.start));
  assert.equal(firstPrediction.data.slots.length, 168);
  assert.equal(firstPrediction.data.post_outcome_refractory.status, "disabled");
  assert.equal(firstPrediction.data.feature_summary.slot_count, 168);
  assert.equal(firstPrediction.data.feature_summary.feature_count, FEATURE_NAMES.length);
  assert.match(firstPrediction.data.feature_summary.feature_vector_digest, /^sha256:[a-f0-9]{64}$/);
  assert.deepEqual(Object.keys(result.slots_features[0].features).sort(), [...FEATURE_NAMES].sort());

  const integrity = assessPredictionIntegrity({
    prediction: firstPrediction,
    champion,
    config,
  });
  assert.equal(integrity.valid, true);
  const missingRefractory = structuredClone(firstPrediction);
  delete missingRefractory.data.post_outcome_refractory;
  const missingRefractoryIntegrity = assessPredictionIntegrity({
    prediction: missingRefractory,
    champion,
    config,
  });
  assert.equal(missingRefractoryIntegrity.valid, false);
  assert.ok(
    missingRefractoryIntegrity.reasons.includes(
      "prediction_post_outcome_refractory_missing",
    ),
  );
  const tamperedPrediction = structuredClone(firstPrediction);
  tamperedPrediction.data.slots[0].hazard = 1.5;
  assert.equal(assessPredictionIntegrity({
    prediction: tamperedPrediction,
    champion,
    config,
  }).valid, false);
  assert.equal(assessPredictionIntegrity({
    prediction: {
      ...firstPrediction,
      data: {
        ...firstPrediction.data,
        feature_summary: {
          ...firstPrediction.data.feature_summary,
          slot_count: 167,
        },
      },
    },
    champion,
    config,
  }).valid, false);
  const refit = buildPortableRidgeModel({
    artifact_version: MODEL_ARTIFACT_VERSION,
    family: config.model.family,
    model_version: `${MODEL_VERSION_PREFIX}-test`,
    training_cutoff: "2026-07-01T00:00:00.000Z",
    training_data_hash: `sha256:${"1".repeat(64)}`,
    feature_schema_version: config.feature_schema_version,
    model_contract_hash: modelContractHash(config),
    feature_names: FEATURE_NAMES,
    means: FEATURE_NAMES.map(() => 0),
    scales: FEATURE_NAMES.map(() => 1),
    weights: [0.01, ...Array(dimension - 1).fill(0)],
    feature_transform: {
      version: FEATURE_TRANSFORM_VERSION,
      standardized_feature_clip: config.model.standardized_feature_clip,
    },
    covariance: Array.from({ length: dimension }, () => Array(dimension).fill(0)),
    converged: true,
    event_count: 5,
    example_count: 200,
  });
  const refitResult = await issueForecast(store, config, {
    model: refit,
    knowledgeCutoff: "2026-07-25T12:34:56.000Z",
    horizonStart: "2026-07-25T13:00:00.000Z",
    clock: () => new Date("2026-07-25T13:05:00.000Z"),
  });
  assert.notEqual(refitResult.prediction.record_id, firstPrediction.record_id);
});

test("portable model compatibility rejects mismatched contracts, hashes, and non-converged models", () => {
  assert.match(
    modelVersionFor({
      fitArtifactHash: "same-fit",
      modelContractHash: "contract-a",
      algorithmSignature: "algorithm",
    }).modelVersion,
    /^reset-model\/0\.3\.2-/,
  );
  assert.notEqual(
    evaluationContractHash(modelConfig()),
    evaluationContractHash(modelConfig({
      promotion: {
        ...modelConfig().model.promotion,
        maximum_expected_calibration_error: 0.2,
      },
    })),
  );
  const currentContractHash = modelContractHash(modelConfig());
  const portable = buildPortableRidgeModel({
    feature_names: FEATURE_NAMES,
    weights: Array(FEATURE_NAMES.length + 1).fill(0),
    means: FEATURE_NAMES.map(() => 0),
    scales: FEATURE_NAMES.map(() => 1),
    covariance: null,
    converged: true,
    event_count: 5,
    example_count: 200,
  }, {
    modelContractHash: currentContractHash,
    featureSchemaVersion: "reset-features/0.3.3",
  });
  assert.equal(assertPortableModel(portable, {
    featureNames: FEATURE_NAMES,
    featureSchemaVersion: "reset-features/0.3.3",
    modelContractHash: currentContractHash,
    requireConverged: true,
  }), true);
  assert.throws(
    () => assertPortableModel(portable, { featureSchemaVersion: "wrong" }),
    /feature_schema_version mismatch/,
  );
  assert.throws(
    () => assertPortableModel(portable, { modelContractHash: "sha256:0000" }),
    /model_contract_hash mismatch/,
  );
  assert.throws(
    () => assertPortableModel({ ...portable, converged: false }, { requireConverged: true }),
    /artifact_hash|did not converge/,
  );
});

test("buildTrainingExamples transition cache is bit-identical to per-slot featureVectorAt when an authority scheduled signal expires mid-window", async () => {
  const { loadConfig } = await import("../src/core/config.mjs");
  const defaults = await loadConfig();
  const config = modelConfig({
    authority_timing: {
      ...defaults.model.authority_timing,
      enabled: true,
    },
  });
  const extractor = extractorContract(config);
  const obs = observation("obs_cache_expiry_1", "2026-07-25T08:00:00.000Z");
  const sig = signal("sig_cache_expiry_1", obs, {
    availableAt: "2026-07-25T08:00:00.000Z",
    role: "product_lead",
    eventType: "quota_reset",
    phase: "scheduled",
    assertedRange: {
      start: "2026-07-25T10:00:00.000Z",
      end: "2026-07-25T12:00:00.000Z",
    },
  });
  const out = outcome("out_cache_expiry_1", sig, {
    start: "2026-07-25T13:00:00.000Z",
    end: "2026-07-25T14:00:00.000Z",
  }, "2026-07-25T14:00:00.000Z", { config });
  const records = {
    raw_observation: [obs],
    normalized_signal: [sig],
    reset_outcome: [out],
  };
  const coverageIntervals = [{
    start: "2026-07-25T09:00:00.000Z",
    end: "2026-07-25T15:00:00.000Z",
  }];
  const store = {
    async all(type) {
      return records[type] ?? [];
    },
    async allAudit() {
      return [];
    },
  };
  const dataset = await buildTrainingExamples(store, config, {
    trainingCutoff: "2026-07-25T15:00:00.000Z",
    coverageIntervals,
  });
  const slotChecks = [
    "2026-07-25T09:00:00.000Z",
    "2026-07-25T10:00:00.000Z",
    "2026-07-25T11:00:00.000Z",
    "2026-07-25T12:00:00.000Z",
  ];
  const datasetByStart = new Map();
  for (const ex of dataset.examples) {
    if (ex.type === "negative") {
      datasetByStart.set(ex.slot.start, ex.row);
    }
  }
  for (const start of slotChecks) {
    const expected = featuresToArray(featureVectorAt({
      config,
      targetTime: start,
      knowledgeCutoff: start,
      signals: [sig],
      outcomes: [out],
      observations: [obs],
      coverageIntervals,
      confirmationIdentityIds: new Set(["person_tibo_sottiaux"]),
      expectedExtractor: extractor,
      targetScope: config.target,
      authorityTimingPolicy: config.model.authority_timing,
      evidenceCarryoverPolicy: config.model.evidence_carryover,
      outcomeCoverageProviders: new Set(config.model.outcome_coverage_providers),
    }).features);
    assert.deepEqual(datasetByStart.get(start), expected, `slot ${start} must match per-slot featureVectorAt`);
  }
});

test("analytical Newton solver stays accurate and positive definite under extreme small-probability event intervals", async () => {
  const { DEFAULT_FEATURE_SUPPORT_POLICY } = await import("../src/core/model-policies.mjs");
  const examples = [
    { type: "event_interval", rows: [[1]], exposures: [1] },
    { type: "event_interval", rows: [[0.5]], exposures: [0.4] },
    { type: "event_interval", rows: [[0.2], [0.8]], exposures: [0.5, 1] },
    ...Array.from({ length: 400 }, (_, i) => ({
      type: "negative",
      row: [i % 2 === 0 ? -1 : -0.5],
    })),
  ];
  const model = trainLogisticHazard(examples, ["x"], {
    lambda: 0.5,
    maxIterations: 200,
    featureSupportPolicy: {
      ...DEFAULT_FEATURE_SUPPORT_POLICY,
      enabled: false,
    },
  });
  assert.equal(model.converged, true);
  assert.equal(model.uncertainty.status, "available");
  assert.ok(Number.isFinite(model.objective));
  assert.ok(model.covariance.every((row) => row.every(Number.isFinite)));
  assert.ok(model.covariance[0][0] > 0 && model.covariance[1][1] > 0);
});

test("log-space interval-censored likelihood avoids underflow dropping and overflow at extreme negative eta", async () => {
  const { DEFAULT_FEATURE_SUPPORT_POLICY } = await import("../src/core/model-policies.mjs");
  const underflowExamples = [
    ...Array.from({ length: 12 }, () => ({
      type: "event_interval",
      rows: [[1], [1]],
      exposures: [0.5, 0.5],
    })),
    ...Array.from({ length: 24 }, () => ({
      type: "negative",
      row: [37],
    })),
  ];
  const underflowModel = trainLogisticHazard(underflowExamples, ["asserted_time_overlap"], {
    lambda: 0.5,
    priors: [0, 0.5],
    maxIterations: 200,
    featureSupportPolicy: {
      ...DEFAULT_FEATURE_SUPPORT_POLICY,
      enabled: false,
    },
  });
  assert.equal(underflowModel.converged, true);
  assert.ok(Number.isFinite(underflowModel.objective));
  assert.ok(underflowModel.objective > 0.05 && underflowModel.objective < 1, `expected mean objective in (0.05, 1), got ${underflowModel.objective}`);
  assert.equal(underflowModel.uncertainty.status, "available");
  assert.ok(underflowModel.covariance.every((row) => row.every(Number.isFinite)));
  assert.ok(underflowModel.covariance[0][0] > 0 && underflowModel.covariance[1][1] > 0);

  // Two identical half-exposure slots at eta = -250 and -1000 must stay finite with positive Hessian/covariance.
  for (const intercept of [-250, -1000]) {
    const extreme = [
      { type: "event_interval", rows: [[1], [1]], exposures: [0.5, 0.5] },
    ];
    const m = trainLogisticHazard(extreme, ["x"], {
      lambda: 1,
      priors: [intercept, 0],
      maxIterations: 0,
      featureSupportPolicy: {
        ...DEFAULT_FEATURE_SUPPORT_POLICY,
        enabled: false,
      },
    });
    assert.ok(Number.isFinite(m.objective), `objective must be finite for intercept=${intercept}`);
    assert.ok(Number.isFinite(m.gradient_norm), `gradient_norm must be finite for intercept=${intercept}`);
  }
});

test("daily Fourier harmonics align to America/Los_Angeles DST transitions", () => {
  const baseArgs = {
    signals: [],
    outcomes: [],
    observations: [],
    confirmationIdentityIds: new Set(["person_tibo_sottiaux"]),
    expectedExtractor: extractorContract(modelConfig()),
    targetScope: modelConfig().target,
  };
  const featureNames = ["daily_sin_1", "daily_cos_1", "daily_sin_2", "daily_cos_2"];
  // 2026 US DST spring-forward: 2026-03-08T10:00:00Z (02:00 PST -> 03:00 PDT)
  const beforeSpring = featureVectorAt({
    ...baseArgs,
    knowledgeCutoff: "2026-03-07T18:00:00.000Z", // 10:00 PST
    targetTime: "2026-03-07T18:00:00.000Z",
  }).features;
  const afterSpring = featureVectorAt({
    ...baseArgs,
    knowledgeCutoff: "2026-03-08T17:00:00.000Z", // 10:00 PDT
    targetTime: "2026-03-08T17:00:00.000Z",
  }).features;
  // 2026 US DST fall-back: 2026-11-01T09:00:00Z (02:00 PDT -> 01:00 PST)
  const beforeFall = featureVectorAt({
    ...baseArgs,
    knowledgeCutoff: "2026-10-31T17:00:00.000Z", // 10:00 PDT
    targetTime: "2026-10-31T17:00:00.000Z",
  }).features;
  const afterFall = featureVectorAt({
    ...baseArgs,
    knowledgeCutoff: "2026-11-01T18:00:00.000Z", // 10:00 PST
    targetTime: "2026-11-01T18:00:00.000Z",
  }).features;

  const expectedAngle = (2 * Math.PI * 10) / 24;
  for (const name of featureNames) {
    assert.ok(Math.abs(beforeSpring[name] - afterSpring[name]) < 1e-12, `${name} spring DST mismatch`);
    assert.ok(Math.abs(beforeFall[name] - afterFall[name]) < 1e-12, `${name} fall DST mismatch`);
  }
  assert.ok(Math.abs(beforeSpring.daily_sin_1 - Math.sin(expectedAngle)) < 1e-12);
  assert.ok(Math.abs(beforeSpring.daily_cos_1 - Math.cos(expectedAngle)) < 1e-12);

  // Exact minute boundaries: 2026 spring-forward, 2026 fall-back, and leap-year 2028 spring-forward
  const angleFor = (utcIso) => {
    const f = featureVectorAt({
      ...baseArgs,
      knowledgeCutoff: utcIso,
      targetTime: utcIso,
    }).features;
    return [f.daily_sin_1, f.daily_cos_1];
  };
  const expectLocalTime = (utcIso, localHours) => {
    const [sin1, cos1] = angleFor(utcIso);
    const angle = (2 * Math.PI * localHours) / 24;
    assert.ok(Math.abs(sin1 - Math.sin(angle)) < 1e-12, `${utcIso} sin mismatch`);
    assert.ok(Math.abs(cos1 - Math.cos(angle)) < 1e-12, `${utcIso} cos mismatch`);
  };
  expectLocalTime("2026-03-08T09:59:00.000Z", 1 + 59 / 60); // 01:59 PST
  expectLocalTime("2026-03-08T10:00:00.000Z", 3);           // 03:00 PDT
  expectLocalTime("2026-11-01T08:59:00.000Z", 1 + 59 / 60); // 01:59 PDT
  expectLocalTime("2026-11-01T09:00:00.000Z", 1);           // 01:00 PST
  expectLocalTime("2028-03-12T09:59:00.000Z", 1 + 59 / 60); // 01:59 PST (leap year)
  expectLocalTime("2028-03-12T10:00:00.000Z", 3);           // 03:00 PDT (leap year)
});

test("renewal_periodic_kernel uses von Mises periodic peak and trough", () => {
  const cfg = modelConfig();
  const expectedExtractor = extractorContract(cfg);
  const source = observation("vm-source", {
    publishedAt: "2025-12-01T00:00:00.000Z",
    firstSeenAt: "2025-12-01T00:00:00.000Z",
  });
  const vmSignal = signal("vm-source", source, {
    availableAt: source.data.first_seen_at,
  });
  // Two outcomes 168h apart: midpoints at 2026-01-01T12:00Z and 2026-01-08T12:00Z.
  const e1 = outcome("vm1", source, {
    start: "2026-01-01T11:00:00.000Z",
    end: "2026-01-01T13:00:00.000Z",
  }, "2026-01-01T13:00:00.000Z");
  const e2 = outcome("vm2", source, {
    start: "2026-01-08T11:00:00.000Z",
    end: "2026-01-08T13:00:00.000Z",
  }, "2026-01-08T13:00:00.000Z");
  const base = {
    signals: [vmSignal],
    outcomes: [e1, e2],
    observations: [source],
    confirmationIdentityIds: new Set(["person_tibo_sottiaux"]),
    expectedExtractor,
    targetScope: cfg.target,
  };

  const atHalfPeriod = featureVectorAt({
    ...base,
    knowledgeCutoff: "2026-01-12T00:00:00.000Z",
    targetTime: "2026-01-12T00:00:00.000Z", // 84h after last midpoint
  }).features.renewal_periodic_kernel;
  const atFullPeriod = featureVectorAt({
    ...base,
    knowledgeCutoff: "2026-01-15T12:00:00.000Z",
    targetTime: "2026-01-15T12:00:00.000Z", // 168h after last midpoint
  }).features.renewal_periodic_kernel;
  const withNone = featureVectorAt({
    ...base,
    outcomes: [],
    knowledgeCutoff: "2026-01-15T12:00:00.000Z",
    targetTime: "2026-01-15T12:00:00.000Z",
  }).features.renewal_periodic_kernel;

  assert.equal(withNone, 0);
  assert.ok(Math.abs(atHalfPeriod - Math.exp(-4)) < 1e-12);
  assert.ok(Math.abs(atFullPeriod - 1.0) < 1e-12);
});

test("SYNTHETIC_REPLAY preserves post-reprocess revision>1 causal clocks without loosening ARCHIVE_REPLAY", () => {
  const reprocessedConfirmed = {
    record_id: "out_reproc",
    revision: 2,
    supersedes: "out_reproc@1",
    created_at: "2026-07-25T12:00:00.000Z",
    data: {
      status: "confirmed",
      known_at: "2026-07-25T12:00:00.000Z",
      replay_available_at: null,
      occurred_time_range: {
        start: "2026-07-01T03:00:00.000Z",
        end: "2026-07-01T04:00:00.000Z",
      },
    },
  };
  const confirmedRev1 = {
    record_id: "out_cancel",
    revision: 1,
    supersedes: null,
    created_at: "2026-07-01T04:00:00.000Z",
    data: {
      status: "confirmed",
      known_at: "2026-07-01T04:00:00.000Z",
      replay_available_at: "2026-07-01T04:00:00.000Z",
      occurred_time_range: {
        start: "2026-07-01T03:00:00.000Z",
        end: "2026-07-01T04:00:00.000Z",
      },
    },
  };
  const reprocessedCancelledWithStaleReplay = {
    record_id: "out_cancel",
    revision: 2,
    supersedes: "out_cancel@1",
    created_at: "2026-07-26T12:00:00.000Z",
    data: {
      status: "cancelled",
      known_at: "2026-07-26T12:00:00.000Z",
      replay_available_at: "2026-07-01T04:00:00.000Z",
      occurred_time_range: {
        start: "2026-07-01T03:00:00.000Z",
        end: "2026-07-01T04:00:00.000Z",
      },
    },
  };

  assert.equal(
    outcomeAvailableAt(reprocessedConfirmed, AS_OF_MODE.LIVE),
    "2026-07-25T12:00:00.000Z",
  );
  assert.equal(
    outcomeAvailableAt(reprocessedConfirmed, AS_OF_MODE.ARCHIVE_REPLAY),
    "2026-07-25T12:00:00.000Z",
  );
  assert.equal(
    outcomeAvailableAt(reprocessedConfirmed, AS_OF_MODE.SYNTHETIC_REPLAY),
    "2026-07-01T04:00:00.000Z",
  );
  // Later cancelled revision with stale replay_available_at stays at known_at
  // and must not erase confirmed rev 1 before rev 2's known_at.
  assert.equal(
    outcomeAvailableAt(reprocessedCancelledWithStaleReplay, AS_OF_MODE.SYNTHETIC_REPLAY),
    "2026-07-26T12:00:00.000Z",
  );
  assert.equal(
    latestOutcomesAsOf(
      [confirmedRev1, reprocessedCancelledWithStaleReplay],
      "2026-07-02T00:00:00.000Z",
      AS_OF_MODE.SYNTHETIC_REPLAY,
    )[0].data.status,
    "confirmed",
  );
  assert.equal(
    latestOutcomesAsOf(
      [confirmedRev1, reprocessedCancelledWithStaleReplay],
      "2026-07-26T12:00:00.000Z",
      AS_OF_MODE.SYNTHETIC_REPLAY,
    )[0].data.status,
    "cancelled",
  );

  // Eligible rev-1 single-ref signal backdates to provenance.first_seen_at in SYNTHETIC_REPLAY.
  const eligibleRev1Signal = {
    record_id: "sig_single",
    revision: 1,
    supersedes: null,
    created_at: "2026-07-25T12:00:00.000Z",
    data: {
      available_at: "2026-07-25T12:00:00.000Z",
      observation_refs: [{ record_id: "obs_1", revision: 1 }],
      provenance: {
        first_seen_at: "2026-07-01T04:05:00.000Z",
        source_published_at: "2026-07-01T03:00:00.000Z",
      },
    },
  };
  const cutoff = "2026-07-02T00:00:00.000Z";
  assert.equal(latestSignalsAsOf([eligibleRev1Signal], cutoff, AS_OF_MODE.LIVE).length, 0);
  assert.equal(latestSignalsAsOf([eligibleRev1Signal], cutoff, AS_OF_MODE.ARCHIVE_REPLAY).length, 0);
  const projected = latestSignalsAsOf([eligibleRev1Signal], cutoff, AS_OF_MODE.SYNTHETIC_REPLAY);
  assert.equal(projected.length, 1);
  assert.equal(projected[0].data.available_at, "2026-07-01T04:05:00.000Z");
  assert.equal(
    latestSignalsAsOf([eligibleRev1Signal], "2026-07-01T03:30:00.000Z", AS_OF_MODE.SYNTHETIC_REPLAY).length,
    0,
  );

  // Multi-ref context signals, edited obs@2 refs, withdrawal revisions, and non-confirmed reset_review must NOT backdate.
  const multiRefSignal = {
    ...eligibleRev1Signal,
    record_id: "sig_multi",
    data: {
      ...eligibleRev1Signal.data,
      observation_refs: [
        { record_id: "obs_1", revision: 1 },
        { record_id: "obs_parent", revision: 1 },
      ],
    },
  };
  const editedRefSignal = {
    ...eligibleRev1Signal,
    record_id: "sig_edited_obs",
    data: {
      ...eligibleRev1Signal.data,
      observation_refs: [{ record_id: "obs_1", revision: 2 }],
    },
  };
  const withdrawalRev2 = {
    ...eligibleRev1Signal,
    record_id: "sig_single",
    revision: 2,
    supersedes: "sig_single@1",
    data: {
      ...eligibleRev1Signal.data,
      extraction: { reset_review: { decision: "pending" } },
    },
  };
  assert.equal(latestSignalsAsOf([multiRefSignal], cutoff, AS_OF_MODE.SYNTHETIC_REPLAY).length, 0);
  assert.equal(latestSignalsAsOf([editedRefSignal], cutoff, AS_OF_MODE.SYNTHETIC_REPLAY).length, 0);
  assert.equal(
    latestSignalsAsOf([eligibleRev1Signal, withdrawalRev2], cutoff, AS_OF_MODE.SYNTHETIC_REPLAY)[0].revision,
    1,
  );

  // Edited observations (rev > 1) must use fetched_at/created_at rather than preserved first_seen_at.
  const obsRev2 = {
    record_id: "obs_edited",
    revision: 2,
    created_at: "2026-07-25T12:00:00.000Z",
    data: {
      first_seen_at: "2026-07-01T03:00:00.000Z",
      fetched_at: "2026-07-25T12:00:00.000Z",
    },
  };
  assert.equal(latestObservationsAsOf([obsRev2], cutoff, AS_OF_MODE.SYNTHETIC_REPLAY).length, 0);
  assert.equal(
    latestObservationsAsOf([obsRev2], "2026-07-25T12:00:00.000Z", AS_OF_MODE.SYNTHETIC_REPLAY).length,
    1,
  );
});

test("SYNTHETIC_REPLAY projects effective available_at so a 12:00 contradiction overrides a reprocessed 10:00 support", () => {
  const cfg = modelConfig();
  const expectedExtractor = extractorContract(cfg);
  const supportObs = observation("obs_sup", {
    publishedAt: "2026-07-01T10:00:00.000Z",
    firstSeenAt: "2026-07-01T10:00:00.000Z",
  });
  const contraObs = observation("obs_con", {
    publishedAt: "2026-07-01T12:00:00.000Z",
    firstSeenAt: "2026-07-01T12:00:00.000Z",
  });
  const baseSupport = signal("sig_sup", supportObs, {
    availableAt: "2026-07-01T10:00:00.000Z",
    phase: "scheduled",
    stance: "supports",
    assertedTimeRange: {
      start: "2026-07-01T18:00:00.000Z",
      end: "2026-07-01T21:00:00.000Z",
    },
    expectedExtractor,
  });
  const supportReprocessedLater = {
    ...baseSupport,
    revision: 1,
    supersedes: null,
    created_at: "2026-12-28T00:00:00.000Z",
    data: {
      ...baseSupport.data,
      available_at: "2026-12-28T00:00:00.000Z",
      provenance: {
        ...baseSupport.data.provenance,
        first_seen_at: "2026-07-01T10:00:00.000Z",
      },
    },
  };
  const contradiction = signal("sig_con", contraObs, {
    availableAt: "2026-07-01T12:00:00.000Z",
    phase: "scheduled",
    stance: "contradicts",
    assertedTimeRange: {
      start: "2026-07-01T18:00:00.000Z",
      end: "2026-07-01T21:00:00.000Z",
    },
    expectedExtractor,
  });

  const selected = selectAuthorityTimingSignalAsOf({
    signals: [supportReprocessedLater, contradiction],
    observations: [supportObs, contraObs],
    outcomes: [],
    config: cfg,
    knowledgeCutoff: "2026-07-01T14:00:00.000Z",
    horizonStart: "2026-07-01T14:00:00.000Z",
    asOfMode: AS_OF_MODE.SYNTHETIC_REPLAY,
  });
  assert.equal(selected, null, "12:00 contradiction must override 10:00 reprocessed support");
});

test("assertPortableModel rejects portable model stamped with a pre-upgrade model_contract_hash", () => {
  const cfg = modelConfig();
  const currentHash = modelContractHash(cfg);
  const oldHash = hashLabel({ legacy: "pre-pacific-dst-utc-contract" });
  assert.notEqual(currentHash, oldHash);
  const model = buildPortableRidgeModel({
    weights: new Array(FEATURE_NAMES.length + 1).fill(0),
    means: new Array(FEATURE_NAMES.length).fill(0),
    scales: new Array(FEATURE_NAMES.length).fill(1),
    feature_names: FEATURE_NAMES,
    feature_schema_version: cfg.feature_schema_version,
    model_contract_hash: oldHash,
    config_hash: cfg.config_hash,
    training_cutoff: "2026-07-01T00:00:00.000Z",
    trained_at: "2026-07-01T00:00:00.000Z",
    lambda: cfg.model.lambda,
    standardized_feature_clip: cfg.model.standardized_feature_clip,
  });
  assert.throws(
    () => assertPortableModel(model, { modelContractHash: currentHash }),
    /contract/i,
  );
});
