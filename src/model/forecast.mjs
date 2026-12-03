import { createRecord, producer } from "../core/records.mjs";
import { assertCanonicalRecord } from "../core/validate-record.mjs";
import {
  FORECAST_PRODUCER_NAME,
  FORECAST_PRODUCER_VERSION,
} from "../core/prediction-contract.mjs";
import { addHours, ceilHour, clamp, halfOpenRange, HOUR_MS, toUtcIso } from "../core/time.mjs";
import { extractorContract } from "../core/extractor-contract.mjs";
import { confirmationIdentityIds } from "../core/sources.mjs";
import {
  FEATURE_NAMES,
  buildInMemoryForecastFeatures,
  dataQualityScore,
  featureVectorForPreparedTarget,
  featuresToArray,
  prepareAsOfFeatureContext,
} from "./features.mjs";
import { assertModelCompatibility } from "./logistic-hazard.mjs";
import {
  assertPortableModel,
  isPortableModel,
  predictAnyModelHazard,
} from "./portable-model.mjs";
import { modelContractHash } from "./contract.mjs";
import {
  conditionAuthorityTimingHazards,
  latestRecurrenceAnchorAsOf,
  selectAuthorityTimingSignalAsOf,
} from "./authority-timing.mjs";
import {
  conditionPostOutcomeRefractoryHazards,
} from "./post-outcome-refractory.mjs";
import { assessLiveForecastPromotionGuard } from "./live-forecast-guard.mjs";

const MODEL_VALIDATION_STATUSES = new Set(["provisional", "validated"]);

export function deriveProbabilitySlots(hazardEntries, {
  publishedSlotCount = hazardEntries.length,
  rollingHours = 4,
} = {}) {
  if (!Number.isInteger(publishedSlotCount) || publishedSlotCount < 1 ||
      publishedSlotCount > hazardEntries.length) {
    throw new RangeError("Published slot count must fit inside the hazard entries");
  }
  let survival = 1;
  const survivalByEnd = [];
  const slots = hazardEntries.map((entry) => {
    const hazard = clamp(entry.hazard, 0, 1);
    const firstResetProbability = survival * hazard;
    survival *= 1 - hazard;
    survivalByEnd.push(survival);
    return {
      start: entry.start,
      end: entry.end,
      hazard,
      first_reset_probability: firstResetProbability,
      reset_by_end_probability: 1 - survival,
      rolling_4h_probability: null,
      epistemic_interval_80: Array.isArray(entry.interval80)
        ? entry.interval80.map((value) => clamp(value, 0, 1))
        : null,
    };
  });
  for (let index = 0; index < publishedSlotCount; index += 1) {
    if (index + rollingHours > slots.length) continue;
    let rollingSurvival = 1;
    for (let offset = 0; offset < rollingHours; offset += 1) {
      rollingSurvival *= 1 - slots[index + offset].hazard;
    }
    slots[index].rolling_4h_probability = 1 - rollingSurvival;
  }
  return {
    slots: slots.slice(0, publishedSlotCount),
    noResetProbability: survivalByEnd[publishedSlotCount - 1],
  };
}

function assertCompatibleForecastModel(model, config) {
  if (isPortableModel(model)) {
    assertPortableModel(model, {
      featureNames: FEATURE_NAMES,
      featureSchemaVersion: config.feature_schema_version,
      modelContractHash: modelContractHash(config),
      requireConverged: true,
    });
    return;
  }
  assertModelCompatibility(model, {
    featureNames: FEATURE_NAMES,
    featureSchemaVersion: config.feature_schema_version,
    modelContractHash: modelContractHash(config),
    requireConverged: true,
  });
}

/**
 * Millisecond-scale in-memory 168-slot forecast generation using the active
 * portable model (ridge_logistic_hazard/1 or mlp_tabular_hazard/1).
 * Never writes feature_snapshot.jsonl or prediction.jsonl.
 */
export async function generateInMemoryForecast(store, config, {
  model = null,
  validationStatus = null,
  knowledgeCutoff = new Date(),
  horizonStart = null,
  clock = () => new Date(),
  inMemoryFeatures = null,
  signals: preloadedSignals = null,
  outcomes: preloadedOutcomes = null,
  observations: preloadedObservations = null,
  coverageAssertionRecords: preloadedCoverage = null,
  providerStates = null,
  enforceGuard = true,
  assessGuard = assessLiveForecastPromotionGuard,
} = {}) {
  const activeModel = model ?? await store.readModel("active-model");
  if (!activeModel) {
    throw new Error("No active model is available at models/active-model.json");
  }
  assertCompatibleForecastModel(activeModel, config);
  const resolvedValidationStatus =
    validationStatus ?? activeModel.validation_status ?? "provisional";
  if (!MODEL_VALIDATION_STATUSES.has(resolvedValidationStatus)) {
    throw new TypeError("Forecast model validation status must be provisional or validated");
  }
  const cutoff = new Date(knowledgeCutoff);
  if (Number.isNaN(cutoff.getTime())) throw new TypeError("Invalid forecast knowledge cutoff");
  let firstTarget = horizonStart === null ? ceilHour(cutoff) : new Date(horizonStart);
  if (Number.isNaN(firstTarget.getTime())) throw new TypeError("Invalid forecast horizon start");
  if (firstTarget.getTime() < cutoff.getTime() || ceilHour(firstTarget).getTime() !== firstTarget.getTime()) {
    throw new RangeError("Forecast horizon start must be an hourly boundary at or after knowledge cutoff");
  }
  let issued = new Date(clock());
  if (Number.isNaN(issued.getTime())) throw new TypeError("Forecast clock returned an invalid time");
  if (issued.getTime() < cutoff.getTime()) {
    throw new RangeError("Forecast issued_at cannot precede its knowledge cutoff");
  }
  if (issued.getTime() > firstTarget.getTime()) firstTarget = ceilHour(issued);

  let built = null;
  for (let attempt = 0; attempt < 4; attempt += 1) {
    built = inMemoryFeatures?.slots?.[0]?.target?.start === firstTarget.toISOString()
      ? inMemoryFeatures
      : await buildInMemoryForecastFeatures(store, config, {
          knowledgeCutoff: cutoff,
          horizonStart: firstTarget,
          horizonHours: 168,
          signals: preloadedSignals,
          outcomes: preloadedOutcomes,
          observations: preloadedObservations,
          coverageAssertionRecords: preloadedCoverage,
          providerStates,
        });
    issued = new Date(clock());
    if (Number.isNaN(issued.getTime())) throw new TypeError("Forecast clock returned an invalid time");
    if (issued.getTime() < cutoff.getTime()) {
      throw new RangeError("Forecast issued_at cannot precede its knowledge cutoff");
    }
    if (issued.getTime() <= firstTarget.getTime()) break;
    firstTarget = ceilHour(issued);
    built = null;
  }
  if (!built || issued.getTime() > firstTarget.getTime()) {
    throw new Error("Forecast computation repeatedly crossed its next hourly horizon boundary");
  }

  let guardDecision = null;
  if (enforceGuard && config.model?.live_forecast_promotion_guard?.enabled === true) {
    guardDecision = await assessGuard({
      candidate: activeModel,
      previous: null,
      snapshots: built.slots,
      policy: config.model.live_forecast_promotion_guard,
    });
    if (!guardDecision.passed) {
      return {
        prediction: null,
        blocked: true,
        guard_decision: guardDecision,
        feature_summary: built.featureSummary,
      };
    }
  }

  const hazardEntries = built.slots.map((slot) => {
    const predicted = predictAnyModelHazard(activeModel, slot.row);
    if (!Number.isFinite(predicted.probability) || predicted.probability < 0 || predicted.probability > 1) {
      throw new Error(`Model produced invalid hazard at slot ${slot.slot_index}`);
    }
    return {
      start: slot.target.start,
      end: slot.target.end,
      hazard: predicted.probability,
      interval80: predicted.interval80,
    };
  });

  const refractory = conditionPostOutcomeRefractoryHazards({
    hazardEntries,
    signals: built.signals,
    observations: built.observations,
    outcomes: built.outcomes,
    config,
    knowledgeCutoff: cutoff,
  });

  // Match offline dataset-export allocation when an active authority window
  // straddles the 168-hour published forecast boundary so online and offline
  // tempered-baseline conditioning stay bit-for-bit aligned.
  let allocationHazardEntries = refractory.hazardEntries;
  const selectedAuthority = selectAuthorityTimingSignalAsOf({
    signals: built.signals,
    observations: built.observations,
    outcomes: built.outcomes,
    config,
    knowledgeCutoff: cutoff,
    horizonStart: firstTarget,
  });
  const assertedEndMs = Date.parse(
    selectedAuthority?.data?.claim?.asserted_time_range?.end,
  );
  const publishedEndMs = Date.parse(hazardEntries.at(-1).end);
  if (Number.isFinite(assertedEndMs) && assertedEndMs > publishedEndMs) {
    const endOffset = Math.ceil((assertedEndMs - firstTarget.getTime()) / HOUR_MS);
    const allocContext = built.context ?? prepareAsOfFeatureContext({
      config,
      knowledgeCutoff: cutoff,
      signals: built.signals,
      outcomes: built.outcomes,
      observations: built.observations,
      confirmationIdentityIds: confirmationIdentityIds(config),
      expectedExtractor: extractorContract(config),
      targetScope: config.target,
      authorityTimingPolicy: config.model.authority_timing,
      evidenceCarryoverPolicy: config.model.evidence_carryover,
      outcomeCoverageProviders: new Set(config.model.outcome_coverage_providers),
    });
    const extraRawEntries = [];
    for (let offset = hazardEntries.length; offset < endOffset; offset += 1) {
      const slotStart = addHours(firstTarget, offset);
      const slotEnd = addHours(slotStart, 1);
      const vector = featureVectorForPreparedTarget(allocContext, slotStart);
      const predicted = predictAnyModelHazard(
        activeModel,
        featuresToArray(vector.features),
      );
      if (
        !Number.isFinite(predicted.probability) ||
        predicted.probability < 0 ||
        predicted.probability > 1
      ) {
        throw new Error(`Model produced invalid allocation hazard at slot ${offset}`);
      }
      extraRawEntries.push({
        start: toUtcIso(slotStart),
        end: toUtcIso(slotEnd),
        hazard: predicted.probability,
        interval80: predicted.interval80,
      });
    }
    if (extraRawEntries.length > 0) {
      const extraRefractory = conditionPostOutcomeRefractoryHazards({
        hazardEntries: extraRawEntries,
        signals: built.signals,
        observations: built.observations,
        outcomes: built.outcomes,
        config,
        knowledgeCutoff: cutoff,
      });
      allocationHazardEntries = [
        ...refractory.hazardEntries,
        ...extraRefractory.hazardEntries,
      ];
    }
  }

  const conditioned = conditionAuthorityTimingHazards({
    hazardEntries: refractory.hazardEntries,
    allocationHazardEntries,
    signals: built.signals,
    observations: built.observations,
    outcomes: built.outcomes,
    config,
    knowledgeCutoff: cutoff,
  });
  const probabilities = deriveProbabilitySlots(conditioned.hazardEntries);
  const recurrenceAnchor = latestRecurrenceAnchorAsOf({
    signals: built.signals,
    observations: built.observations,
    outcomes: built.outcomes,
    config,
    knowledgeCutoff: cutoff,
  });

  const qualityScore = built.slots.reduce(
    (sum, slot) => sum + dataQualityScore(slot),
    0,
  ) / built.slots.length;
  const signalsById = new Map(
    built.signals.map((signal) => [signal.record_id, signal]),
  );
  const sourceGroups = new Set();
  for (const ref of built.sourceRecordRefs) {
    const group = signalsById.get(ref.record_id)?.data?.provenance?.independence_group_id;
    if (group) sourceGroups.add(group);
  }
  const trainingDataHash = String(activeModel.training_data_hash ?? "").startsWith("sha256:")
    ? activeModel.training_data_hash
    : `sha256:${activeModel.training_data_hash}`;

  const record = createRecord({
    recordType: "prediction",
    naturalKey: `${activeModel.model_version}:${activeModel.artifact_hash}:${resolvedValidationStatus}:${cutoff.toISOString()}:${firstTarget.toISOString()}`,
    createdAt: issued,
    producer: producer(
      FORECAST_PRODUCER_NAME,
      FORECAST_PRODUCER_VERSION,
      {
        model_version: activeModel.model_version,
        feature_schema_version: config.feature_schema_version,
      },
    ),
    data: {
      issued_at: issued.toISOString(),
      knowledge_cutoff: cutoff.toISOString(),
      event_process: "first_reset",
      scope: config.target,
      horizon: halfOpenRange(
        built.slots[0].target.start,
        built.slots.at(-1).target.end,
        "hour",
      ),
      base_slot: "PT1H",
      display_horizon: "PT4H",
      slots: probabilities.slots,
      no_reset_probability: probabilities.noResetProbability,
      post_outcome_refractory: refractory.metadata,
      authority_conditioning: conditioned.metadata,
      recurrence_anchor: recurrenceAnchor,
      data_quality: {
        score: clamp(qualityScore, 0, 1),
        provider_coverage: built.slots[0].data_quality.provider_coverage,
        outcome_sample_count: built.slots[0].data_quality.outcome_sample_count,
        sample_sufficiency: built.slots[0].data_quality.sample_sufficiency,
        independent_evidence_groups: sourceGroups.size,
      },
      feature_summary: built.featureSummary,
      model: {
        family: activeModel.family,
        ...(activeModel.architecture ? { architecture: activeModel.architecture } : {}),
        version: activeModel.model_version,
        artifact_hash: activeModel.artifact_hash,
        model_contract_hash: activeModel.model_contract_hash,
        validation_status: resolvedValidationStatus,
        training_cutoff: activeModel.training_cutoff,
        calibrator_version: activeModel.calibrator_version ?? null,
        training_data_hash: trainingDataHash,
        ...(activeModel.compute_backend ? { compute_backend: activeModel.compute_backend } : {}),
      },
    },
  });
  assertCanonicalRecord(record);
  return {
    prediction: record,
    blocked: false,
    guard_decision: guardDecision,
    feature_summary: built.featureSummary,
    slots_features: built.slots,
  };
}

export async function issueForecast(store, config, options = {}) {
  const result = await generateInMemoryForecast(store, config, options);
  if (result.blocked) {
    throw new Error(
      `Online forecast guard blocked forecast issuance: ${result.guard_decision?.blockers?.join(", ")}`,
    );
  }
  return result;
}
