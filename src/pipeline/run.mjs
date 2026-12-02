import { XProvider } from "../providers/x-provider.mjs";
import { XSearchGatewayProvider } from "../providers/x-search-gateway-provider.mjs";
import { HistoricalMonitorProvider } from "../providers/historical-monitor-provider.mjs";
import { RsshubXProvider } from "../providers/rsshub-x-provider.mjs";
import { reviewResetClaims } from "../semantic-assistance/reset-review.mjs";
import { normalizeNewObservations } from "./extract.mjs";
import { linkEventCandidates } from "./link.mjs";
import { buildImpactEpisodes } from "./impact-episodes.mjs";
import { adjudicateOutcomes } from "./outcomes.mjs";
import { requiredSourceProviderIds } from "../core/sources.mjs";
import {
  aggregateCoverageWaiting,
  normalizeProviderCoverageWaiting,
} from "../core/coverage-waiting.mjs";

function providerStateKey(name) {
  return `${name.replaceAll("_", "-")}-provider`;
}

export async function configuredCoverageWaiting(store, config, collection, now) {
  const requiredProviders = new Set(
    config.model.outcome_coverage_providers ?? [],
  );
  const collectionWaiting = Object.values(collection ?? {})
    .filter((entry) => entry?.required === true)
    .map((entry) => entry.coverage_waiting);
  const providerWaiting = await Promise.all(
    Object.entries(config.providers ?? {})
      .filter(([, provider]) =>
        provider &&
        typeof provider === "object" &&
        !Array.isArray(provider) &&
        provider.enabled
      )
      .map(async ([name]) => {
        const state = await store.readState(providerStateKey(name), {});
        const waiting = normalizeProviderCoverageWaiting(state.coverage_waiting);
        return waiting && requiredProviders.has(waiting.provider_id)
          ? waiting
          : null;
      }),
  );
  return aggregateCoverageWaiting(
    [...collectionWaiting, ...providerWaiting],
    { now },
  );
}

export async function processRecords(store, config, { now = new Date() } = {}) {
  const normalized = await normalizeNewObservations(store, config, { now });
  const resetReview = await reviewResetClaims(store, config, { now });
  const processedAt = resetReview.completed_at
    ? new Date(Math.max(new Date(now).getTime(), Date.parse(resetReview.completed_at)))
    : now;
  const impactEpisodes = await buildImpactEpisodes(store, config, {
    asOf: processedAt,
  });
  const linked = await linkEventCandidates(store, config, { asOf: processedAt });
  const outcomes = await adjudicateOutcomes(store, config, { now: processedAt });
  return { normalized, resetReview, impactEpisodes, linked, outcomes };
}

export async function collectConfiguredProviders(store, config, {
  instances = {},
  requiredOnly = false,
} = {}) {
  const collections = {};
  const requiredProviders = new Set(
    requiredSourceProviderIds(config) ?? config.model.outcome_coverage_providers ?? [],
  );
  const descriptors = [];
  const addProvider = (name, providerName, provider, { mutatesCoverage = false } = {}) => {
    descriptors.push({
      name,
      providerName,
      provider,
      required: requiredProviders.has(providerName),
      mutatesCoverage,
    });
  };
  const collectProvider = async ({ name, providerName, provider, required }) => {
    try {
      const providerResult = await provider.collect(store);
      collections[name] = {
        ok: true,
        fetched: true,
        required,
        provider: providerName,
        ...providerResult,
      };
    } catch (error) {
      collections[name] = {
        ok: false,
        fetched: false,
        required,
        provider: providerName,
        error: error.message,
      };
    }
  };
  if (config.providers.x.enabled) {
    addProvider(
      "x",
      "x",
      instances.x ?? new XProvider({ config: config.providers.x, target: config.target }),
      { mutatesCoverage: true },
    );
  }
  if (config.providers.x_search_gateway.enabled) {
    const provider = instances.x_search_gateway ?? new XSearchGatewayProvider({
      config: config.providers.x_search_gateway,
    });
    addProvider(
      "x_search_gateway",
      provider.providerName,
      provider,
    );
  }
  if (config.providers.rsshub_x_timeline.enabled) {
    const provider = instances.rsshub_x_timeline ?? new RsshubXProvider({
      config: config.providers.rsshub_x_timeline,
    });
    addProvider(
      "rsshub_x_timeline",
      provider.providerName,
      provider,
    );
  }
  if (config.providers.historical_monitor.enabled) {
    const provider = instances.historical_monitor ?? new HistoricalMonitorProvider({
      config: config.providers.historical_monitor,
      target: config.target,
      outcomeDefinition: config.outcome_definition,
      evidencePolicy: config.live_evidence_policy,
    });
    addProvider(
      "historical_monitor",
      provider.providerName,
      provider,
      { mutatesCoverage: true },
    );
  }
  const required = descriptors.filter((descriptor) => descriptor.required);
  const optionalCoverage = descriptors.filter((descriptor) =>
    !descriptor.required && descriptor.mutatesCoverage
  );
  const optionalContext = descriptors.filter((descriptor) =>
    !descriptor.required && !descriptor.mutatesCoverage
  );
  for (const descriptor of required) await collectProvider(descriptor);
  if (!requiredOnly) {
    for (const descriptor of optionalCoverage) await collectProvider(descriptor);
    await Promise.all(optionalContext.map(collectProvider));
  }
  return Object.keys(collections).length > 0 ? collections : null;
}
