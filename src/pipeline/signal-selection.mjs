function compareVersion(left, right) {
  return String(left ?? "").localeCompare(String(right ?? ""), undefined, {
    numeric: true,
    sensitivity: "base",
  });
}

function compareSignalRank(left, right) {
  const leftRef = left.data.observation_refs[0];
  const rightRef = right.data.observation_refs[0];
  if (leftRef.revision !== rightRef.revision) return leftRef.revision - rightRef.revision;
  const created = left.created_at.localeCompare(right.created_at);
  if (created !== 0) return created;
  if (left.record_id === right.record_id && left.revision !== right.revision) {
    return left.revision - right.revision;
  }
  const model = compareVersion(left.data.extraction.model_version, right.data.extraction.model_version);
  if (model !== 0) return model;
  const prompt = compareVersion(left.data.extraction.prompt_version, right.data.extraction.prompt_version);
  if (prompt !== 0) return prompt;
  const reviewRank = Number(Boolean(left.data.extraction.reset_review)) -
    Number(Boolean(right.data.extraction.reset_review));
  if (reviewRank !== 0) return reviewRank;
  if (left.revision !== right.revision) return left.revision - right.revision;
  return String(left.record_id).localeCompare(String(right.record_id));
}

function isProviderDiagnostic(signal) {
  const provenance = signal.data.provenance ?? {};
  return provenance.source_identity_id == null &&
    provenance.source_published_at == null &&
    provenance.canonical_source_url == null &&
    String(provenance.root_evidence_id ?? "").includes(":health-");
}

export function isUpcomingCompanionSignal(signal) {
  return String(signal?.data?.provenance?.root_evidence_id ?? "").endsWith(":upcoming");
}

function currentSignals(signals) {
  const maxRevisionByObsId = new Map();
  for (const signal of signals) {
    const ref = signal.data.observation_refs[0];
    if (!ref?.record_id) continue;
    const prev = maxRevisionByObsId.get(ref.record_id) ?? -Infinity;
    if (ref.revision > prev) maxRevisionByObsId.set(ref.record_id, ref.revision);
  }
  const selected = new Map();
  for (const signal of signals) {
    const ref = signal.data.observation_refs[0];
    const observationId = ref?.record_id;
    if (!observationId) continue;
    if (ref.revision < maxRevisionByObsId.get(observationId)) continue;
    const slotKey = `${observationId}:${isUpcomingCompanionSignal(signal) ? "upcoming" : "primary"}`;
    const previous = selected.get(slotKey);
    if (!previous || compareSignalRank(previous, signal) < 0) selected.set(slotKey, signal);
  }
  return [...selected.values()].filter((signal) => !isProviderDiagnostic(signal));
}

export function selectCurrentSignals(signals, { includeIneligible = false } = {}) {
  return currentSignals(signals).filter((signal) =>
    includeIneligible || signal.data.provenance?.feature_eligible !== false
  );
}

export function selectCurrentRelevantSignals(signals) {
  return currentSignals(signals).filter((signal) =>
    signal.data.extraction?.relevance?.decision === "relevant"
  );
}
