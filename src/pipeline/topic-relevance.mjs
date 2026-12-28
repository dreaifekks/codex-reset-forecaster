import { hasNarrowAuthorityResetScope } from "../core/authority-reply.mjs";

export const TOPIC_RELEVANCE_POLICY_VERSION = "reset-topic-relevance/7";

const TARGET_PRODUCT_TERMS = /\b(?:codex(?:er|ers|ing)?|chatgpt\s+work)\b/i;
const TARGET_AUTHORITY_ALIAS_TERMS = /(?:\/fast\b|\bultra\b|\b(?:gpt-6(?:\.\d+)?\s+astra|merry\s+gpt-6(?:\.\d+)?(?:\s+astra)?|(?:hi|happy)\s+(?:gpt-6(?:\.\d+)?\s+)?astra(?:\s+(?:users?|day))?|3x\s+usage\s+for\s+gpt-6(?:\.\d+)?\s+astra)\b)/i;
const CODEX_PRODUCT_TERMS = /\bcodex(?:er|ers|ing)?\b/i;
const CHATGPT_WORK_PRODUCT_TERMS = /\bchatgpt\s+work\b/i;
const ECOSYSTEM_PRODUCT_TERMS =
  /\b(?:anthropic|claude(?:\s+code)?|opus|sonnet|haiku|gemini|google\s+ai|deepmind|xai|grok|deepseek|mistral)\b/i;
const NAMED_PRODUCT_PATTERN = String.raw`(?:codex(?:er|ers|ing)?|chatgpt\s+work|anthropic|claude(?:\s+code)?|opus|sonnet|haiku|gemini|google\s+ai|deepmind|xai|grok|deepseek|mistral)`;
const QUOTA_TERMS = new RegExp([
  String.raw`\busage(?:\s+limits?)?\b`,
  String.raw`\brate[_\s-]?limits?\b`,
  String.raw`\bquotas?\b`,
  String.raw`\ballowances?\b`,
  String.raw`\b(?:monthly|weekly|hourly|daily|token|request)\s+(?:caps?|limits?)\b`,
  String.raw`\b(?:five|5)[-\s]?hour\s+limits?\b`,
].join("|"), "i");
const RESET_ACTION = /\b(?:reset(?:s|ting|ing|ted|ed)?|refill(?:s|ed|ing)?)\b/i;
const LIMIT_POLICY_ACTION = new RegExp([
  String.raw`\b(?:increase|raise|boost|expand|double|lift|suspend|remove|reduce|lower|cut|change)(?:s|d|ing)?\b`,
  String.raw`\b(?:roll(?:ed|ing)?\s+out|set)\b`,
].join("|"), "i");
const RELEASE_ACTION =
  /\b(?:officially\s+)?(?:launch(?:es|ed|ing)?|release(?:s|d|ing)?|announce(?:s|d|ment|ing)?|introduc(?:e|es|ed|ing)|roll(?:ed|ing)?\s+out|(?:now|generally)\s+available|available\s+(?:now|today))\b/i;
const RELEASE_VERB_PATTERN =
  String.raw`(?:launch(?:es|ed|ing)|release(?:s|d|ing)|announce(?:s|d|ing)|introduc(?:e|es|ed|ing)|roll(?:ed|ing)?\s+out|(?:now|generally)\s+available|available\s+(?:now|today))`;
const NAMED_RELEASE_ACTION = new RegExp([
  String.raw`${NAMED_PRODUCT_PATTERN}(?:[^.!?\n]|\.(?=\d)){0,36}\b${RELEASE_VERB_PATTERN}\b`,
  String.raw`\b${RELEASE_VERB_PATTERN}\b(?:[^.!?\n]|\.(?=\d)){0,36}${NAMED_PRODUCT_PATTERN}`,
].join("|"), "i");
const CREATION_WORKFLOW_LAUNCH =
  /\b(?:idea|startup|business|website|app|product)\b[^.!?\n]{0,32}\bto\s+launch\b/i;
const NON_RELEASE_LAUNCH_CONTEXT = new RegExp([
  String.raw`\b(?:on|at|during|after|before)\s+(?:app\s+|client\s+)?launch\b`,
  String.raw`\b(?:fail(?:s|ed|ing)?|unable|can(?:not|['’]t))\s+to\s+launch\b`,
].join("|"), "i");
const DEVELOPMENT_ACTION =
  /\b(?:commit(?:ted)?|merg(?:e|ed|ing)|deploy(?:ed|ing)?|ship(?:ped|ping)?|development|build(?:ing|s|t)?)\b/i;
const EXPERIENCE_ISSUE_TERMS = new RegExp([
  String.raw`\bbugs?\b`,
  String.raw`\bbroken\b`,
  String.raw`\bcrash(?:es|ed|ing)?\b`,
  String.raw`\bfail(?:s|ed|ing|ure)?\b`,
  String.raw`\berrors?\b`,
  String.raw`\bstuck\b`,
  String.raw`\bhang(?:s|ing)?\b`,
  String.raw`\bfreez(?:e|es|ing)\b`,
  String.raw`\bunusable\b`,
  String.raw`\bnot\s+work(?:ing)?\b`,
  String.raw`\bdoesn['’]?t\s+work\b`,
  String.raw`\bregress(?:ed|ion)?\b`,
  String.raw`\btimeouts?\b`,
  String.raw`\b(?:slow|slower|latency|laggy)\b`,
  String.raw`\busage\b[^.!?\n]{0,16}\bdrain(?:s|ed|ing)?\b`,
  String.raw`\b(?:mcp|tool(?:\s+call|\s+use|\s+execution)?|login|auth(?:entication)?|session)\b[^.!?\n]{0,48}\b(?:broken|fail(?:s|ed|ing)?|error|stuck|hang(?:s|ing)?|timeout|unavailable)\b`,
  String.raw`\b(?:lost|losing|corrupt(?:ed|ion)?)\b[^.!?\n]{0,36}\b(?:session|work|changes|context|state)\b`,
  String.raw`\b(?:security|privacy)\s+(?:incident|issue|bug|flaw|regression|vulnerabilit(?:y|ies))\b`,
  String.raw`\b(?:cve-\d{4}-\d+|exploit(?:ed|able)?|(?:authentication\s+)?credentials?|tokens?|secrets?|api\s+keys?|private\s+(?:customer\s+)?data)\b[^.!?\n]{0,48}\b(?:leak(?:s|ed|ing)?|expos(?:e|es|ed|ing|ure)|compromis(?:e|es|ed|ing))\b`,
  String.raw`\b(?:leak(?:s|ed|ing)?|expos(?:e|es|ed|ing|ure)|compromis(?:e|es|ed|ing))\b[^.!?\n]{0,48}\b(?:authentication\s+)?(?:credentials?|tokens?|secrets?|api\s+keys?|private\s+(?:customer\s+)?data)\b`,
  String.raw`\b(?:data|files?|changes?|work)\b[^.!?\n]{0,36}\b(?:loss|lost|corrupt(?:ed|ion)?|overwrit(?:e|ten)|truncat(?:ed|ion))\b`,
  String.raw`\b(?:lost|losing|corrupt(?:s|ed|ing|ion)?|overwrit(?:e|es|ten|ing)|truncat(?:e|es|ed|ing|ion))\b[^.!?\n]{0,48}\b(?:data|files?|changes?|work|workspace|repositor(?:y|ies)|repos?|projects?|sessions?|context|state)\b`,
  String.raw`\b(?:incompatib(?:le|ility)|compatibility\s+(?:issue|bug|regression)|version\s+mismatch)\b`,
  String.raw`\b(?:still|again|remains?|continues?|continuing)\b[^.!?\n]{0,48}\b(?:broken|failing|affected|unavailable|unusable|reproducible|crash(?:es|ing)?|hang(?:s|ing)?|corrupt(?:ed|ing)?|leak(?:s|ing)?)\b`,
].join("|"), "i");
const OBSERVED_EXPERIENCE_STATE = new RegExp([
  String.raw`\bbroken\b`,
  String.raw`\bcrash(?:es|ed|ing)?\b`,
  String.raw`\bfail(?:s|ed|ing|ure)?\b`,
  String.raw`\berrors?\b`,
  String.raw`\bstuck\b`,
  String.raw`\bhang(?:s|ing)?\b`,
  String.raw`\bfreez(?:e|es|ing)\b`,
  String.raw`\bunusable\b`,
  String.raw`\bnot\s+work(?:ing)?\b`,
  String.raw`\bdoesn['’]?t\s+work\b`,
  String.raw`\bregress(?:ed|ion)?\b`,
  String.raw`\btimeouts?\b`,
  String.raw`\b(?:slow|slower|latency|laggy)\b`,
  String.raw`\busage\b[^.!?\n]{0,16}\bdrain(?:s|ed|ing)?\b`,
  String.raw`\b(?:lost|losing|corrupt(?:ed|ion)?)\b`,
  String.raw`\b(?:security|privacy)\s+(?:incident|issue|bug|flaw|regression|vulnerabilit(?:y|ies))\b`,
  String.raw`\b(?:cve-\d{4}-\d+|exploit(?:ed|able)?|(?:authentication\s+)?credentials?|tokens?|secrets?|api\s+keys?|private\s+(?:customer\s+)?data)\b[^.!?\n]{0,48}\b(?:leak(?:s|ed|ing)?|expos(?:e|es|ed|ing|ure)|compromis(?:e|es|ed|ing))\b`,
  String.raw`\b(?:leak(?:s|ed|ing)?|expos(?:e|es|ed|ing|ure)|compromis(?:e|es|ed|ing))\b[^.!?\n]{0,48}\b(?:authentication\s+)?(?:credentials?|tokens?|secrets?|api\s+keys?|private\s+(?:customer\s+)?data)\b`,
  String.raw`\b(?:data|files?|changes?|work)\b[^.!?\n]{0,36}\b(?:loss|lost|corrupt(?:ed|ion)?|overwrit(?:e|ten)|truncat(?:ed|ion))\b`,
  String.raw`\b(?:lost|losing|corrupt(?:s|ed|ing|ion)?|overwrit(?:e|es|ten|ing)|truncat(?:e|es|ed|ing|ion))\b[^.!?\n]{0,48}\b(?:data|files?|changes?|work|workspace|repositor(?:y|ies)|repos?|projects?|sessions?|context|state)\b`,
  String.raw`\b(?:incompatib(?:le|ility)|compatibility\s+(?:issue|bug|regression)|version\s+mismatch)\b`,
].join("|"), "i");
const EXPERIENCE_RECOVERY_TERMS = new RegExp([
  String.raw`\bfix(?:ed|ing)?\b`,
  String.raw`\bpatch(?:ed|ing)?\b`,
  String.raw`\bresolved\b`,
  String.raw`\bworking\s+again\b`,
  String.raw`\bback\s+(?:online|to\s+normal|up)\b`,
  String.raw`\brecover(?:ed|ing|y)\b`,
  String.raw`\broll(?:ed|ing)?\s+back\b`,
  String.raw`\bworkaround\s+(?:is\s+)?available\b`,
].join("|"), "i");
const STRONG_INCIDENT_TERMS = new RegExp([
  String.raw`\bincidents?\b`,
  String.raw`\boutages?\b`,
  String.raw`\bdegrad(?:ed|ation)\b`,
  String.raw`\bunavailable\b`,
  String.raw`\bservice\s+disruption\b`,
  String.raw`\b(?:service|system|api)\s+(?:is\s+|was\s+)?down\b`,
  String.raw`\b(?:investigat|mitigat)(?:e|es|ed|ing|ion)\b`,
  String.raw`\brecover(?:ed|ing|y)\b`,
  String.raw`\busage\s+drain(?:s|ed|ing)?\b`,
].join("|"), "i");
const CAPACITY_OPERATION = new RegExp([
  String.raw`\bcapacity\s+(?:incident|issue|problem|constraint|shortage|degradation)\b`,
  String.raw`\bcapacity\s+(?:is|was|has\s+been)?\s*(?:restored|recovered|expanded|increased|constrained)\b`,
  String.raw`\b(?:add|restore|recover|expand|increase|scale)(?:s|d|ing)?\s+(?:service\s+)?capacity\b`,
].join("|"), "i");
const ERROR_SIGNATURE = new RegExp([
  String.raw`\bhttp\s*429\b`,
  String.raw`\b429\b`,
  String.raw`\bresource[_\s-]?exhausted\b`,
  String.raw`\b__?rate[_\s-]?limit__?\b`,
  String.raw`\brate[_\s-]?limit\s+(?:error|exception|response)\b`,
  String.raw`\b(?:monthly\s+cap|current\s+quota|quota|allowance)\s+(?:was\s+|is\s+)?exceeded\b`,
  String.raw`\bexceeded\s+(?:my|your|the|current)\s+(?:quota|allowance|limit)\b`,
].join("|"), "i");
const QUOTA_ANOMALY = new RegExp([
  String.raw`\b(?:reset|refill)(?:s|ting|ted)?\b[^.!?\n]{0,72}\b(?:still|yet|immediately|instantly)\b[^.!?\n]{0,72}\b(?:429|quota|limit|exhausted)\b`,
  String.raw`\b(?:429|quota|limit|exhausted)\b[^.!?\n]{0,72}\b(?:after|despite)\b[^.!?\n]{0,36}\b(?:reset|refill)\b`,
  String.raw`\b(?:usage|quota|allowance)\b[^.!?\n]{0,48}\b(?:vanish(?:es|ed|ing)?|wrong|incorrect|miscount(?:ed|ing)?)\b`,
  String.raw`\b(?:vanish(?:es|ed|ing)?|wrong|incorrect|miscount(?:ed|ing)?)\b[^.!?\n]{0,48}\b(?:usage|quota|allowance)\b`,
].join("|"), "i");
const PLATFORM_SCOPE_TERMS =
  /\b(?:all users|all paid users|all plans|platform[-\s]?wide|service[-\s]?wide|globally|widespread|across the (?:service|platform))\b/i;
const EXPLICIT_NON_CLAIM = new RegExp([
  String.raw`\bdoes\s+not\s+explicitly\s+state\b[^.!?]{0,100}\b(?:reset|limits?|quota)\b`,
  String.raw`\bnot\s+an?\s+(?:actual|explicit|confirmed)\b[^.!?]{0,80}\b(?:reset|limit|incident|release)\b`,
  String.raw`\bpossible\s+(?:reset|limit)\s+hint\b[^.!?]{0,80}\b(?:not\s+sure|does\s+not)\b`,
  String.raw`\btrying\b[^.!?]{0,80}\bnot\s+sure\b[^.!?]{0,80}\b(?:reset|limits?|quota)\b`,
].join("|"), "i");
const RELATED_REPLY_CUE = new RegExp([
  String.raw`\bsame\s+here\b`,
  String.raw`\bme\s+too\b`,
  String.raw`\b(?:can\s+)?confirm(?:ed)?\b`,
  String.raw`\b(?:i(?:'m|\s+am)|we(?:'re|\s+are))\s+(?:also\s+)?seeing\b`,
  String.raw`\b(?:still|also)\s+(?:seeing|happening|affected|broken|down|unavailable)\b`,
  String.raw`\b(?:not\s+)?fixed\s+(?:now|yet|for\s+me)\b`,
  String.raw`\b(?:works?|back|resolved|recovered)\s+(?:now|for\s+me)\b`,
].join("|"), "i");

function splitSegments(value) {
  return String(value ?? "")
    .split(/\n+|(?<=[.!?。！？])\s+/u)
    .map((segment) => segment.trim())
    .filter(Boolean);
}

function hasOperationalAction(segment) {
  return RESET_ACTION.test(segment) ||
    LIMIT_POLICY_ACTION.test(segment) ||
    RELEASE_ACTION.test(segment) ||
    DEVELOPMENT_ACTION.test(segment) ||
    EXPERIENCE_ISSUE_TERMS.test(segment) ||
    EXPERIENCE_RECOVERY_TERMS.test(segment) ||
    STRONG_INCIDENT_TERMS.test(segment) ||
    CAPACITY_OPERATION.test(segment);
}

function requestOrHypothetical(segment) {
  if (!hasOperationalAction(segment)) return false;
  if (
    TARGET_PRODUCT_TERMS.test(segment) &&
    OBSERVED_EXPERIENCE_STATE.test(segment)
  ) {
    return false;
  }
  return [
    /\bplease\b[^.!?]{0,100}\b(?:reset|refill|increase|raise|lift|release|launch)\b/i,
    /\b(?:reset|refill|increase|raise|lift|release|launch)\b[^.!?]{0,60}\bplease\b/i,
    /\b(?:can|could|would|will)\s+(?:you|we|they|openai|anthropic|google|xai)\b[^.!?]{0,100}\b(?:reset|refill|increase|raise|lift|release|launch)\b/i,
    /\bwhen\s+(?:will|can|could|would)\b[^.!?]{0,100}\b(?:reset|refill|increase|raise|lift|release|launch)\b/i,
    /\b(?:i|we)\s+(?:wish|hope)\b[^.!?]{0,100}\b(?:reset|refill|increase|raise|lift|release|launch)\b/i,
    /\b(?:i|we)\s+need\b[^.!?]{0,80}\b(?:reset|refill)\b/i,
    /\b(?:openai|anthropic|google|xai)\s+should\b[^.!?]{0,80}\b(?:reset|refill|increase|raise|lift|release|launch)\b/i,
    /\bwould\s+be\s+nice\s+if\b[^.!?]{0,100}\b(?:reset|refill|increase|raise|lift|release|launch)\b/i,
    /\b(?:reset|refill)\b[^.!?]{0,60}\bfor\s+(?:me|us)\b/i,
    /\bplease\b[^.!?]{0,80}\b(?:fix|repair)\b[^.!?]{0,80}\b(?:codex|chatgpt\s+work)\b/i,
    /\b(?:can|could|would|will)\s+you\b[^.!?]{0,80}\b(?:fix|repair)\b/i,
    /\bfeature\s+request\b/i,
  ].some((pattern) => pattern.test(segment));
}

function explicitPlatformOperation(segment) {
  if (!PLATFORM_SCOPE_TERMS.test(segment)) return false;
  return STRONG_INCIDENT_TERMS.test(segment) ||
    CAPACITY_OPERATION.test(segment) ||
    (QUOTA_TERMS.test(segment) && LIMIT_POLICY_ACTION.test(segment));
}

function individualQuotaError(segment) {
  return ERROR_SIGNATURE.test(segment) &&
    !explicitPlatformOperation(segment) &&
    !(TARGET_PRODUCT_TERMS.test(segment) && QUOTA_ANOMALY.test(segment));
}

function operationalMatch(segment) {
  const targetProduct = TARGET_PRODUCT_TERMS.test(segment);
  const ecosystemProduct = ECOSYSTEM_PRODUCT_TERMS.test(segment);
  if (!targetProduct && !ecosystemProduct) return null;

  const quotaReset = RESET_ACTION.test(segment) &&
    (QUOTA_TERMS.test(segment) || targetProduct);
  const limitPolicy = QUOTA_TERMS.test(segment) && LIMIT_POLICY_ACTION.test(segment);
  const targetIncident = targetProduct &&
    (STRONG_INCIDENT_TERMS.test(segment) || CAPACITY_OPERATION.test(segment));
  const targetExperience = targetProduct &&
    (
      EXPERIENCE_ISSUE_TERMS.test(segment) ||
      EXPERIENCE_RECOVERY_TERMS.test(segment) ||
      QUOTA_ANOMALY.test(segment)
    );
  const release = NAMED_RELEASE_ACTION.test(segment) &&
    !CREATION_WORKFLOW_LAUNCH.test(segment) &&
    !NON_RELEASE_LAUNCH_CONTEXT.test(segment);
  if (
    !quotaReset &&
    !limitPolicy &&
    !targetIncident &&
    !targetExperience &&
    !release
  ) return null;

  return {
    segment,
    reasonCode: targetExperience
      ? "target_experience_issue"
      : ecosystemProduct && release
        ? "competitive_model_release"
        : targetProduct
          ? "target_operational_claim"
          : "ecosystem_operational_claim",
  };
}

function terminalReason(segments) {
  if (segments.some((segment) => EXPLICIT_NON_CLAIM.test(segment))) {
    return "explicit_non_claim";
  }
  if (segments.some(requestOrHypothetical)) {
    return "request_or_hypothetical";
  }
  if (segments.some(individualQuotaError)) {
    return "individual_quota_error";
  }
  return null;
}

function operationalMatches(segments) {
  return segments
    .filter((segment) =>
      !requestOrHypothetical(segment) &&
      !individualQuotaError(segment) &&
      !EXPLICIT_NON_CLAIM.test(segment)
    )
    .map(operationalMatch)
    .filter(Boolean);
}

function targetProductTerms(targetProduct) {
  if (targetProduct === "codex") return CODEX_PRODUCT_TERMS;
  if (targetProduct === "chatgpt_work") return CHATGPT_WORK_PRODUCT_TERMS;
  return null;
}

function validContextReference(context) {
  const reference = contextReference(context);
  return reference &&
    typeof reference.record_id === "string" &&
    reference.record_id.trim().length > 0 &&
    Number.isInteger(reference.revision) &&
    reference.revision >= 1;
}

function validContextAvailability(context) {
  const availableAt = context?.available_at ?? null;
  return typeof availableAt === "string" &&
    Number.isFinite(Date.parse(availableAt));
}

function targetResetContextMatches(contexts, targetProduct) {
  const targetTerms = targetProductTerms(targetProduct);
  if (!targetTerms) return [];
  return (Array.isArray(contexts) ? contexts : [])
    .filter((context) =>
      contextRelation(context) === "reply_parent" &&
      validContextReference(context) &&
      validContextAvailability(context)
    )
    .flatMap((context) =>
      operationalMatches(splitSegments(contextText(context)))
        .filter((match) =>
          targetTerms.test(match.segment) &&
          RESET_ACTION.test(match.segment) &&
          PLATFORM_SCOPE_TERMS.test(match.segment) &&
          !hasNarrowAuthorityResetScope(match.segment)
        )
        .map((match) => ({ context, match }))
    );
}

function contextRelation(context) {
  const value = String(
    context?.relation_type ?? context?.relation ?? context?.type ?? "",
  ).toLowerCase();
  if (["quote", "quotes", "quoted"].includes(value)) return "quote";
  if (["reply", "parent", "replied_to"].includes(value)) return "reply_parent";
  return null;
}

function contextText(context) {
  return context?.text ??
    context?.content?.text ??
    context?.observation?.data?.content?.text ??
    "";
}

function contextReference(context) {
  if (context?.context_ref !== undefined) return context.context_ref;
  if (context?.observation_ref !== undefined) return context.observation_ref;
  if (context?.ref !== undefined) return context.ref;
  const observation = context?.observation;
  if (observation?.record_id && Number.isInteger(observation.revision)) {
    return {
      record_id: observation.record_id,
      revision: observation.revision,
    };
  }
  return null;
}

function uniqueReferences(references) {
  const selected = new Map();
  for (const reference of references.filter((value) => value !== null)) {
    const key = typeof reference === "string"
      ? `string:${reference}`
      : `object:${JSON.stringify(reference)}`;
    if (!selected.has(key)) selected.set(key, reference);
  }
  return [...selected.values()];
}

function result(decision, reasonCode, basis, matchedSegments = [], contextRefs = []) {
  return {
    decision,
    reason_code: reasonCode,
    basis,
    matched_segments: matchedSegments,
    context_refs: uniqueReferences(contextRefs),
  };
}

export function assessTopicRelevance({
  text = "",
  sourceRole = "unknown",
  contexts = [],
  hasUnresolvedContext = false,
  authorityReplyCommitment = null,
  authorityReplyTargetProduct = null,
  allowAuthorityImplicitCodexUpcoming = false,
} = {}) {
  const segments = splitSegments(text);
  const selfMatches = operationalMatches(segments);
  if (selfMatches.length > 0) {
    return result(
      "relevant",
      selfMatches[0].reasonCode,
      "self",
      selfMatches.map((match) => match.segment),
    );
  }
  const selfTerminalReason = terminalReason(segments);
  if (selfTerminalReason) {
    return result("irrelevant", selfTerminalReason, "self");
  }

  const authorityReplyContext = targetResetContextMatches(
    contexts,
    authorityReplyTargetProduct,
  );
  if (
    typeof authorityReplyCommitment === "string" &&
    authorityReplyCommitment.trim().length > 0 &&
    ["official", "product_lead", "product_team_member"].includes(sourceRole) &&
    authorityReplyContext.length > 0
  ) {
    return result(
      "relevant",
      "authority_reply_reset_commitment",
      "self",
      [authorityReplyCommitment.trim()],
      authorityReplyContext.map(({ context }) => contextReference(context)),
    );
  }

  if (
    ["official", "product_lead", "product_team_member"].includes(sourceRole) &&
    (
      allowAuthorityImplicitCodexUpcoming ||
      TARGET_PRODUCT_TERMS.test(text) ||
      TARGET_AUTHORITY_ALIAS_TERMS.test(text) ||
      PLATFORM_SCOPE_TERMS.test(text)
    ) &&
    (
      segments.some((segment) =>
        QUOTA_TERMS.test(segment) &&
        RESET_ACTION.test(segment) &&
        !ECOSYSTEM_PRODUCT_TERMS.test(segment)
      ) ||
      (
        (
          allowAuthorityImplicitCodexUpcoming ||
          TARGET_PRODUCT_TERMS.test(text) ||
          TARGET_AUTHORITY_ALIAS_TERMS.test(text)
        ) &&
        RESET_ACTION.test(text) &&
        !ECOSYSTEM_PRODUCT_TERMS.test(text)
      )
    )
  ) {
    return result(
      "relevant",
      "target_authority_operational_claim",
      "self",
      segments.filter((segment) =>
        RESET_ACTION.test(segment) ||
        TARGET_PRODUCT_TERMS.test(segment) ||
        TARGET_AUTHORITY_ALIAS_TERMS.test(segment)
      ),
    );
  }

  for (const context of Array.isArray(contexts) ? contexts : []) {
    const basis = contextRelation(context);
    if (!basis) continue;
    const matches = operationalMatches(splitSegments(contextText(context)));
    if (matches.length === 0) continue;
    if (basis === "reply_parent" && !RELATED_REPLY_CUE.test(String(text ?? ""))) {
      continue;
    }
    const ownSegments = splitSegments(text);
    return result(
      "relevant",
      "contextual_operational_claim",
      basis,
      [
        ...(ownSegments.length > 0 ? ownSegments : []),
        ...matches.map((match) => match.segment),
      ],
      [contextReference(context)],
    );
  }

  if (hasUnresolvedContext) {
    return result(
      "pending_context",
      "missing_relation_context",
      "unresolved_context",
    );
  }

  // A normalized source role is accepted as input for future policy revisions,
  // but role alone is deliberately never positive relevance evidence.
  String(sourceRole ?? "unknown");
  return result("irrelevant", "generic_discussion", "self");
}
