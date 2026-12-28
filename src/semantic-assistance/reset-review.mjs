import { hashLabel, makeRecordId } from "../core/hash.mjs";
import { createRecord, producer, recordRef } from "../core/records.mjs";
import {
  extractorContract,
  matchesExtractorContract,
} from "../core/extractor-contract.mjs";
import {
  confirmationIdentityIds,
  evidenceObservedAt as observedAt,
  primaryEvidenceAllowed,
  sourceRoleForIdentity,
} from "../core/sources.mjs";
import { hasNarrowAuthorityResetScope } from "../core/authority-reply.mjs";
import { scopeIncludesProduct } from "../core/product-scope.mjs";
import { clauseMatchesUnconditionalPattern } from "../core/reset-clause-policy.mjs";
import { addHours, floorHour, halfOpenRange } from "../core/time.mjs";
import { selectCurrentSignals } from "../pipeline/signal-selection.mjs";

export const RESET_REVIEW_POLICY = "authority-reset-review/4";
export const LEGACY_RESET_REVIEW_POLICY_V3 = "authority-reset-review/3";
export const LEGACY_RESET_REVIEW_POLICY_V2 = "authority-reset-review/2";
export const DETERMINISTIC_POST_TAGGER_MODEL = "deterministic-post-tagger";
const ACCEPTED_RESET_REVIEW_POLICIES = [
  LEGACY_RESET_REVIEW_POLICY_V2,
  LEGACY_RESET_REVIEW_POLICY_V3,
  RESET_REVIEW_POLICY,
];

const HOUR = 3_600_000;
const MINUTE = 60_000;
const MAX_NATIVE_RELATION_DEPTH = 3;
const SELF_REPLY_CLARIFICATION_HOURS = 6;
const AUTHORITATIVE_ROLES = new Set(["official", "product_lead", "product_team_member"]);

const key = (ref) => `${ref.record_id}@${ref.revision}`;
const statusId = (observation) =>
  observation?.data?.canonical_url?.match(/\/status\/(\d+)/)?.[1] ?? null;
const relationStatusId = (relation) =>
  String(relation?.provider_item_id ?? relation?.url ?? "").match(/(?:status\/)?(\d+)$/)?.[1] ?? null;
const text = (observation) => observation?.data?.content?.text ?? "";
const exact = (observation) => observation?.data?.content?.media_type === "text/plain";
const splitClauses = (value) =>
  String(value ?? "")
    .split(/(?<=[.!?])\s+|\n+/)
    .map((segment) => segment.trim())
    .filter(Boolean);

const RESET = /\b(?:reset(?:s|ting|ted)?|refill(?:s|ed|ing)?)\b/i;
const CODEX_PRODUCT = /\bcodex(?:er|ers|ing)?\b/i;
const COMPLETED = new RegExp([
  String.raw`\b(?:have|has|had|ve)\s+(?:now\s+|just\s+|also\s+)?(?:been\s+)?(?:reset|refilled|processed|landed)\b`,
  String.raw`\b(?:all|everyone|everybody)\s+(?:is\s+|are\s+)?reset\b`,
  String.raw`\b(?:resets?|refills?)\b[^.!?\n]{0,55}\b(?:propagated|completed|finished|done|processed|landed)\b`,
  String.raw`\b(?:resets?|refills?)\s+(?:is\s+|are\s+)?complete\b`,
].join("|"), "i");
const IMMEDIATE_GIFT_COMPLETION = /\band\s+reset\s*[.!]\s*enjoy\b/i;
const FUTURE_OR_DENIED_CLAUSE =
  /\b(?:if|would|could|might|may|will|won['’]?t|we['’]ll|i['’]ll|tomorrow|never|not|haven['’]?t|hasn['’]?t|didn['’]?t|can['’]?t|cannot|cancelled|canceled|must|should|almost|nearly|half|rumors?|rumours?|reportedly|allegedly|apparently|unconfirmed|hearing|hearsay)\b/i;
const FUTURE_SCHEDULE_CUE =
  /\b(?:tomorrow|will|won['’]?t|we['’]ll|i['’]ll|schedul(?:e|ed|ing)|plan(?:ned|ning)?|slated|(?:for|until)\s+next\s+(?:week|month|monday|tuesday|wednesday|thursday|friday|saturday|sunday)|next\s+(?:week|month|few\s+days|couple(?:\s+of)?\s+days)|land(?:s|ing)?|by\s+(?:eod|midnight|\d{1,2}(?::\d{2})?\s*(?:am|pm))|before\s+\d{1,2}(?::\d{2})?\s*(?:am|pm)|until\s+\d{1,2}(?::\d{2})?\s*(?:am|pm)|within\s+(?:the\s+)?next|later\s+today|tonight|this\s+evening|coming\s+soon|(?:in|within|over|give\s+(?:it|us))\s+(?:the\s+)?(?:next\s+)?(?:\d+(?:\s*(?:[-\u2010-\u2015]|to)\s*\d+)?|an?|a\s+few|couple(?:\s+of)?)\s*(?:mins?|minutes?|hrs?|hours?))\b/i;
const CLARIFYING_FUTURE_SCHEDULE_REPLY = new RegExp([
  String.raw`\b(?:lands?|landing|rolls?\s+out|rolling\s+out|drops?|dropping|scheduled|propagat(?:es?|ing)|starts?|starting|begins?|beginning|goes?\s+live|going\s+live)\b`,
  String.raw`\b(?:by\s+(?:eod|midnight)|within\s+(?:the\s+)?next|in\s+(?:a\s+few|\d+)\s+(?:minutes?|hours?)|before\s+\d|around\s+\d)\b`,
].join("|"), "i");
const EXPLICIT_NEGATION_OR_CANCEL = new RegExp([
  String.raw`\b(?:resets?|refills?)\b[^.!?\n]{0,45}\b(?:cancelled|canceled|called\s+off|not\s+(?:completed|propagated|happening|reset|done|processed)|didn['’]?t\s+happen)\b`,
  String.raw`\b(?:have\s+not|haven['’]?t|has\s+not|hasn['’]?t|did\s+not|didn['’]?t|will\s+not|won['’]?t|not\s+going\s+to)\s+(?:been\s+)?(?:reset|refill(?:ed)?|propagat(?:e|ed))\b`,
  String.raw`\bno\s+(?:codex\s+|global\s+|usage\s+)?reset\b`,
  String.raw`\bnot\s+(?:a\s+)?(?:new\s+)?(?:global\s+|codex\s+)?reset\b`,
  String.raw`\bnot\s+(?:propagated|done|processed)\b`,
].join("|"), "i");
const LIMITED =
  /\bbanked\b|\bvouchers?\b|\b(?:only|just)\s+(?:pro|plus|business|team|enterprise|some|selected)\b|\b(?:plus|pro|team|enterprise|business|edu|free)(?:[-\s]+only)\b|\bfor\s+(?:only\s+)?(?:chatgpt\s+)?(?:plus|pro|team|enterprise|business|edu|free)\b|\b(?:my|your|his|her)\s+(?:usage|quota|limits?)\b|\b(?:API|regional|EU.only)\s+(?:usage|quota|limits?|reset)/i;
const BANKED_OR_VOUCHER = /\bbanked\b|\bvouchers?\b/i;
const NON_CODEX_PRODUCT_SURFACE = new RegExp([
  String.raw`\bchatgpt\s+(?:work|plus|pro|team|business|enterprise|edu|go|free|web|app|mobile|desktop|search|voice)\b`,
  String.raw`\b(?:openai\s+)?(?:api|playground|sora|dall[- ]?e|whisper|operator|deep\s+research)\b`,
].join("|"), "i");
const NON_COMPLETION_DONE =
  /\b(?:well|nicely|good|great|job\s+well)\s+done\b|\b(?:get|getting|got|help\s+get|to\s+be|be|being|must\s+be|should\s+be|needs?\s+to\s+be|have\s+to\s+be)\s+(?:it\s+)?done\b/i;
const CONTEXT_COMPLETION_CLAUSE =
  /(?:^|\b(?:and|but|now)\s+)(?:(?:it(?:'s|’s|\s+is)|that(?:'s|’s|\s+is)|we(?:'re|’re|\s+are))\s+)?(?:(?:mostly|fully|all|just|now)\s+)?(?:done(?:\s+(?:now|and\s+dusted))?|propagated|completed|finished|all\s+set)\s*[.!]?\s*$|\b(?:(?:mostly|fully|all)\s+propagated|all\s+done|done\s+(?:now|and\s+dusted)|it(?:'s|’s|\s+is)\s+(?:(?:mostly|fully|all)\s+)?(?:done|propagated))\b/i;
const COLLOQUIAL_CONTEXT_COMPLETION_CUE = new RegExp([
  String.raw`\b(?:back|returned|restored)\s+to\s+100%(?!\w)`,
  String.raw`\b(?:something|the\s+button|button|it)\s+(?:was|got|has\s+been|just\s+got)\s+(?:pressed|pushed|hit|flipped)\b`,
  String.raw`\btakes?\s+\d+(?:\s*(?:[-\u2010-\u2015]|to)\s*\d+)?\s+minutes?\s+for\s+[^.!?\n]{0,40}\bnotice\b`,
  String.raw`\bgot\s+through\b`,
].join("|"), "i");
const COLLOQUIAL_UNRELATED_SUBJECT =
  /\b(?:battery|phone|laptop|macbook|charge|charging|health|sleep|energy)\b/i;
const REPOST_PREFIX_OR_TAG = /^\s*RT\b|\bRT\s+@\w+/i;

const isReplyRelation = (relation) =>
  relation?.type === "reply" || relation?.type === "in_reply_to";

function isRepostObservation(observation) {
  if (!observation) return false;
  if ((observation.data?.native_relations ?? []).some((rel) => rel?.type === "repost")) {
    return true;
  }
  return REPOST_PREFIX_OR_TAG.test(text(observation));
}

export function resetReviewPolicy(config) {
  const authorityIds = confirmationIdentityIds(config);
  return {
    ...config.extractor.reset_review,
    policy_version: RESET_REVIEW_POLICY,
    model: DETERMINISTIC_POST_TAGGER_MODEL,
    authority_usernames: [...configuredAuthorityUsernames(config, authorityIds)].sort(),
  };
}

function hasExplicitNonCodexProductOnly(value) {
  const raw = String(value ?? "");
  return NON_CODEX_PRODUCT_SURFACE.test(raw) && !CODEX_PRODUCT.test(raw);
}

function hasLimitedOrNarrowReset(value) {
  const raw = String(value ?? "");
  if (LIMITED.test(raw)) return true;
  return splitClauses(raw).some((clause) =>
    RESET.test(clause) && hasNarrowAuthorityResetScope(clause)
  );
}

export function findResetCompletionQuote(value, hasResetContext = false) {
  const raw = String(value ?? "").trim();
  if (!raw) return null;
  if (
    REPOST_PREFIX_OR_TAG.test(raw) ||
    LIMITED.test(raw) ||
    hasNarrowAuthorityResetScope(raw) ||
    EXPLICIT_NEGATION_OR_CANCEL.test(raw)
  ) {
    return null;
  }
  const clauses = splitClauses(raw);
  const nonFutureResetClauses = clauses.filter((clause) =>
    RESET.test(clause) && !FUTURE_SCHEDULE_CUE.test(clause)
  );
  if (
    nonFutureResetClauses.length > 0 &&
    nonFutureResetClauses.every((clause) => hasExplicitNonCodexProductOnly(clause))
  ) {
    return null;
  }
  for (const clause of clauses) {
    if (
      RESET.test(clause) &&
      clauseMatchesUnconditionalPattern(clause, COMPLETED) &&
      !FUTURE_OR_DENIED_CLAUSE.test(clause) &&
      !NON_COMPLETION_DONE.test(clause) &&
      !hasExplicitNonCodexProductOnly(clause) &&
      raw.includes(clause) &&
      clause.trim().length >= 3
    ) {
      return clause.slice(0, 1000);
    }
  }

  for (let index = 0; index < clauses.length; index += 1) {
    const current = clauses[index];
    const next = clauses[index + 1] ?? "";
    if (
      clauseMatchesUnconditionalPattern(current, IMMEDIATE_GIFT_COMPLETION) &&
      !FUTURE_OR_DENIED_CLAUSE.test(current) &&
      !FUTURE_SCHEDULE_CUE.test(current) &&
      !hasExplicitNonCodexProductOnly(current) &&
      raw.includes(current) &&
      current.trim().length >= 3
    ) {
      return current.slice(0, 1000);
    }
    if (
      next &&
      clauseMatchesUnconditionalPattern(`${current} ${next}`, IMMEDIATE_GIFT_COMPLETION) &&
      !FUTURE_OR_DENIED_CLAUSE.test(current) &&
      !FUTURE_SCHEDULE_CUE.test(current) &&
      !FUTURE_OR_DENIED_CLAUSE.test(next) &&
      !FUTURE_SCHEDULE_CUE.test(next) &&
      !hasExplicitNonCodexProductOnly(`${current} ${next}`)
    ) {
      const start = raw.indexOf(current);
      const end = start >= 0 ? raw.indexOf(next, start) : -1;
      if (start >= 0 && end >= start) {
        const span = raw.slice(start, end + next.length).slice(0, 1000);
        if (span.trim().length >= 3) return span;
      }
    }
  }

  const contextCompletionClause = clauses.find((clause) =>
    clauseMatchesUnconditionalPattern(clause, CONTEXT_COMPLETION_CLAUSE) &&
    !FUTURE_OR_DENIED_CLAUSE.test(clause) &&
    !FUTURE_SCHEDULE_CUE.test(clause) &&
    !NON_COMPLETION_DONE.test(clause) &&
    !hasExplicitNonCodexProductOnly(clause) &&
    raw.includes(clause) &&
    clause.trim().length >= 3
  ) ?? null;

  if (hasResetContext && !COLLOQUIAL_UNRELATED_SUBJECT.test(raw)) {
    const colloquialClause = clauses.find((clause) =>
      !/[?？]/u.test(clause) &&
      !FUTURE_SCHEDULE_CUE.test(clause) &&
      !FUTURE_OR_DENIED_CLAUSE.test(clause) &&
      !hasExplicitNonCodexProductOnly(clause) &&
      clauseMatchesUnconditionalPattern(clause, COLLOQUIAL_CONTEXT_COMPLETION_CUE) &&
      raw.includes(clause) &&
      clause.trim().length >= 3
    ) ?? null;
    if (colloquialClause) return colloquialClause.slice(0, 1000);
  }

  if (!contextCompletionClause) return null;
  if (hasResetContext) return contextCompletionClause.slice(0, 1000);

  const hasSelfResetClause = clauses.some((clause) =>
    RESET.test(clause) &&
    !FUTURE_SCHEDULE_CUE.test(clause) &&
    !FUTURE_OR_DENIED_CLAUSE.test(clause) &&
    !LIMITED.test(clause) &&
    !hasNarrowAuthorityResetScope(clause) &&
    !hasExplicitNonCodexProductOnly(clause)
  );
  return hasSelfResetClause ? contextCompletionClause.slice(0, 1000) : null;
}

export function ownResetCompletion(value, hasResetContext = false) {
  return Boolean(findResetCompletionQuote(value, hasResetContext));
}

function anchorRequiresPrimaryOnlyContext(anchor, config) {
  const effectiveAt = config?.live_evidence_policy?.effective_at;
  if (!effectiveAt || !anchor) return false;
  const effectiveMs = Date.parse(effectiveAt);
  const anchorObservedMs = observedAt(anchor);
  return Number.isFinite(effectiveMs) &&
    Number.isFinite(anchorObservedMs) &&
    anchorObservedMs >= effectiveMs;
}

function groupObservationsForCutoff(observations, config, cutoff, { anchor = null, primaryOnlyAt = null } = {}) {
  const cutoffMs = Date.parse(cutoff);
  const policyClock = primaryOnlyAt ??
    (anchorRequiresPrimaryOnlyContext(anchor, config) ? config.live_evidence_policy.effective_at : null);
  const latest = new Map();
  for (const observation of observations) {
    const allowed = policyClock
      ? primaryEvidenceAllowed(observation, config, policyClock)
      : primaryEvidenceAllowed(observation, config);
    if (!allowed) continue;
    const id = statusId(observation);
    const seenMs = observedAt(observation);
    const publishedMs = Date.parse(observation.data.published_at);
    if (!id || !Number.isFinite(seenMs) || seenMs > cutoffMs) continue;
    if (Number.isFinite(publishedMs) && publishedMs > cutoffMs) continue;
    const existing = latest.get(id);
    if (!existing) {
      latest.set(id, observation);
      continue;
    }
    const existingExact = exact(existing);
    const currentExact = exact(observation);
    if (
      (currentExact && !existingExact) ||
      (currentExact === existingExact && observation.revision > existing.revision) ||
      (
        currentExact === existingExact &&
        observation.revision === existing.revision &&
        observation.created_at > existing.created_at
      )
    ) {
      latest.set(id, observation);
    }
  }
  return latest;
}

function directNativeRelationIds(observation) {
  const ids = [];
  for (const relation of observation?.data?.native_relations ?? []) {
    if (!isReplyRelation(relation) && relation?.type !== "quotes") continue;
    const id = relationStatusId(relation);
    if (id && !ids.includes(id)) ids.push(id);
  }
  return ids;
}

function collectNativeChain(seedIds, grouped, maxDepth = MAX_NATIVE_RELATION_DEPTH) {
  const visited = new Set();
  const ordered = [];
  let frontier = [...new Set(seedIds.filter(Boolean))];
  for (let depth = 0; depth < maxDepth && frontier.length > 0; depth += 1) {
    const nextFrontier = [];
    for (const currentId of frontier) {
      const obs = grouped.get(currentId);
      if (!obs) continue;
      for (const relId of directNativeRelationIds(obs)) {
        if (visited.has(relId) || seedIds.includes(relId)) continue;
        visited.add(relId);
        ordered.push(relId);
        if (grouped.has(relId)) nextFrontier.push(relId);
      }
    }
    frontier = nextFrontier;
  }
  return ordered;
}

function hasFutureScheduleSelfReply(anchor, grouped, authorityIds) {
  const anchorId = statusId(anchor);
  const anchorPublishedMs = Date.parse(anchor?.data?.published_at);
  if (!anchorId || !Number.isFinite(anchorPublishedMs)) return false;
  const anchorAuthor = anchor.data.author.identity_id;
  for (const obs of grouped.values()) {
    if (statusId(obs) === anchorId || !exact(obs)) continue;
    if (obs.data.author.identity_id !== anchorAuthor || !authorityIds.has(obs.data.author.identity_id)) continue;
    const publishedMs = Date.parse(obs.data.published_at);
    if (!Number.isFinite(publishedMs) || publishedMs < anchorPublishedMs) continue;
    if (publishedMs - anchorPublishedMs > SELF_REPLY_CLARIFICATION_HOURS * HOUR) continue;
    const repliesToAnchor = (obs.data.native_relations ?? []).some((relation) =>
      isReplyRelation(relation) && relationStatusId(relation) === anchorId
    );
    if (!repliesToAnchor) continue;
    const body = text(obs);
    if (
      EXPLICIT_NEGATION_OR_CANCEL.test(body) ||
      (CLARIFYING_FUTURE_SCHEDULE_REPLY.test(body) && !COMPLETED.test(body))
    ) {
      return true;
    }
  }
  return false;
}

function hasNativeLimitedOrNarrowResetAncestor(anchor, nativeIds, grouped) {
  const anchorId = statusId(anchor);
  for (const relId of nativeIds) {
    if (relId === anchorId) continue;
    const obs = grouped.get(relId);
    if (!obs || !exact(obs)) continue;
    const body = text(obs);
    if (BANKED_OR_VOUCHER.test(body) || hasLimitedOrNarrowReset(body)) return true;
  }
  return false;
}

function hasNativeNonCodexAncestor(anchor, nativeIds, grouped) {
  if (CODEX_PRODUCT.test(text(anchor))) return false;
  const anchorId = statusId(anchor);
  for (const relId of nativeIds) {
    if (relId === anchorId) continue;
    const obs = grouped.get(relId);
    if (!obs || !exact(obs)) continue;
    if (hasExplicitNonCodexProductOnly(text(obs))) return true;
  }
  return false;
}

function configuredAuthorityUsernames(config, authorityIds) {
  const usernames = new Set();
  for (const provider of Object.values(config?.providers ?? {})) {
    for (const entry of provider?.confirmation_identities ?? []) {
      if (
        typeof entry?.username === "string" &&
        entry.username.trim().length > 0 &&
        authorityIds.has(entry.identity_id)
      ) {
        usernames.add(entry.username.trim().replace(/^@/, "").toLowerCase());
      }
    }
  }
  return usernames;
}

function hasAnchorResetContext(anchor, nativeIds, grouped, authorityIds, windowHours, config = null) {
  const anchorId = statusId(anchor);
  const anchorPublishedMs = Date.parse(anchor.data.published_at);
  const anchorText = text(anchor);
  const replyRelation = (anchor.data.native_relations ?? []).find((rel) => isReplyRelation(rel));
  const replyTarget = replyRelation ? grouped.get(relationStatusId(replyRelation)) : null;
  const rePrefixHandle = anchorText.match(/^Re\s+@([A-Za-z0-9_]{1,15})\b/i)?.[1]?.toLowerCase() ?? null;
  const authorityUsernames = configuredAuthorityUsernames(config, authorityIds);
  const nonAuthorityReplyPrefix = Boolean(
    rePrefixHandle && !authorityUsernames.has(rePrefixHandle),
  );
  const nonAuthorityReply = Boolean(
    (replyRelation && replyTarget && !authorityIds.has(replyTarget.data.author.identity_id)) ||
    nonAuthorityReplyPrefix,
  );

  if (hasNativeNonCodexAncestor(anchor, nativeIds, grouped)) {
    return { nonAuthorityReply, hasResetContext: false, contextRef: null };
  }

  for (const relId of nativeIds) {
    if (relId === anchorId) continue;
    const obs = grouped.get(relId);
    const body = obs ? text(obs) : "";
    if (
      obs &&
      exact(obs) &&
      RESET.test(body) &&
      !hasLimitedOrNarrowReset(body) &&
      !hasExplicitNonCodexProductOnly(body)
    ) {
      return { nonAuthorityReply, hasResetContext: true, contextRef: recordRef(obs) };
    }
  }

  let bestContextObs = null;
  let bestContextMs = -Infinity;
  for (const obs of grouped.values()) {
    if (statusId(obs) === anchorId || !exact(obs)) continue;
    if (!authorityIds.has(obs.data.author.identity_id)) continue;
    const pubMs = Date.parse(obs.data.published_at);
    if (!Number.isFinite(pubMs) || pubMs > anchorPublishedMs) continue;
    if (anchorPublishedMs - pubMs > windowHours * HOUR) continue;
    const body = text(obs);
    if (RESET.test(body) && !hasLimitedOrNarrowReset(body) && !hasExplicitNonCodexProductOnly(body)) {
      if (pubMs > bestContextMs) {
        bestContextMs = pubMs;
        bestContextObs = obs;
      }
    }
  }
  if (bestContextObs) {
    return { nonAuthorityReply, hasResetContext: true, contextRef: recordRef(bestContextObs) };
  }
  return { nonAuthorityReply, hasResetContext: false, contextRef: null };
}

function formatEvidenceItem(observation, role) {
  return {
    observation_ref: recordRef(observation),
    evidence_role: role,
    status_id: statusId(observation),
    author: observation.data.author.identity_id,
    display_handle: observation.data.author.display_handle ?? null,
    published_at: observation.data.published_at,
    exact: exact(observation),
    text: text(observation),
  };
}

export function buildResetReviewBundle(anchor, observations, config, cutoff) {
  const policy = config.extractor.reset_review;
  const authorityIds = confirmationIdentityIds(config);
  const grouped = groupObservationsForCutoff(observations, config, cutoff, { anchor });
  const anchorId = statusId(anchor);
  const anchorPublishedMs = Date.parse(anchor.data.published_at);
  const directParents = directNativeRelationIds(anchor);
  const nativeIds = collectNativeChain([anchorId], grouped);

  const missingImmediateNative = directParents.some((relId) => !grouped.has(relId));
  const selfComplete = ownResetCompletion(text(anchor), false);
  const incomplete = missingImmediateNative && !selfComplete;

  const added = new Set([anchorId]);
  const evidence = [formatEvidenceItem(anchor, "anchor")];

  for (const relId of nativeIds) {
    if (added.has(relId)) continue;
    const obs = grouped.get(relId);
    if (!obs || !exact(obs)) continue;
    added.add(relId);
    evidence.push(formatEvidenceItem(obs, "native_context"));
  }

  const windowStartMs = anchorPublishedMs - policy.window_hours * HOUR;
  const windowEndMs = anchorPublishedMs + policy.window_hours * HOUR;
  const windowCandidates = [...grouped.values()]
    .filter((obs) => {
      const id = statusId(obs);
      if (!id || added.has(id) || !exact(obs)) return false;
      const role = sourceRoleForIdentity(config, obs.data.author.identity_id);
      if (!authorityIds.has(obs.data.author.identity_id) && !AUTHORITATIVE_ROLES.has(role)) return false;
      const pubMs = Date.parse(obs.data.published_at);
      return Number.isFinite(pubMs) && pubMs >= windowStartMs && pubMs <= windowEndMs;
    })
    .sort((left, right) =>
      Math.abs(Date.parse(left.data.published_at) - anchorPublishedMs) -
      Math.abs(Date.parse(right.data.published_at) - anchorPublishedMs)
    );

  for (const obs of windowCandidates) {
    if (evidence.length >= policy.maximum_posts) break;
    const id = statusId(obs);
    added.add(id);
    evidence.push(formatEvidenceItem(obs, "window_context"));
  }

  const bgStartMs = anchorPublishedMs - policy.background_days * 24 * HOUR;
  const backgroundCandidates = [...grouped.values()]
    .filter((obs) => {
      const id = statusId(obs);
      if (!id || added.has(id) || !exact(obs)) return false;
      const role = sourceRoleForIdentity(config, obs.data.author.identity_id);
      if (!authorityIds.has(obs.data.author.identity_id) && !AUTHORITATIVE_ROLES.has(role)) return false;
      const pubMs = Date.parse(obs.data.published_at);
      if (!Number.isFinite(pubMs) || pubMs < bgStartMs || pubMs >= windowStartMs) return false;
      return CODEX_PRODUCT.test(text(obs)) || RESET.test(text(obs));
    })
    .sort((left, right) => right.data.published_at.localeCompare(left.data.published_at))
    .slice(0, 6);

  for (const obs of backgroundCandidates) {
    if (evidence.length >= policy.maximum_posts) break;
    added.add(statusId(obs));
    evidence.push(formatEvidenceItem(obs, "product_background"));
  }

  return {
    policy_version: RESET_REVIEW_POLICY,
    target: config.target,
    anchor_ref: recordRef(anchor),
    anchor_status_id: anchorId,
    anchor_published_at: anchor.data.published_at,
    knowledge_cutoff: cutoff,
    incomplete,
    evidence,
  };
}

export function hasDirectAuthorityContradictionReply(anchor, observations, config, cutoff = null) {
  if (!anchor || !config) return false;
  const anchorId = statusId(anchor);
  const anchorPublishedMs = Date.parse(anchor?.data?.published_at);
  if (!anchorId || !Number.isFinite(anchorPublishedMs)) return false;
  const authorityIds = confirmationIdentityIds(config);
  const effectiveCutoff = cutoff ?? new Date(8_640_000_000_000_000).toISOString();
  const grouped = groupObservationsForCutoff(observations, config, effectiveCutoff, { anchor });
  for (const obs of grouped.values()) {
    if (statusId(obs) === anchorId || !exact(obs)) continue;
    if (!authorityIds.has(obs.data.author.identity_id)) continue;
    const pubMs = Date.parse(obs.data.published_at);
    if (!Number.isFinite(pubMs) || pubMs < anchorPublishedMs) continue;
    const directlyTargetsAnchor = (obs.data.native_relations ?? []).some((rel) =>
      (isReplyRelation(rel) || rel?.type === "quotes") && relationStatusId(rel) === anchorId
    );
    if (!directlyTargetsAnchor) continue;
    const body = text(obs);
    if (
      hasExplicitNonCodexProductOnly(body) ||
      LIMITED.test(body) ||
      hasNarrowAuthorityResetScope(body)
    ) {
      continue;
    }
    if (splitClauses(body).some((clause) =>
      EXPLICIT_NEGATION_OR_CANCEL.test(clause) && !/\bwho\s+says\b/i.test(clause)
    )) {
      return true;
    }
  }
  return false;
}

function hasLaterAuthorityContradiction(anchor, grouped, authorityIds, windowHours) {
  const anchorId = statusId(anchor);
  const anchorPublishedMs = Date.parse(anchor.data.published_at);
  if (!Number.isFinite(anchorPublishedMs)) return false;
  for (const obs of grouped.values()) {
    if (statusId(obs) === anchorId || !exact(obs)) continue;
    if (!authorityIds.has(obs.data.author.identity_id)) continue;
    const pubMs = Date.parse(obs.data.published_at);
    if (!Number.isFinite(pubMs) || pubMs < anchorPublishedMs) continue;
    const body = text(obs);
    if (
      hasExplicitNonCodexProductOnly(body) ||
      LIMITED.test(body) ||
      hasNarrowAuthorityResetScope(body)
    ) {
      continue;
    }
    const directlyTargetsAnchor = (obs.data.native_relations ?? []).some((rel) =>
      (isReplyRelation(rel) || rel?.type === "quotes") && relationStatusId(rel) === anchorId
    );
    const withinWindow = pubMs - anchorPublishedMs <= windowHours * HOUR;
    if (!directlyTargetsAnchor && !withinWindow) continue;
    const clauses = splitClauses(body);
    if (directlyTargetsAnchor) {
      if (clauses.some((clause) =>
        EXPLICIT_NEGATION_OR_CANCEL.test(clause) && !/\bwho\s+says\b/i.test(clause)
      )) {
        return true;
      }
      continue;
    }
    if (clauses.some((clause) =>
      RESET.test(clause) &&
      EXPLICIT_NEGATION_OR_CANCEL.test(clause) &&
      !/\bwho\s+says\b/i.test(clause)
    )) {
      return true;
    }
  }
  return false;
}

export function resetReviewEvidenceValid(review, anchor, observations, config) {
  if (!review || typeof review !== "object" || !anchor || !config) return false;
  const policy = config.extractor?.reset_review;
  if (!policy) return false;
  const authorityIds = confirmationIdentityIds(config);
  const anchorText = text(anchor);
  if (
    review.decision !== "confirmed" ||
    typeof review.response_hash !== "string" ||
    !/^sha256:[a-f0-9]{64}$/.test(review.response_hash) ||
    !exact(anchor) ||
    !authorityIds.has(anchor.data.author.identity_id) ||
    !primaryEvidenceAllowed(anchor, config) ||
    !Number.isFinite(review.confidence) ||
    review.confidence < policy.minimum_confidence ||
    review.confidence > 1
  ) {
    return false;
  }

  const cutoffMs = Date.parse(review.knowledge_cutoff);
  const completedMs = Date.parse(review.completed_at);
  const anchorPublishedMs = Date.parse(anchor.data.published_at);
  const anchorSeenMs = observedAt(anchor);
  if (
    !Number.isFinite(cutoffMs) ||
    !Number.isFinite(completedMs) ||
    completedMs < cutoffMs ||
    !Number.isFinite(anchorPublishedMs) ||
    anchorPublishedMs > cutoffMs ||
    !Number.isFinite(anchorSeenMs) ||
    anchorSeenMs > cutoffMs
  ) {
    return false;
  }

  if (
    isRepostObservation(anchor) ||
    LIMITED.test(anchorText) ||
    hasNarrowAuthorityResetScope(anchorText) ||
    EXPLICIT_NEGATION_OR_CANCEL.test(anchorText) ||
    hasExplicitNonCodexProductOnly(anchorText)
  ) {
    return false;
  }

  const grouped = groupObservationsForCutoff(observations, config, review.knowledge_cutoff, { anchor });
  if (hasLaterAuthorityContradiction(anchor, grouped, authorityIds, policy.window_hours)) {
    return false;
  }

  // Read-only backward compatibility for already-stored authority-reset-review/2 and /3 records.
  if (
    review.policy_version === LEGACY_RESET_REVIEW_POLICY_V2 ||
    review.policy_version === LEGACY_RESET_REVIEW_POLICY_V3
  ) {
    const anchorKey = key(recordRef(anchor));
    const citations = Array.isArray(review.citations) ? review.citations : [];
    const hasAnchorCompletionQuote = citations.some((citation) =>
      citation?.purpose === "completion" &&
      citation?.observation_ref &&
      key(citation.observation_ref) === anchorKey &&
      typeof citation.quote === "string" &&
      citation.quote.trim().length >= 3 &&
      anchorText.includes(citation.quote)
    );
    if (!hasAnchorCompletionQuote) return false;
    if (review.policy_version === LEGACY_RESET_REVIEW_POLICY_V3) {
      if (review.is_platform_codex_scope === false || review.is_banked_or_narrow === true) {
        return false;
      }
      const nativeIds = collectNativeChain([statusId(anchor)], grouped);
      if (hasFutureScheduleSelfReply(anchor, grouped, authorityIds)) return false;
      if (hasNativeLimitedOrNarrowResetAncestor(anchor, nativeIds, grouped)) return false;
    }
    return true;
  }

  if (review.policy_version !== RESET_REVIEW_POLICY) return false;
  if (review.policy_hash !== hashLabel(resetReviewPolicy(config))) return false;
  if (review.is_platform_codex_scope !== true || review.is_banked_or_narrow !== false) {
    return false;
  }
  const completionQuote = typeof review.completion_quote === "string"
    ? review.completion_quote
    : "";
  if (
    completionQuote.trim().length < 3 ||
    !anchorText.includes(completionQuote) ||
    FUTURE_OR_DENIED_CLAUSE.test(completionQuote) ||
    findResetCompletionQuote(anchorText, true) === null
  ) {
    return false;
  }
  const nativeIds = collectNativeChain([statusId(anchor)], grouped);
  if (hasFutureScheduleSelfReply(anchor, grouped, authorityIds)) return false;
  if (hasNativeLimitedOrNarrowResetAncestor(anchor, nativeIds, grouped)) return false;
  if (hasNativeNonCodexAncestor(anchor, nativeIds, grouped)) return false;
  return true;
}

function stableReviewInputHash(bundle, config) {
  return hashLabel({
    bundle: { ...bundle, knowledge_cutoff: null },
    policy: resetReviewPolicy(config),
  });
}

function reviewSignal(anchor, review, config, prior, { contextRef = null, extraRefs = [] } = {}) {
  const extractor = extractorContract(config);
  const confirmed = review.decision === "confirmed";
  const id = `authority-reset-review:${statusId(anchor)}:${hashLabel(resetReviewPolicy(config))}`;
  const refs = [
    recordRef(anchor),
    ...(review.citations ?? []).map((citation) => citation.observation_ref),
    ...extraRefs,
    ...(contextRef ? [contextRef] : []),
  ];
  const uniqueRefs = [...new Map(refs.map((ref) => [key(ref), ref])).values()];
  const root = `x_post:${statusId(anchor)}`;
  const occurred = halfOpenRange(
    floorHour(anchor.data.published_at),
    addHours(floorHour(anchor.data.published_at), 1),
    "interval_observed",
    "authority completion notification hour",
  );
  return createRecord({
    recordType: "normalized_signal",
    naturalKey: id,
    createdAt: review.completed_at,
    revision: prior ? prior.revision + 1 : 1,
    supersedes: prior ? recordRef(prior) : null,
    producer: producer("rule-claim-extractor", extractor.model_version, {
      semantic_policy_hash: extractor.semantic_policy_hash,
    }),
    data: {
      observation_refs: uniqueRefs,
      available_at: review.completed_at,
      taxonomy_version: config.taxonomy_version,
      claim: {
        event_type: "quota_reset",
        phase: confirmed ? "completed" : "rumor",
        stance: "supports",
        scope: config.target,
        asserted_time_range: confirmed ? occurred : review.window,
        author_certainty: confirmed ? "explicit" : "possible",
        impact: null,
        competitive_context: null,
      },
      provenance: {
        source_identity_id: anchor.data.author.identity_id,
        source_role: sourceRoleForIdentity(config, anchor.data.author.identity_id),
        root_evidence_id: root,
        derivation: "primary_statement",
        independence_group_id: makeRecordId("ind", root),
        feature_eligible: confirmed,
        selection_bias: null,
        source_published_at: anchor.data.published_at,
        first_seen_at: anchor.data.first_seen_at,
        recency_basis: "source_publication",
        canonical_source_url: anchor.data.canonical_url,
      },
      extraction: {
        model: extractor.model,
        model_version: extractor.model_version,
        prompt_version: extractor.prompt_version,
        semantic_policy_hash: extractor.semantic_policy_hash,
        confidence: review.confidence,
        reset_review: review,
        relevance: {
          policy_version: extractor.topic_relevance_policy_version,
          decision: confirmed ? "relevant" : "pending_context",
          reason_code: confirmed ? "semantic_reset_confirmed" : "semantic_reset_pending",
          basis: "self",
          matched_segments: [text(anchor)],
          context_refs: uniqueRefs.slice(1),
        },
      },
    },
  });
}

export function pendingResetReviewRanges(signals, config = null) {
  return selectCurrentSignals(
    config
      ? signals.filter((signal) => matchesExtractorContract(signal, extractorContract(config)))
      : signals,
    { includeIneligible: true },
  )
    .filter((signal) => signal.data.extraction.reset_review?.decision === "pending")
    .map((signal) => signal.data.extraction.reset_review.window);
}

export function tagAuthorityResetPost(anchor, observations, config, cutoff) {
  const id = statusId(anchor);
  const authorityIds = confirmationIdentityIds(config);
  const policy = config?.extractor?.reset_review;
  const anchorText = text(anchor);
  if (
    !anchor ||
    !policy ||
    !exact(anchor) ||
    !id ||
    !authorityIds.has(anchor.data.author.identity_id) ||
    !primaryEvidenceAllowed(anchor, config) ||
    isRepostObservation(anchor) ||
    anchor.data.selection_context?.feature_eligible === false ||
    anchor.data.selection_context?.outcome_conditioned
  ) {
    return { eligible: false, tag: "disqualified", score: 0, completion_quote: "", context_ref: null, reason: "ineligible_anchor" };
  }
  if (
    LIMITED.test(anchorText) ||
    hasNarrowAuthorityResetScope(anchorText) ||
    EXPLICIT_NEGATION_OR_CANCEL.test(anchorText) ||
    hasExplicitNonCodexProductOnly(anchorText)
  ) {
    return { eligible: false, tag: "disqualified", score: 0, completion_quote: "", context_ref: null, reason: "disqualified_scope_or_negation" };
  }

  const grouped = groupObservationsForCutoff(observations, config, cutoff, { anchor });
  const nativeIds = collectNativeChain([id], grouped);
  if (hasFutureScheduleSelfReply(anchor, grouped, authorityIds)) {
    return { eligible: false, tag: "disqualified", score: 0, completion_quote: "", context_ref: null, reason: "future_schedule_self_reply" };
  }
  if (hasNativeLimitedOrNarrowResetAncestor(anchor, nativeIds, grouped)) {
    return { eligible: false, tag: "disqualified", score: 0, completion_quote: "", context_ref: null, reason: "limited_or_narrow_ancestor" };
  }
  if (hasNativeNonCodexAncestor(anchor, nativeIds, grouped)) {
    return { eligible: false, tag: "disqualified", score: 0, completion_quote: "", context_ref: null, reason: "non_codex_ancestor" };
  }
  if (hasLaterAuthorityContradiction(anchor, grouped, authorityIds, policy.window_hours)) {
    return { eligible: false, tag: "disqualified", score: 0, completion_quote: "", context_ref: null, reason: "later_authority_contradiction" };
  }

  const { nonAuthorityReply, hasResetContext, contextRef } = hasAnchorResetContext(
    anchor,
    nativeIds,
    grouped,
    authorityIds,
    policy.window_hours,
    config,
  );
  const explicitQuote = findResetCompletionQuote(anchorText, false);
  if (nonAuthorityReply && !explicitQuote) {
    return {
      eligible: false,
      tag: "disqualified",
      score: 0,
      completion_quote: "",
      context_ref: null,
      reason: "external_user_reply_without_explicit_reset",
    };
  }

  if (explicitQuote) {
    return {
      eligible: true,
      tag: "completed_explicit",
      score: 0.98,
      completion_quote: explicitQuote,
      context_ref: contextRef,
      reason: "确定性规则确认权威帖子明确宣告平台重置完成。",
    };
  }

  const directParents = directNativeRelationIds(anchor);
  const missingImmediateNative = directParents.some((relId) => !grouped.has(relId));
  if (missingImmediateNative) {
    return {
      eligible: true,
      tag: "pending_context",
      score: 0,
      completion_quote: "",
      context_ref: contextRef,
      reason: "关联回复上下文尚未采齐，等待补齐后复核。",
    };
  }

  if (!nonAuthorityReply && hasResetContext) {
    const contextualQuote = findResetCompletionQuote(anchorText, true);
    if (contextualQuote) {
      return {
        eligible: true,
        tag: "completed_contextual",
        score: 0.92,
        completion_quote: contextualQuote,
        context_ref: contextRef,
        reason: "确定性规则结合权威重置上下文确认本次重置完成。",
      };
    }
  }

  return { eligible: false, tag: "disqualified", score: 0, completion_quote: "", context_ref: null, reason: "no_completion_signal" };
}

function isObservationEligibleResetReviewAnchor(
  observation,
  allGrouped,
  primaryGrouped,
  config,
  authorityIds,
) {
  const id = statusId(observation);
  if (
    !observation ||
    !exact(observation) ||
    !id ||
    !authorityIds.has(observation.data.author.identity_id) ||
    isRepostObservation(observation) ||
    observation.data.selection_context?.feature_eligible === false ||
    observation.data.selection_context?.outcome_conditioned
  ) {
    return false;
  }
  const policy = config.extractor.reset_review;
  const contextGrouped = anchorRequiresPrimaryOnlyContext(observation, config)
    ? primaryGrouped
    : allGrouped;
  const nativeIds = collectNativeChain([id], contextGrouped);
  if (hasFutureScheduleSelfReply(observation, contextGrouped, authorityIds)) return false;
  if (hasNativeLimitedOrNarrowResetAncestor(observation, nativeIds, contextGrouped)) return false;
  if (hasNativeNonCodexAncestor(observation, nativeIds, contextGrouped)) return false;
  if (hasLaterAuthorityContradiction(observation, contextGrouped, authorityIds, policy.window_hours)) {
    return false;
  }
  const { nonAuthorityReply, hasResetContext } = hasAnchorResetContext(
    observation,
    nativeIds,
    contextGrouped,
    authorityIds,
    policy.window_hours,
    config,
  );
  if (nonAuthorityReply && !ownResetCompletion(text(observation), false)) return false;
  return ownResetCompletion(text(observation), hasResetContext);
}

function extractAnchorCompletionQuote(review, anchor) {
  const anchorText = text(anchor);
  if (
    typeof review?.completion_quote === "string" &&
    review.completion_quote.trim().length >= 3 &&
    anchorText.includes(review.completion_quote)
  ) {
    return review.completion_quote;
  }
  const anchorKey = key(recordRef(anchor));
  const citation = (review?.citations ?? []).find((entry) =>
    entry?.purpose === "completion" &&
    entry?.observation_ref &&
    key(entry.observation_ref) === anchorKey &&
    typeof entry.quote === "string" &&
    entry.quote.trim().length >= 3 &&
    anchorText.includes(entry.quote)
  );
  return citation?.quote ?? null;
}

export async function reviewResetClaims(store, config, {
  now = new Date(),
  clock = () => new Date(),
  fullHistory = false,
} = {}) {
  const policy = config.extractor?.reset_review;
  if (!policy) {
    return { reviewed: 0, confirmed: 0, pending: 0 };
  }
  const reviewEnabled = policy.enabled === true;
  const signals = await store.all("normalized_signal");
  const hasStoredResetReviews = signals.some((signal) =>
    Boolean(signal.data.extraction?.reset_review)
  );
  if (!reviewEnabled && !hasStoredResetReviews) {
    return { reviewed: 0, confirmed: 0, pending: 0 };
  }
  const cutoff = new Date(now).toISOString();
  const cutoffMs = Date.parse(cutoff);
  const expectedExtractor = extractorContract(config);
  const observations = await store.all("raw_observation", { latestOnly: false });
  const current = selectCurrentSignals(signals).filter((signal) =>
    matchesExtractorContract(signal, expectedExtractor)
  );
  const cache = await store.readState("reset-review", { reviews: {} });
  const authorityIds = confirmationIdentityIds(config);
  const allGrouped = groupObservationsForCutoff(observations, config, cutoff);
  const primaryGrouped = config?.live_evidence_policy
    ? groupObservationsForCutoff(observations, config, cutoff, {
        primaryOnlyAt: config.live_evidence_policy.effective_at,
      })
    : allGrouped;

  const statusIdByObsId = new Map();
  for (const observation of observations) {
    const id = statusId(observation);
    if (id && !statusIdByObsId.has(observation.record_id)) {
      statusIdByObsId.set(observation.record_id, id);
    }
  }
  const latestCausalReviewByStatusId = new Map();
  for (const signal of signals) {
    const review = signal.data.extraction?.reset_review;
    if (!review) continue;
    const completedMs = Date.parse(review.completed_at);
    const reviewCutoffMs = Date.parse(review.knowledge_cutoff);
    if (
      !Number.isFinite(completedMs) ||
      completedMs > cutoffMs ||
      !Number.isFinite(reviewCutoffMs) ||
      reviewCutoffMs > cutoffMs
    ) {
      continue;
    }
    const sid =
      signal.data.provenance?.canonical_source_url?.match(/\/status\/(\d+)/)?.[1] ??
      statusIdByObsId.get(signal.data.observation_refs?.[0]?.record_id) ??
      null;
    if (!sid) continue;
    const priorSignal = latestCausalReviewByStatusId.get(sid);
    if (
      !priorSignal ||
      signal.created_at > priorSignal.created_at ||
      (signal.created_at === priorSignal.created_at && signal.revision > priorSignal.revision)
    ) {
      latestCausalReviewByStatusId.set(sid, signal);
    }
  }

  const candidates = new Map();
  for (const observation of allGrouped.values()) {
    const id = statusId(observation);
    const age = cutoffMs - Date.parse(observation.data.published_at);
    if (!id || age < 0) continue;
    const latestReviewSignal = latestCausalReviewByStatusId.get(id) ?? null;
    const hasPriorConfirmed = Boolean(
      (latestReviewSignal &&
        latestReviewSignal.data.extraction?.reset_review?.decision === "confirmed" &&
        latestReviewSignal.data.claim?.phase === "completed" &&
        ACCEPTED_RESET_REVIEW_POLICIES.includes(
          latestReviewSignal.data.extraction.reset_review.policy_version,
        )) ||
      (!latestReviewSignal &&
        cache.reviews?.[id]?.decision === "confirmed" &&
        !cache.reviews?.[id]?.disqualified_at),
    );
    if (!reviewEnabled && !hasPriorConfirmed) continue;
    if (
      !fullHistory &&
      age > policy.lookback_days * 24 * HOUR &&
      !cache.reviews[id] &&
      !hasPriorConfirmed
    ) continue;
    if (!isObservationEligibleResetReviewAnchor(observation, allGrouped, primaryGrouped, config, authorityIds)) {
      continue;
    }
    candidates.set(id, observation);
  }

  const summary = { reviewed: 0, confirmed: 0, pending: 0 };
  let cacheDirty = false;
  const expectedPolicyHash = hashLabel(resetReviewPolicy(config));

  // Withdraw cached or canonical confirmations disqualified by new context
  // (e.g., clarifying future self-reply or banked ancestor).
  const reconciledIds = new Set(Object.keys(cache.reviews ?? {}));
  for (const signal of signals) {
    if (!signal.data.extraction?.reset_review) continue;
    if (
      signal.data.claim?.phase !== "completed" &&
      signal.data.extraction.reset_review.decision !== "confirmed"
    ) continue;
    const urlId = signal.data.provenance?.canonical_source_url?.match(/\/status\/(\d+)/)?.[1];
    if (urlId) reconciledIds.add(urlId);
  }
  for (const id of reconciledIds) {
    const prior = cache.reviews?.[id] ?? null;
    if (candidates.has(id)) continue;
    const anchor = allGrouped.get(id);
    if (!anchor) continue;
    if (isObservationEligibleResetReviewAnchor(anchor, allGrouped, primaryGrouped, config, authorityIds)) {
      continue;
    }
    const alreadyDeterministicallyConfirmed = current.some((signal) =>
      !signal.data.extraction.reset_review &&
      signal.data.claim.phase === "completed" &&
      signal.data.claim.scope.vendor === config.target.vendor &&
      scopeIncludesProduct(signal.data.claim.scope, config.target.product) &&
      signal.data.claim.scope.population === "platform" &&
      signal.data.provenance.derivation === "primary_statement" &&
      signal.data.provenance.canonical_source_url?.endsWith(`/status/${id}`)
    );
    if (alreadyDeterministicallyConfirmed) continue;

    const reviewSignalId = makeRecordId("sig", `authority-reset-review:${id}:${expectedPolicyHash}`);
    const priorSignal = signals.find((signal) => signal.record_id === reviewSignalId) ??
      signals
        .filter((signal) =>
          signal.data.extraction?.reset_review &&
          (
            signal.data.observation_refs?.[0]?.record_id === anchor.record_id ||
            signal.data.provenance?.canonical_source_url?.endsWith(`/status/${id}`)
          )
        )
        .sort((left, right) =>
          right.created_at.localeCompare(left.created_at) ||
          right.revision - left.revision
        )[0] ?? null;
    const needsWithdrawal = Boolean(
      (priorSignal && (
        priorSignal.data.claim?.phase === "completed" ||
        priorSignal.data.extraction?.reset_review?.decision === "confirmed"
      )) ||
      (prior?.decision === "confirmed" && !prior?.disqualified_at),
    );
    let withdrawnSignal = null;
    let withdrawnReview = null;
    if (needsWithdrawal) {
      const bundle = buildResetReviewBundle(anchor, observations, config, cutoff);
      const inputHash = stableReviewInputHash(bundle, config);
      const priorCreatedMs = Date.parse(priorSignal?.created_at);
      const settledAt = new Date(
        Math.max(cutoffMs, Number.isFinite(priorCreatedMs) ? priorCreatedMs : cutoffMs),
      ).toISOString();
      withdrawnReview = {
        policy_version: RESET_REVIEW_POLICY,
        policy_hash: expectedPolicyHash,
        model: DETERMINISTIC_POST_TAGGER_MODEL,
        tag: "pending_context",
        decision: "pending",
        subject: prior?.subject ?? priorSignal?.data?.extraction?.reset_review?.subject ?? "",
        is_platform_codex_scope: false,
        is_banked_or_narrow: false,
        completion_quote: "",
        confidence: 0,
        reason: "后续澄清上下文已取消该条完成确认资格，撤销原确认并转为待确认。",
        knowledge_cutoff: cutoff,
        completed_at: settledAt,
        input_hash: inputHash,
        response_hash: null,
        citations: [],
        window: halfOpenRange(
          addHours(floorHour(anchor.data.published_at), -policy.window_hours),
          addHours(floorHour(anchor.data.published_at), 1),
          "unknown",
          "unresolved authority reset window",
        ),
      };
      const auditBlobRef = await store.writeBlob(
        "semantic-reset-reviews",
        `${inputHash}:${settledAt}:disqualified`,
        { bundle, response: null, failure: "disqualified_by_context", review: withdrawnReview },
      );
      withdrawnReview.audit_blob_ref = auditBlobRef;
      const sameKeyPrior = priorSignal?.record_id === reviewSignalId ? priorSignal : null;
      withdrawnSignal = reviewSignal(anchor, withdrawnReview, config, sameKeyPrior);
      await store.append(withdrawnSignal);
      summary.pending += 1;
      if (!summary.completed_at || settledAt > summary.completed_at) {
        summary.completed_at = settledAt;
      }
    }
    if (withdrawnSignal || (prior && (!prior.disqualified_at || prior.pending_recheck_after || prior.decision === "confirmed"))) {
      const settledAt = withdrawnReview?.completed_at ?? prior?.disqualified_at ?? cutoff;
      const nextEntry = {
        ...(withdrawnReview ?? prior),
        decision: "pending",
        disqualified_at: prior?.disqualified_at ?? settledAt,
        disqualified_reason: "disqualified_by_context",
        transient_failure: false,
        ...(withdrawnSignal
          ? { attempted_at: settledAt, failure: "disqualified_by_context", signal_ref: recordRef(withdrawnSignal) }
          : { failure: prior?.failure ?? "disqualified_by_context" }),
      };
      delete nextEntry.pending_recheck_after;
      delete nextEntry.pending_input_hash;
      cache.reviews[id] = nextEntry;
      cacheDirty = true;
    }
  }

  const orderedCandidates = [...candidates.values()].sort((left, right) =>
    right.data.published_at.localeCompare(left.data.published_at)
  );
  for (const anchor of orderedCandidates) {
    const id = statusId(anchor);
    const prior = cache.reviews[id];
    const deterministicallyConfirmed = current.some((signal) =>
      !signal.data.extraction.reset_review &&
      signal.data.claim.phase === "completed" &&
      signal.data.claim.scope.vendor === config.target.vendor &&
      scopeIncludesProduct(signal.data.claim.scope, config.target.product) &&
      signal.data.claim.scope.population === "platform" &&
      signal.data.provenance.derivation === "primary_statement" &&
      signal.data.provenance.canonical_source_url?.endsWith(`/status/${id}`)
    );
    if (deterministicallyConfirmed) {
      if (prior?.pending_recheck_after || prior?.pending_input_hash) {
        const cleaned = { ...prior };
        delete cleaned.pending_recheck_after;
        delete cleaned.pending_input_hash;
        cache.reviews[id] = cleaned;
        cacheDirty = true;
      }
      continue;
    }

    const reviewSignalId = makeRecordId("sig", `authority-reset-review:${id}:${expectedPolicyHash}`);
    const existingCurrentSignal = signals.find((signal) =>
      signal.record_id === reviewSignalId &&
      matchesExtractorContract(signal, expectedExtractor)
    ) ?? null;
    const bundle = buildResetReviewBundle(anchor, observations, config, cutoff);
    const inputHash = stableReviewInputHash(bundle, config);
    if (
      !prior?.disqualified_at &&
      existingCurrentSignal?.data?.claim?.phase === "completed" &&
      existingCurrentSignal.data.extraction?.reset_review?.decision === "confirmed" &&
      Date.parse(existingCurrentSignal.data.available_at) <= cutoffMs &&
      resetReviewEvidenceValid(
        existingCurrentSignal.data.extraction.reset_review,
        anchor,
        observations,
        config,
      ) &&
      (prior?.input_hash === inputHash || !reviewEnabled || !prior)
    ) {
      if (prior?.pending_recheck_after || prior?.pending_input_hash) {
        const cleaned = { ...prior };
        delete cleaned.pending_recheck_after;
        delete cleaned.pending_input_hash;
        cache.reviews[id] = cleaned;
        cacheDirty = true;
      }
      continue;
    }
    if (
      !prior?.disqualified_at &&
      existingCurrentSignal?.data?.extraction?.reset_review?.decision === "pending" &&
      existingCurrentSignal.data.extraction.reset_review.policy_version === RESET_REVIEW_POLICY &&
      existingCurrentSignal.data.extraction.reset_review.input_hash === inputHash &&
      Date.parse(existingCurrentSignal.data.available_at) <= cutoffMs
    ) {
      continue;
    }

    // Carry forward already-confirmed v2/v3 reviews without re-tagging.
    const isCausalPriorConfirmed = (review) => {
      if (
        !review ||
        review.decision !== "confirmed" ||
        ![LEGACY_RESET_REVIEW_POLICY_V2, LEGACY_RESET_REVIEW_POLICY_V3].includes(
          review.policy_version,
        )
      ) {
        return false;
      }
      const completedMs = Date.parse(review.completed_at);
      const reviewCutoffMs = Date.parse(review.knowledge_cutoff);
      return Number.isFinite(completedMs) &&
        completedMs <= cutoffMs &&
        Number.isFinite(reviewCutoffMs) &&
        reviewCutoffMs <= cutoffMs &&
        resetReviewEvidenceValid(review, anchor, observations, config);
    };
    const latestReviewSignal = latestCausalReviewByStatusId.get(id) ?? null;
    const priorConfirmedSignal =
      latestReviewSignal && isCausalPriorConfirmed(latestReviewSignal.data.extraction?.reset_review)
        ? latestReviewSignal
        : null;
    const priorConfirmedReview = !prior?.disqualified_at
      ? (priorConfirmedSignal?.data?.extraction?.reset_review ??
          (!latestReviewSignal && isCausalPriorConfirmed(prior) ? prior : null))
      : null;

    if (priorConfirmedReview && !bundle.incomplete) {
      const completionQuote = extractAnchorCompletionQuote(priorConfirmedReview, anchor);
      if (completionQuote) {
        const priorSignalForKey = signals.find((signal) => signal.record_id === reviewSignalId) ?? null;
        const priorCompletedMs = Date.parse(priorConfirmedReview.completed_at);
        const priorKeyCreatedMs = Date.parse(priorSignalForKey?.created_at);
        const carriedCompletedAt = new Date(Math.max(
          cutoffMs,
          Number.isFinite(priorCompletedMs) ? priorCompletedMs : cutoffMs,
          Number.isFinite(priorKeyCreatedMs) ? priorKeyCreatedMs : cutoffMs,
        )).toISOString();
        const carriedReview = {
          policy_version: RESET_REVIEW_POLICY,
          policy_hash: expectedPolicyHash,
          model: priorConfirmedReview.model || DETERMINISTIC_POST_TAGGER_MODEL,
          ...(priorConfirmedReview.tag ? { tag: priorConfirmedReview.tag } : {}),
          decision: "confirmed",
          subject: String(priorConfirmedReview.subject ?? "").slice(0, 100),
          is_platform_codex_scope: true,
          is_banked_or_narrow: false,
          completion_quote: completionQuote,
          confidence: priorConfirmedReview.confidence,
          reason: String(priorConfirmedReview.reason ?? "复用历史已验证的权威重置确认。").slice(0, 1000),
          knowledge_cutoff: cutoff,
          completed_at: carriedCompletedAt,
          input_hash: inputHash,
          response_hash: priorConfirmedReview.response_hash,
          citations: [{
            observation_ref: recordRef(anchor),
            quote: completionQuote,
            purpose: "completion",
          }],
          window: halfOpenRange(
            addHours(floorHour(anchor.data.published_at), -policy.window_hours),
            addHours(floorHour(anchor.data.published_at), 1),
            "unknown",
            "unresolved authority reset window",
          ),
        };
        if (resetReviewEvidenceValid(carriedReview, anchor, observations, config)) {
          const auditBlobRef = await store.writeBlob(
            "semantic-reset-reviews",
            `${inputHash}:${carriedCompletedAt}:carryover`,
            {
              bundle,
              carried_over_from: {
                policy_version: priorConfirmedReview.policy_version,
                policy_hash: priorConfirmedReview.policy_hash,
                completed_at: priorConfirmedReview.completed_at,
              },
              review: carriedReview,
            },
          );
          carriedReview.audit_blob_ref = auditBlobRef;
          const signal = reviewSignal(anchor, carriedReview, config, priorSignalForKey, {
            extraRefs: priorConfirmedSignal?.data?.observation_refs ?? [],
          });
          await store.append(signal);
          cache.reviews[id] = {
            ...carriedReview,
            attempted_at: carriedCompletedAt,
            failure: null,
            transient_failure: false,
            signal_ref: recordRef(signal),
          };
          await store.writeState("reset-review", cache);
          cacheDirty = false;
          summary.confirmed += 1;
          if (!summary.completed_at || carriedCompletedAt > summary.completed_at) {
            summary.completed_at = carriedCompletedAt;
          }
          continue;
        }
      }
    }

    if (!reviewEnabled) continue;

    if (!prior?.disqualified_at && prior?.input_hash === inputHash && prior.response_hash) {
      if (prior.pending_recheck_after || prior.pending_input_hash) {
        const cleaned = { ...prior };
        delete cleaned.pending_recheck_after;
        delete cleaned.pending_input_hash;
        cache.reviews[id] = cleaned;
        cacheDirty = true;
      }
      continue;
    }

    const tagged = tagAuthorityResetPost(anchor, observations, config, cutoff);
    if (!tagged.eligible) continue;

    const completedAt = new Date(Math.max(cutoffMs, new Date(clock()).getTime())).toISOString();
    const isConfirmed =
      tagged.tag !== "pending_context" &&
      tagged.score >= policy.minimum_confidence &&
      tagged.completion_quote.trim().length >= 3 &&
      text(anchor).includes(tagged.completion_quote);
    const review = {
      policy_version: RESET_REVIEW_POLICY,
      policy_hash: expectedPolicyHash,
      model: DETERMINISTIC_POST_TAGGER_MODEL,
      tag: tagged.tag,
      decision: isConfirmed ? "confirmed" : "pending",
      subject: tagged.tag,
      is_platform_codex_scope: isConfirmed,
      is_banked_or_narrow: false,
      completion_quote: isConfirmed ? tagged.completion_quote : "",
      confidence: isConfirmed ? tagged.score : 0,
      reason: tagged.reason.slice(0, 1000),
      knowledge_cutoff: cutoff,
      completed_at: completedAt,
      input_hash: inputHash,
      response_hash: isConfirmed
        ? hashLabel({
            policy_version: RESET_REVIEW_POLICY,
            tag: tagged.tag,
            score: tagged.score,
            completion_quote: tagged.completion_quote,
            input_hash: inputHash,
          })
        : null,
      citations: isConfirmed
        ? [{ observation_ref: recordRef(anchor), quote: tagged.completion_quote, purpose: "completion" }]
        : [],
      window: halfOpenRange(
        addHours(floorHour(anchor.data.published_at), -policy.window_hours),
        addHours(floorHour(anchor.data.published_at), 1),
        "unknown",
        "unresolved authority reset window",
      ),
    };
    if (isConfirmed && !resetReviewEvidenceValid(review, anchor, observations, config)) {
      review.decision = "pending";
      review.tag = "pending_context";
      review.subject = "pending_context";
      review.is_platform_codex_scope = false;
      review.completion_quote = "";
      review.confidence = 0;
      review.response_hash = null;
      review.citations = [];
      review.reason = `原文证据校验未通过，待确认。${review.reason}`.slice(0, 1000);
    }

    const auditBlobRef = await store.writeBlob(
      "semantic-reset-reviews",
      `${inputHash}:${completedAt}`,
      { bundle, tagged, failure: review.decision === "pending" ? "evidence_window_incomplete" : null, review },
    );
    review.audit_blob_ref = auditBlobRef;
    const priorSignal = signals.find((signal) => signal.record_id === reviewSignalId) ?? null;
    const signal = reviewSignal(anchor, review, config, priorSignal, { contextRef: tagged.context_ref });
    await store.append(signal);
    cache.reviews[id] = {
      ...review,
      attempted_at: completedAt,
      failure: review.decision === "pending" ? "evidence_window_incomplete" : null,
      transient_failure: false,
      signal_ref: recordRef(signal),
    };
    await store.writeState("reset-review", cache);
    cacheDirty = false;
    summary.reviewed += 1;
    summary[review.decision] += 1;
    summary.completed_at = completedAt;
  }

  if (cacheDirty) {
    await store.writeState("reset-review", cache);
  }
  return summary;
}
