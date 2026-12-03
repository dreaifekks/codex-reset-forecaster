export const CLAUSE_WIDE_FUTURE_OR_CONDITIONAL_PREFIX = new RegExp([
  String.raw`\b(?:if|unless|whether|will|won['’]?t|i['’]?ll|we['’]?ll|going\s+to|should\s+(?:be|have)|would\s+(?:be|have)|could\s+(?:be|have)|might\s+(?:be|have)|let\s+(?:you|me|us)\s+know)\b`,
].join("|"), "i");

export const LOCAL_TEMPORAL_CONDITIONAL_PREFIX =
  /\b(?:when|until|before|after)\b|\bonce\b(?!\s+again\b)/i;

export function hasConditionalOrFutureCompletionPrefix(clause, matchIndex) {
  if (/\?/.test(clause)) return true;
  const prefix = String(clause ?? "").slice(0, matchIndex);
  const localPrefix = prefix.split(/[,;:]/).at(-1) ?? "";
  return (
    CLAUSE_WIDE_FUTURE_OR_CONDITIONAL_PREFIX.test(prefix) ||
    LOCAL_TEMPORAL_CONDITIONAL_PREFIX.test(localPrefix)
  );
}

export function clauseMatchesUnconditionalPattern(clause, pattern) {
  if (/\?/.test(clause)) return false;
  const globalPattern = new RegExp(
    pattern.source,
    pattern.flags.includes("g") ? pattern.flags : `${pattern.flags}g`,
  );
  for (const match of String(clause ?? "").matchAll(globalPattern)) {
    if (!hasConditionalOrFutureCompletionPrefix(clause, match.index)) {
      return true;
    }
  }
  return false;
}
