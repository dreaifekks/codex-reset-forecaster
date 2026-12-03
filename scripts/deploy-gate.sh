#!/usr/bin/env bash
set -euo pipefail

_CRF_GATE_TMP=""
trap '[[ -n "${_CRF_GATE_TMP:-}" ]] && rm -f "$_CRF_GATE_TMP"' EXIT

main() {
  local cmd="${SSH_ORIGINAL_COMMAND:-}"
  if [[ "$cmd" == *$'\n'* || "$cmd" == *$'\r'* ]]; then
    echo "deploy-gate: multiline commands are forbidden" >&2
    exit 2
  fi
  if [[ ! "$cmd" =~ ^deploy\ (v[0-9]+\.[0-9]+\.[0-9]+(-[0-9A-Za-z._-]+)?)\ ([0-9a-f]{40})(\ reprocess)?$ ]]; then
    echo "deploy-gate: rejected command" >&2
    exit 2
  fi

  local tag="${BASH_REMATCH[1]}"
  local sha="${BASH_REMATCH[3]}"
  local mode="${BASH_REMATCH[4]# }"

  local repo_dir
  repo_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd -P)"
  cd "$repo_dir"

  if ! git fetch -q --force origin \
    +refs/heads/master:refs/remotes/origin/master \
    "+refs/tags/${tag}:refs/tags/${tag}"; then
    echo "deploy-gate: failed to fetch origin/master or tag ${tag}" >&2
    exit 2
  fi

  local resolved_sha
  resolved_sha="$(git rev-parse --verify "refs/tags/${tag}^{commit}" 2>/dev/null || true)"
  if [[ "$resolved_sha" != "$sha" ]]; then
    echo "deploy-gate: tag ${tag} does not match requested commit ${sha}" >&2
    exit 2
  fi
  if ! git merge-base --is-ancestor "$sha" refs/remotes/origin/master; then
    echo "deploy-gate: commit ${sha} is not an ancestor of origin/master" >&2
    exit 2
  fi

  _CRF_GATE_TMP="$(mktemp "${TMPDIR:-/tmp}/crf-deploy-XXXXXX.sh")"
  git show "${sha}:scripts/deploy.sh" > "$_CRF_GATE_TMP"

  local status=0
  CRF_LIVE_DIR="$repo_dir" \
    bash "$_CRF_GATE_TMP" live "$tag" "$sha" ${mode:+"$mode"} </dev/null || status=$?

  rm -f "$_CRF_GATE_TMP"
  _CRF_GATE_TMP=""
  exit "$status"
}

main "$@"
