#!/usr/bin/env bash
set -euo pipefail

readonly TAG_RE='^v[0-9]+\.[0-9]+\.[0-9]+(-[0-9A-Za-z._-]+)?$'
readonly SHA_RE='^[0-9a-f]{40}$'
readonly COMPOSE_PROFILES=(--profile telegram --profile telegram-en)
readonly SERVICES=(forecaster-web forecaster-collector reset-forecaster-bot reset-forecaster-bot-en)

_CRF_DOCKER_CFG=""
trap '[[ -n "${_CRF_DOCKER_CFG:-}" ]] && rm -rf "$_CRF_DOCKER_CFG"' EXIT

validate_args() {
  local tag="$1" sha="$2" mode="${3:-}"
  [[ "$tag" =~ $TAG_RE ]] || { echo "deploy: invalid tag: $tag" >&2; exit 2; }
  [[ "$sha" =~ $SHA_RE ]] || { echo "deploy: invalid sha: $sha" >&2; exit 2; }
  [[ -z "$mode" || "$mode" == "reprocess" ]] || { echo "deploy: invalid mode: $mode" >&2; exit 2; }
}

read_env_value() {
  local env_file="$1" key="$2" value="$3" line raw
  [[ -r "$env_file" ]] || { printf '%s\n' "$value"; return 0; }
  while IFS= read -r line || [[ -n "$line" ]]; do
    line="${line%$'\r'}"
    [[ "$line" =~ ^[[:space:]]*(#|$) ]] && continue
    if [[ "$line" =~ ^[[:space:]]*(export[[:space:]]+)?${key}[[:space:]]*=(.*)$ ]]; then
      raw="${BASH_REMATCH[2]}"
      raw="${raw#"${raw%%[![:space:]]*}"}"
      raw="${raw%"${raw##*[![:space:]]}"}"
      if [[ "$raw" =~ ^\"(.*)\"$ || "$raw" =~ ^\'(.*)\'$ ]]; then raw="${BASH_REMATCH[1]}"; fi
      value="$raw"
    fi
  done < "$env_file"
  printf '%s\n' "$value"
}

wait_for_healthy() {
  local host_port="$1"
  local timeout="${CRF_HEALTH_TIMEOUT_SECONDS:-90}"
  local interval="${CRF_HEALTH_INTERVAL_SECONDS:-3}"
  local deadline=$((SECONDS + timeout)) svc cid status all_ok

  while true; do
    all_ok=1
    for svc in "${SERVICES[@]}"; do
      cid="$(docker compose "${COMPOSE_PROFILES[@]}" ps -q "$svc" 2>/dev/null | head -n 1 || true)"
      status=""
      [[ -n "$cid" ]] && status="$(docker inspect -f '{{.State.Health.Status}}' "$cid" 2>/dev/null || true)"
      [[ "$status" == "healthy" ]] || { all_ok=0; break; }
    done
    if [[ "$all_ok" -eq 1 ]] \
      && curl -fsS "http://127.0.0.1:${host_port}/api/live" >/dev/null 2>&1 \
      && curl -fsS "http://127.0.0.1:${host_port}/api/health" >/dev/null 2>&1; then
      return 0
    fi
    (( SECONDS >= deadline )) && break
    sleep "$interval"
  done
  echo "deploy: health check timed out after ${timeout}s" >&2
  return 1
}

run_ci() {
  local tag="$1" sha="$2" mode="${3:-}"
  validate_args "$tag" "$sha" "$mode"

  local ssh_target="" ssh_opts=()
  if [[ -n "${CRF_SSH_TARGET:-}" ]]; then
    ssh_target="$CRF_SSH_TARGET"
  elif [[ -r "${HOME}/.ssh/config" ]] && grep -q '^Host crf-deploy-target$' "${HOME}/.ssh/config"; then
    ssh_target="crf-deploy-target"
  elif [[ -n "${CRF_DEPLOY_HOST:-}" ]]; then
    local hostport="${CRF_DEPLOY_HOST#*@}" ssh_user="${CRF_DEPLOY_HOST%@*}"
    if [[ "$hostport" =~ ^(.+):([0-9]+)$ ]]; then
      ssh_opts=(-p "${BASH_REMATCH[2]}")
      ssh_target="${ssh_user}@${BASH_REMATCH[1]}"
    else
      ssh_target="$CRF_DEPLOY_HOST"
    fi
  else
    echo "deploy: CRF_DEPLOY_HOST or ~/.ssh/config crf-deploy-target is required" >&2
    exit 2
  fi

  local auth_payload=""
  if [[ -n "${CRF_GHCR_USER:-}" && -n "${CRF_GHCR_TOKEN:-}" ]]; then
    auth_payload="${CRF_GHCR_USER}:${CRF_GHCR_TOKEN}"$'\n'
  fi

  printf '%s' "$auth_payload" | ssh -o BatchMode=yes -o ConnectTimeout=15 -o StrictHostKeyChecking=yes \
    "${ssh_opts[@]}" "$ssh_target" "deploy ${tag} ${sha}${mode:+ ${mode}}"
}

run_live() {
  local tag="$1" sha="$2" mode="${3:-}"
  validate_args "$tag" "$sha" "$mode"

  cd "${CRF_LIVE_DIR:-$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd -P)}"
  local lock_file
  lock_file="$(git rev-parse --git-path crf-deploy.lock)"
  exec 9>"$lock_file"
  flock -w 600 9 || { echo "deploy: lock timeout ${lock_file}" >&2; exit 1; }

  if [[ -n "$(git status --porcelain --untracked-files=no)" ]]; then
    echo "deploy: tracked working tree is dirty; aborting" >&2
    git status --short --untracked-files=no >&2
    exit 1
  fi

  local host_port s3_sync_enabled
  host_port="$(read_env_value .env RESET_HOST_PORT 8799)"
  s3_sync_enabled="$(read_env_value .env S3_SYNC_ENABLED false)"
  [[ "$host_port" =~ ^[0-9]+$ ]] || host_port="8799"

  local image_repo="${CRF_IMAGE_REPO:-ghcr.io/dreaifekks/codex-reset-forecaster}"
  local target_image="${image_repo}:${tag}"

  if [[ -n "${CRF_GHCR_TOKEN:-}" ]]; then
    _CRF_DOCKER_CFG="$(mktemp -d "${TMPDIR:-/tmp}/crf-docker-cfg-XXXXXX")"
    chmod 700 "$_CRF_DOCKER_CFG"
    printf '%s\n' "$CRF_GHCR_TOKEN" | DOCKER_CONFIG="$_CRF_DOCKER_CFG" \
      docker login ghcr.io -u "${CRF_GHCR_USER:-dreaifekks}" --password-stdin >/dev/null
    DOCKER_CONFIG="$_CRF_DOCKER_CFG" docker pull "$target_image"
    rm -rf "$_CRF_DOCKER_CFG"
    _CRF_DOCKER_CFG=""
  else
    docker pull "$target_image"
  fi

  if [[ "${s3_sync_enabled,,}" == "true" ]]; then
    echo "deploy: running pre-cutover S3/R2 backup..."
    local collector_cid running=""
    collector_cid="$(docker compose ps -q forecaster-collector 2>/dev/null | head -n 1 || true)"
    [[ -n "$collector_cid" ]] && running="$(docker inspect -f '{{.State.Running}}' "$collector_cid" 2>/dev/null || true)"
    if [[ "$running" == "true" ]]; then
      docker compose exec -T forecaster-collector node --disable-warning=ExperimentalWarning src/cli.mjs batch s3-backup
    else
      RESET_IMAGE="$target_image" docker compose run --rm --no-deps -T forecaster-collector \
        node --disable-warning=ExperimentalWarning src/cli.mjs batch s3-backup
    fi
  fi

  local prev_branch prev_sha prev_img_id="" has_rollback=0 svc cid
  prev_branch="$(git symbolic-ref -q --short HEAD || true)"
  prev_sha="$(git rev-parse HEAD)"
  for svc in forecaster-web forecaster-collector; do
    cid="$(docker compose ps -q "$svc" 2>/dev/null | head -n 1 || true)"
    [[ -n "$cid" ]] && prev_img_id="$(docker inspect -f '{{.Image}}' "$cid" 2>/dev/null || true)"
    [[ -n "$prev_img_id" ]] && break
  done
  if [[ -n "$prev_img_id" ]]; then
    docker image tag "$prev_img_id" crf-rollback:previous
    has_rollback=1
  fi

  local cutover_ok=1
  git checkout --detach -f "$sha" || cutover_ok=0
  if [[ "$cutover_ok" -eq 1 && "$mode" == "reprocess" ]]; then
    echo "deploy: running canonical reprocess + optimize..."
    docker compose stop forecaster-collector \
      && RESET_IMAGE="$target_image" docker compose run --rm --no-deps -T forecaster-collector \
        node --disable-warning=ExperimentalWarning src/cli.mjs batch reprocess --apply --baseline-notifications \
      && RESET_IMAGE="$target_image" docker compose run --rm --no-deps -T forecaster-collector \
        node --disable-warning=ExperimentalWarning src/cli.mjs batch optimize --publish \
      && RESET_IMAGE="$target_image" docker compose run --rm --no-deps -T forecaster-collector \
        node --disable-warning=ExperimentalWarning src/cli.mjs collector-once --no-collect \
      || cutover_ok=0
  fi
  if [[ "$cutover_ok" -eq 1 ]]; then
    RESET_IMAGE="$target_image" docker compose "${COMPOSE_PROFILES[@]}" up -d --no-build --remove-orphans \
      && wait_for_healthy "$host_port" \
      || cutover_ok=0
  fi

  if [[ "$cutover_ok" -ne 1 ]]; then
    local fail_log
    fail_log="$(git rev-parse --git-path crf-deploy-failure.log)"
    echo "deploy: cutover failed; saving container logs to ${fail_log} and rolling back..." >&2
    docker compose "${COMPOSE_PROFILES[@]}" ps >&2 || true
    (umask 077 && docker compose "${COMPOSE_PROFILES[@]}" logs --tail=80 >"$fail_log" 2>&1) || true
    if [[ -n "$prev_branch" && "$(git rev-parse --verify "$prev_branch" 2>/dev/null || true)" == "$prev_sha" ]]; then
      git checkout -f "$prev_branch" >&2 || git checkout --detach -f "$prev_sha" >&2 || true
    else
      git checkout --detach -f "$prev_sha" >&2 || true
    fi
    if [[ "$has_rollback" -eq 1 ]]; then
      RESET_IMAGE="crf-rollback:previous" docker compose "${COMPOSE_PROFILES[@]}" up -d --no-build --remove-orphans >&2 || true
      local rb_deadline=$((SECONDS + ${CRF_ROLLBACK_TIMEOUT_SECONDS:-60}))
      local rb_interval="${CRF_HEALTH_INTERVAL_SECONDS:-2}"
      local rb_ok=0
      while true; do
        if curl -fsS "http://127.0.0.1:${host_port}/api/live" >/dev/null 2>&1; then
          echo "deploy: rollback verified (/api/live 200)" >&2
          rb_ok=1
          break
        fi
        (( SECONDS >= rb_deadline )) && break
        sleep "$rb_interval"
      done
      [[ "$rb_ok" -eq 1 ]] || echo "deploy: WARNING rollback health check timed out" >&2
    fi
    exit 1
  fi

  docker image tag "$target_image" "${image_repo}:latest"
  [[ "$has_rollback" -eq 1 ]] && docker image rm -f crf-rollback:previous >/dev/null 2>&1 || true
  docker image prune -f >/dev/null 2>&1 || true
  echo "deploy: ok tag=${tag} sha=${sha:0:7} image=${target_image} mode=${mode:-standard} port=${host_port}"
}

main() {
  local subcmd="${1:-}"
  shift || true
  case "$subcmd" in
    ci) [[ $# -ge 2 && $# -le 3 ]] || { echo "Usage: $0 ci <tag> <sha> [reprocess]" >&2; exit 2; }; run_ci "$@" ;;
    live) [[ $# -ge 2 && $# -le 3 ]] || { echo "Usage: $0 live <tag> <sha> [reprocess]" >&2; exit 2; }; run_live "$@" ;;
    *) echo "Usage: $0 <ci|live> <tag> <sha> [reprocess]" >&2; exit 2 ;;
  esac
}

main "$@"
