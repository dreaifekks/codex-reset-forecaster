#!/usr/bin/env bash
set -euo pipefail

[[ $# -eq 1 && -n "$1" ]] || { echo "Usage: $0 <image>" >&2; exit 2; }

readonly IMAGE="$1"
readonly DATA_DIR="$(mktemp -d "${TMPDIR:-/tmp}/crf-smoke-XXXXXX")"
WEB_CID=""
trap '[[ -n "${WEB_CID:-}" ]] && docker rm -f "$WEB_CID" >/dev/null 2>&1 || true; rm -rf "$DATA_DIR"' EXIT

readonly SEC_FLAGS=(
  --read-only --cap-drop ALL --security-opt no-new-privileges:true
  --tmpfs /tmp:size=64m,mode=1777 --user "$(id -u):$(id -g)" -e HOME=/tmp
)

echo "[smoke] 1/4 Plane 2 + Plane 3 demo-seed..."
docker run --rm "${SEC_FLAGS[@]}" \
  -e RESET_DATA_DIR=/data -v "${DATA_DIR}:/data" "$IMAGE" \
  node --disable-warning=ExperimentalWarning src/cli.mjs demo-seed >/dev/null
[[ -s "${DATA_DIR}/published/serving-snapshot.json" && -s "${DATA_DIR}/canonical/canonical.sqlite" ]] || {
  echo "[smoke] demo-seed did not materialize expected snapshot and sqlite db" >&2
  exit 1
}

echo "[smoke] 2/4 Alpine tar.gz archive round-trip..."
docker run --rm "${SEC_FLAGS[@]}" -v "${DATA_DIR}:/data:ro" "$IMAGE" \
  node --input-type=module -e '
    import fs from "node:fs/promises";
    import { packDirectoryToTarGz, extractTarGzToDirectory } from "./src/storage/tar-archive.mjs";
    const buf = await packDirectoryToTarGz("/data");
    await fs.writeFile("/tmp/smoke-backup.tar.gz", buf);
    const res = await extractTarGzToDirectory(buf, "/tmp/smoke-restore");
    if (res.files < 2 || !res.paths.includes("published/serving-snapshot.json")) {
      throw new Error(`Unexpected tar round-trip: ${JSON.stringify(res)}`);
    }
    console.log(`[smoke] tar ok (${res.files} files, ${buf.length} bytes)`);
  '

echo "[smoke] 3/4 Live config load + collector healthcheck..."
docker run --rm "${SEC_FLAGS[@]}" \
  -e RESET_CONFIG=/app/config/tibo-authority-live.json -e RESET_DATA_DIR=/data \
  -v "${DATA_DIR}:/data:ro" "$IMAGE" node src/collector-healthcheck.mjs

echo "[smoke] 4/4 Plane 1 read-only web server..."
WEB_CID="$(docker run -d "${SEC_FLAGS[@]}" -p 127.0.0.1:0:8787 \
  -e RESET_DATA_DIR=/data -v "${DATA_DIR}:/data:ro" \
  "$IMAGE" node src/web-server.mjs --demo)"

port_line="$(docker port "$WEB_CID" 8787/tcp | head -n 1)"
base_url="http://127.0.0.1:${port_line##*:}"

deadline=$((SECONDS + 30))
while (( SECONDS < deadline )); do
  curl -fsS "${base_url}/api/live" >/dev/null 2>&1 && break
  sleep 1
done
if ! curl -fsS "${base_url}/api/live" >/dev/null; then
  echo "[smoke] web container failed to become live" >&2
  docker logs "$WEB_CID" >&2 || true
  exit 1
fi

fetch_ok() {
  local path="$1" body
  if ! body="$(curl -fsS "${base_url}${path}")"; then
    echo "[smoke] request failed: GET ${path}" >&2
    docker logs "$WEB_CID" >&2 || true
    exit 1
  fi
  printf '%s' "$body"
}

fetch_ok "/api/health" >/dev/null
fetch_ok "/api/readiness" | node -e '
  const data = JSON.parse(require("node:fs").readFileSync(0, "utf8"));
  if (typeof data !== "object" || data === null) process.exit(1);
'
fetch_ok "/api/forecast/current" | node -e '
  const data = JSON.parse(require("node:fs").readFileSync(0, "utf8"));
  if (data.record_type !== "prediction" || !Array.isArray(data.data?.slots) || data.data.slots.length !== 168) {
    console.error("[smoke] unexpected /api/forecast/current payload:", Object.keys(data));
    process.exit(1);
  }
'
html_zh="$(fetch_ok "/")"
[[ "${html_zh,,}" == *"<html"* ]] || { echo "[smoke] / did not return HTML" >&2; exit 1; }
html_en="$(fetch_ok "/en")"
[[ "${html_en,,}" == *"<html"* ]] || { echo "[smoke] /en did not return HTML" >&2; exit 1; }
atom_xml="$(fetch_ok "/feed.xml")"
[[ "$atom_xml" == *"<feed"* ]] || { echo "[smoke] /feed.xml did not return Atom XML" >&2; exit 1; }

echo "[smoke] All container E2E checks passed for ${IMAGE}"
