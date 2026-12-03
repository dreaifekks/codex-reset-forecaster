import fs from "node:fs/promises";
import path from "node:path";
import { projectRoot } from "../core/config.mjs";
import { hashLabel } from "../core/hash.mjs";
import {
  parseProbabilityProfileHorizon,
  projectNotificationCalibration,
} from "../core/calibration-contract.mjs";
import {
  assessPredictionFreshness,
  computeProviderFreshnessFromStates,
  projectDynamicReadiness,
} from "../core/freshness.mjs";
import {
  isServingSnapshotUsable,
  SERVING_SNAPSHOT_SCHEMA_VERSION,
  servingSnapshotConfig,
} from "../core/serving-snapshot-contract.mjs";
import { renderPublicationAtom } from "../notifications/feed.mjs";
import {
  normalizedNotificationPreferences,
  renderProbabilityAtom,
} from "../notifications/probability-feed.mjs";

export {
  isServingSnapshotUsable,
  SERVING_SNAPSHOT_SCHEMA_VERSION,
  servingSnapshotConfig,
};

const PUBLIC_DIR = path.join(projectRoot, "public");
const MIME_TYPES = new Map([
  [".html", "text/html; charset=utf-8"],
  [".css", "text/css; charset=utf-8"],
  [".js", "text/javascript; charset=utf-8"],
  [".svg", "image/svg+xml"],
  [".png", "image/png"],
  [".xml", "application/xml; charset=utf-8"],
  [".txt", "text/plain; charset=utf-8"],
  [".json", "application/json; charset=utf-8"],
  [".webmanifest", "application/manifest+json; charset=utf-8"],
]);
const STATIC_ROUTE_FILES = new Map([
  ["/", "index.html"],
  ["/accuracy", "accuracy.html"],
  ["/en", "en/index.html"],
  ["/en/accuracy", "en/accuracy.html"],
]);
const CANONICAL_STATIC_REDIRECTS = new Map([
  ["/index.html", "/"],
  ["/accuracy/", "/accuracy"],
  ["/accuracy.html", "/accuracy"],
  ["/en/", "/en"],
  ["/en/index.html", "/en"],
  ["/en/accuracy/", "/en/accuracy"],
  ["/en/accuracy.html", "/en/accuracy"],
]);
const MAX_WEB_PUSH_REQUEST_BYTES = 16 * 1024;
const SERVING_SNAPSHOT_DEFAULT_CADENCE_MINUTES = 10;
const SERVING_SNAPSHOT_CADENCE_MULTIPLIER = 3;
const IMMUTABLE_SNAPSHOT_CACHE_CONTROL =
  "public, max-age=31536000, immutable";
const NOTIFICATION_CALIBRATION_CACHE_CONTROL =
  "public, max-age=600, stale-while-revalidate=3600";
const FORECAST_INPUT_VIEW_SCHEMA_VERSION =
  "notification-forecast-input-view/1";

function requestedForecastInputHorizons(searchParams) {
  const values = searchParams.getAll("horizon_hours");
  if (values.length === 0) return null;
  const horizons = values.map(parseProbabilityProfileHorizon);
  if (new Set(horizons).size !== horizons.length) {
    throw new TypeError("Forecast input horizon_hours values must be unique");
  }
  return horizons.sort((left, right) => left - right);
}

function projectForecastInputHorizons(input, horizons) {
  if (!Array.isArray(input?.probabilities) || input.probabilities.length !== 168) {
    throw new TypeError("Forecast input projection requires 168 probabilities");
  }
  const { probabilities, schema_version: sourceSchemaVersion, ...metadata } = input;
  return {
    ...structuredClone(metadata),
    schema_version: FORECAST_INPUT_VIEW_SCHEMA_VERSION,
    source_schema_version: sourceSchemaVersion,
    horizon_probabilities: horizons.map((horizonHours) => ({
      horizon_hours: horizonHours,
      probability: probabilities[horizonHours - 1],
    })),
  };
}

function projectForecastInputPage(page, horizons) {
  if (horizons === null) return page;
  return {
    ...page,
    horizon_hours: horizons,
    inputs: page.inputs.map((input) =>
      projectForecastInputHorizons(input, horizons)
    ),
  };
}

function sendJson(response, status, value) {
  response.writeHead(status, {
    "content-type": "application/json; charset=utf-8",
    "cache-control": "no-store",
  });
  response.end(JSON.stringify(value));
}

function sendSemanticUnavailable(response, value) {
  response.forecasterSemanticUnavailable = true;
  sendJson(response, 503, value);
}

function ifNoneMatch(header, etag) {
  if (typeof header !== "string") return false;
  return header.split(",").some((candidate) => {
    const tag = candidate.trim();
    return tag === "*" || tag === etag || tag === `W/${etag}`;
  });
}

function sendImmutableJson(request, response, value, etag) {
  const headers = {
    "content-type": "application/json; charset=utf-8",
    "cache-control": IMMUTABLE_SNAPSHOT_CACHE_CONTROL,
    etag,
  };
  if (ifNoneMatch(request.headers["if-none-match"], etag)) {
    response.writeHead(304, headers);
    response.end();
    return;
  }
  response.writeHead(200, headers);
  response.end(request.method === "HEAD" ? undefined : JSON.stringify(value));
}

function sendCacheableJson(request, response, value) {
  const body = JSON.stringify(value);
  const etag = `"${hashLabel(body).slice("sha256:".length)}"`;
  const headers = {
    "content-type": "application/json; charset=utf-8",
    "cache-control": NOTIFICATION_CALIBRATION_CACHE_CONTROL,
    etag,
  };
  if (ifNoneMatch(request.headers["if-none-match"], etag)) {
    response.writeHead(304, headers);
    response.end();
    return;
  }
  response.writeHead(200, headers);
  response.end(request.method === "HEAD" ? undefined : body);
}

function sendAtom(request, response, value) {
  const headers = {
    "content-type": "application/atom+xml; charset=utf-8",
    "cache-control": "no-cache",
    etag: value.etag,
  };
  if (ifNoneMatch(request.headers["if-none-match"], value.etag)) {
    response.writeHead(304, headers);
    response.end();
    return;
  }
  response.writeHead(200, headers);
  response.end(request.method === "HEAD" ? undefined : value.body);
}

async function readJsonBody(request, limit = MAX_WEB_PUSH_REQUEST_BYTES) {
  if (
    !String(request.headers["content-type"] ?? "")
      .toLowerCase()
      .startsWith("application/json")
  ) {
    const error = new Error("Request content type must be application/json");
    error.code = "unsupported_media_type";
    throw error;
  }
  const declared = Number(request.headers["content-length"] ?? 0);
  if (Number.isFinite(declared) && declared > limit) {
    const error = new Error("Request body exceeds 16 KiB");
    error.code = "payload_too_large";
    throw error;
  }
  const chunks = [];
  let bytes = 0;
  for await (const chunk of request) {
    bytes += chunk.length;
    if (bytes > limit) {
      const error = new Error("Request body exceeds 16 KiB");
      error.code = "payload_too_large";
      throw error;
    }
    chunks.push(chunk);
  }
  try {
    return JSON.parse(Buffer.concat(chunks).toString("utf8"));
  } catch {
    const error = new Error("Request body must contain valid JSON");
    error.code = "invalid_json";
    throw error;
  }
}

function webPushErrorStatus(error) {
  return ({
    unsupported_media_type: 415,
    payload_too_large: 413,
    invalid_json: 400,
    invalid_subscription: 400,
    endpoint_not_allowed: 400,
    origin_not_allowed: 403,
    web_push_disabled: 503,
    subscription_limit_reached: 503,
  })[error?.code] ?? 500;
}

function securityHeaders(response) {
  response.setHeader(
    "content-security-policy",
    "default-src 'self'; img-src 'self' data:; style-src 'self' 'unsafe-inline' https://fonts.googleapis.com; font-src 'self' https://fonts.gstatic.com; script-src 'self' https://vibecafe.ai https://static.cloudflareinsights.com/beacon.min.js https://static.cloudflareinsights.com/beacon.min.js/; connect-src 'self' https://vibecafe.ai; base-uri 'none'; frame-ancestors 'none'",
  );
  response.setHeader("referrer-policy", "no-referrer");
  response.setHeader("x-content-type-options", "nosniff");
  response.setHeader("x-frame-options", "DENY");
}

function toyReadCors(request, response, pathname) {
  if (
    !/^\/api\/(?:health|history\/results|evidence\/recent|forecast\/snapshots\/[^/]+\/\d+)$/.test(
      pathname,
    )
  ) return;
  response.setHeader("vary", "Origin");
  if (
    ["GET", "HEAD"].includes(request.method) &&
    request.headers.origin === "https://www.bilibilitoy.com"
  ) {
    response.setHeader(
      "access-control-allow-origin",
      "https://www.bilibilitoy.com",
    );
  }
}

function configuredPublicHttpsUrl(config) {
  const publicBaseUrl = config?.runtime?.public_base_url;
  if (typeof publicBaseUrl !== "string") return null;
  try {
    const url = new URL(publicBaseUrl);
    return url.protocol === "https:" ? url : null;
  } catch {
    return null;
  }
}

function publicHttpsRedirectLocation(request, url, publicHttpsUrl) {
  if (!publicHttpsUrl) return null;
  const host = request.headers.host;
  const forwardedProto = request.headers["x-forwarded-proto"];
  if (
    typeof host !== "string" ||
    host.trim().toLowerCase() !== publicHttpsUrl.host.toLowerCase() ||
    typeof forwardedProto !== "string" ||
    forwardedProto.trim().toLowerCase() !== "http"
  ) return null;
  return `${publicHttpsUrl.origin}${url.pathname}${url.search}`;
}

function servingSnapshotMaxAgeMs(config) {
  const configuredMinutes = Number(
    config.runtime?.scheduler_interval_minutes ??
      SERVING_SNAPSHOT_DEFAULT_CADENCE_MINUTES,
  );
  const cadenceMinutes = Number.isFinite(configuredMinutes) &&
      configuredMinutes > 0
    ? configuredMinutes
    : SERVING_SNAPSHOT_DEFAULT_CADENCE_MINUTES;
  return cadenceMinutes * SERVING_SNAPSHOT_CADENCE_MULTIPLIER * 60_000;
}

function exactPrediction(snapshot, recordId, revision) {
  if (
    snapshot?.prediction_ref?.record_id === recordId &&
    snapshot.prediction_ref.revision === revision &&
    snapshot.prediction?.record_id === recordId &&
    snapshot.prediction.revision === revision &&
    snapshot.prediction_hash === hashLabel(snapshot.prediction)
  ) return snapshot.prediction;
  return null;
}

function forecastSnapshotPath(pathname) {
  const match = pathname.match(
    /^\/api\/forecast\/snapshots\/([^/]+)\/([1-9][0-9]*)$/,
  );
  if (!match) return null;
  try {
    const recordId = decodeURIComponent(match[1]);
    const revision = Number(match[2]);
    if (
      !/^[a-zA-Z0-9_-]+$/.test(recordId) ||
      !Number.isSafeInteger(revision)
    ) return null;
    return { recordId, revision };
  } catch {
    return null;
  }
}

function latestProviderSuccess(...states) {
  return states
    .map((state) => state.last_success_at)
    .filter(Boolean)
    .sort()
    .at(-1) ?? null;
}

function latestProviderError(...states) {
  return states
    .filter((state) => state.last_error)
    .sort((left, right) =>
      String(left.last_failure_at ?? "").localeCompare(
        String(right.last_failure_at ?? ""),
      )
    )
    .at(-1)?.last_error ?? null;
}

function evidenceResponseForView(projection, view = "forecast") {
  const selected = view === "pending_next_forecast"
    ? projection.pending_next_forecast
    : view === "all"
      ? projection.all
      : projection.forecast;
  return {
    knowledge_cutoff: projection.knowledge_cutoff,
    aligned_to_latest_prediction: projection.aligned_to_latest_prediction,
    view,
    ...selected,
    timeline: projection.timeline,
    impact_episodes: projection.impact_episodes,
    impact_tracking: projection.impact_tracking,
    post_cutoff: projection.pending_next_forecast,
    pending_next_forecast: projection.pending_next_forecast,
  };
}

async function serveStatic(response, pathname) {
  const relative = STATIC_ROUTE_FILES.get(pathname) ?? pathname.replace(/^\//, "");
  const target = path.resolve(PUBLIC_DIR, relative);
  if (!target.startsWith(`${PUBLIC_DIR}${path.sep}`)) return false;
  try {
    const content = await fs.readFile(target);
    const extension = path.extname(target);
    const mustRevalidate = [
      ".html",
      ".js",
      ".css",
      ".xml",
      ".txt",
      ".webmanifest",
    ].includes(extension);
    const headers = {
      "content-type": MIME_TYPES.get(extension) ?? "application/octet-stream",
      "cache-control": mustRevalidate ? "no-cache" : "public, max-age=300",
    };
    if (extension === ".html") {
      headers["content-language"] = relative.startsWith("en/") ? "en" : "zh-CN";
    }
    response.writeHead(200, headers);
    response.end(content);
    return true;
  } catch (error) {
    if (error.code === "ENOENT") return false;
    throw error;
  }
}

function emptyLedger() {
  return {
    all: async () => [],
    getCursor: async () => 0,
    listAfter: async (cursor = 0, { limit = 100 } = {}) => {
      const numericCursor = Number(cursor);
      if (
        numericCursor !== 0 ||
        !Number.isSafeInteger(limit) ||
        limit < 1 ||
        limit > 500
      ) {
        throw new TypeError("Invalid empty publication ledger page");
      }
      return {
        events: [],
        cursor: 0,
        next_cursor: "0",
        has_more: false,
      };
    },
  };
}

/**
 * Plane 1 (forecaster-web) strictly read-only HTTP request handler.
 * Reads ONLY pre-projected <data_dir>/published/* files through publishedReader
 * (or injected test providers). Zero SqliteStore, zero node:sqlite, zero pipeline/model/provider
 * imports, zero worker_threads, zero writes outside delivery/.
 */
export function createRequestHandler({
  publishedReader = null,
  config,
  now = () => new Date(),
  publicationLedger = null,
  forecastInputStream = null,
  webPushService = null,
  trafficMonitor = null,
  operationsService = null,
  probabilityProfileProvider = null,
  servingSnapshotProvider = null,
}) {
  if (!config || typeof config !== "object") {
    throw new TypeError("createRequestHandler requires config");
  }
  const publicHttpsUrl = configuredPublicHttpsUrl(config);
  const resolvedSnapshotGetter = servingSnapshotProvider
    ? () => servingSnapshotProvider.get()
    : publishedReader
      ? () => publishedReader.readServingSnapshot()
      : async () => null;
  const notifications = publicationLedger ??
    publishedReader?.publicationLedger ??
    emptyLedger();
  const resolvedForecastInputStream = forecastInputStream ??
    publishedReader?.forecastInputStream ??
    null;
  const resolvedCalibrationProvider = probabilityProfileProvider ??
    publishedReader?.calibrationProvider ??
    null;

  async function probabilityProfileFor(horizonHours) {
    if (!resolvedCalibrationProvider?.get) {
      const error = new Error("Probability calibration provider is unavailable");
      error.code = "probability_profile_provider_unavailable";
      throw error;
    }
    return resolvedCalibrationProvider.get(horizonHours, { waitForWarm: false });
  }

  async function readUsableSnapshot(requestNow) {
    const snapshot = await resolvedSnapshotGetter();
    if (!snapshot || !isServingSnapshotUsable(snapshot, { config })) {
      return null;
    }
    const materializedAt = Date.parse(snapshot.materialized_at);
    const ageMs = requestNow.getTime() - materializedAt;
    const snapshotCurrent = Number.isFinite(materializedAt) &&
      ageMs >= 0 &&
      ageMs <= servingSnapshotMaxAgeMs(config);
    return { snapshot, snapshotCurrent };
  }

  async function dynamicServingProjection(requestNow) {
    const loaded = await readUsableSnapshot(requestNow);
    if (!loaded) return null;
    const { snapshot, snapshotCurrent } = loaded;
    const prediction = snapshot.prediction ?? null;
    const runtimeState = snapshot.collector_runtime ?? {};
    const providerFreshness = computeProviderFreshnessFromStates(
      snapshot.provider_states ?? {},
      config,
      requestNow,
    );
    const readiness = projectDynamicReadiness({
      readiness: snapshot.readiness,
      prediction,
      providerFreshness,
      runtimeState,
      config,
      requestNow,
    });
    return {
      snapshot,
      snapshotCurrent,
      prediction,
      runtimeState,
      evaluationResult: snapshot.evaluation_result ?? {
        evaluation: null,
        compatibility: null,
        invalidated: [],
      },
      readiness: {
        ...readiness,
        serving_snapshot: {
          status: snapshotCurrent ? "current" : "last_good",
          materialized_at: snapshot.materialized_at,
          runtime_watermark: snapshot.runtime_watermark ?? null,
        },
      },
    };
  }

  return async function requestHandler(request, response) {
    try {
      trafficMonitor?.observe?.(request, response);
    } catch {
      // Telemetry must never break serving requests.
    }
    securityHeaders(response);
    try {
      const url = new URL(request.url, "http://localhost");
      toyReadCors(request, response, url.pathname);
      const httpsRedirect = publicHttpsRedirectLocation(
        request,
        url,
        publicHttpsUrl,
      );
      if (httpsRedirect) {
        response.writeHead(308, {
          location: httpsRedirect,
          "cache-control": "public, max-age=3600",
        });
        response.end();
        return;
      }
      if (url.pathname === "/api/live") {
        if (!["GET", "HEAD"].includes(request.method)) {
          sendJson(response, 405, { error: "method_not_allowed" });
          return;
        }
        sendJson(response, 200, { status: "ok" });
        return;
      }
      if ([
        "/api/operations/traffic",
        "/api/operations/traffic/alerts",
      ].includes(url.pathname)) {
        if (request.method !== "GET") {
          sendJson(response, 405, { error: "method_not_allowed" });
          return;
        }
        if (!operationsService?.authorize?.(request)) {
          sendJson(response, 401, { error: "operations_unauthorized" });
          return;
        }
        if (!trafficMonitor) {
          sendSemanticUnavailable(response, { error: "traffic_monitor_disabled" });
          return;
        }
        if (url.pathname === "/api/operations/traffic") {
          sendJson(response, 200, trafficMonitor.summary({ at: now() }));
          return;
        }
        try {
          const after = url.searchParams.has("after")
            ? url.searchParams.get("after")
            : null;
          if (after === "") throw new TypeError("empty cursor");
          const limit = url.searchParams.has("limit")
            ? Number(url.searchParams.get("limit"))
            : 100;
          sendJson(response, 200, trafficMonitor.listAlerts(after, { limit }));
        } catch (error) {
          if (error?.code === "operations_alert_cursor_reset_required") {
            sendJson(response, 409, {
              error: error.code,
              reason: error.reason,
              cursor: error.cursor,
              next_cursor: String(error.cursor),
              has_more: false,
            });
            return;
          }
          sendJson(response, 400, { error: "invalid_operations_alert_cursor" });
        }
        return;
      }
      if (
        url.pathname === "/api/web-push/subscriptions" &&
        ["POST", "DELETE"].includes(request.method)
      ) {
        if (!webPushService) {
          sendSemanticUnavailable(response, { error: "web_push_disabled" });
          return;
        }
        if (
          request.headers["sec-fetch-site"] &&
          request.headers["sec-fetch-site"] !== "same-origin"
        ) {
          sendJson(response, 403, { error: "origin_not_allowed" });
          return;
        }
        try {
          const payload = await readJsonBody(request);
          const context = { origin: request.headers.origin };
          const result = request.method === "POST"
            ? await webPushService.subscribe(payload, context)
            : await webPushService.unsubscribe(payload, context);
          sendJson(response, request.method === "POST" ? 201 : 200, result);
        } catch (error) {
          const status = webPushErrorStatus(error);
          if (status === 503 && error.code === "web_push_disabled") {
            response.forecasterSemanticUnavailable = true;
          }
          sendJson(response, status, {
            error: error.code ?? "internal_error",
            message: error.message,
          });
        }
        return;
      }
      if (!["GET", "HEAD"].includes(request.method)) {
        sendJson(response, 405, { error: "method_not_allowed" });
        return;
      }
      if (url.pathname === "/api/web-push/config") {
        sendJson(response, 200, webPushService?.getPublicConfig() ?? {
          enabled: false,
          application_server_key: null,
          default_topics: ["authority", "outcome"],
          optional_topics: ["experimental_probability"],
        });
        return;
      }
      if (url.pathname === "/api/notification-preferences/baseline") {
        if ([...url.searchParams.keys()].length > 0) {
          sendJson(response, 400, {
            error: "invalid_probability_feed_baseline_request",
            message: "The probability feed baseline endpoint takes no parameters",
          });
          return;
        }
        try {
          const cursor = typeof resolvedForecastInputStream?.getCursor === "function"
            ? await resolvedForecastInputStream.getCursor()
            : (await resolvedForecastInputStream?.tail?.())?.cursor;
          if (!Number.isSafeInteger(cursor) || cursor < 0) {
            throw new TypeError("Personalized forecast input stream is unavailable");
          }
          sendJson(response, 200, {
            schema_version: "notification-feed-baseline/1",
            cursor,
            next_cursor: String(cursor),
          });
        } catch (error) {
          sendSemanticUnavailable(response, {
            error: "probability_feed_baseline_unavailable",
            message: error.message,
          });
        }
        return;
      }
      if (url.pathname === "/api/notification-preferences/calibration") {
        try {
          if (
            !url.searchParams.has("horizon_hours") ||
            url.searchParams.getAll("horizon_hours").length !== 1 ||
            url.searchParams.getAll("view").length > 1 ||
            [...url.searchParams.keys()].some((key) =>
              !["horizon_hours", "view"].includes(key)
            )
          ) {
            throw new RangeError("horizon_hours is required");
          }
          const view = url.searchParams.get("view");
          if (view !== null && view !== "compact") {
            throw new RangeError("view must be compact when provided");
          }
          const horizonHours = parseProbabilityProfileHorizon(
            url.searchParams.get("horizon_hours"),
          );
          const profile = await probabilityProfileFor(horizonHours);
          sendCacheableJson(
            request,
            response,
            view === "compact"
              ? projectNotificationCalibration(profile)
              : profile,
          );
        } catch (error) {
          if (error instanceof RangeError) {
            sendJson(response, 400, {
              error: "invalid_notification_horizon",
              message: error.message,
            });
            return;
          }
          sendSemanticUnavailable(response, {
            error: "notification_calibration_unavailable",
            message: error.message,
          });
        }
        return;
      }
      if (url.pathname === "/api/notifications/forecast-inputs") {
        if (
          typeof resolvedForecastInputStream?.tail !== "function" ||
          typeof resolvedForecastInputStream?.listAfter !== "function"
        ) {
          sendSemanticUnavailable(response, {
            error: "notification_forecast_inputs_unavailable",
            message: "Personalized forecast input stream is unavailable",
          });
          return;
        }
        let horizonHours = null;
        try {
          if (
            [...url.searchParams.keys()].some((key) =>
              !["after", "limit", "horizon_hours"].includes(key)
            ) ||
            ["after", "limit"].some((key) =>
              url.searchParams.getAll(key).length > 1
            )
          ) {
            throw new TypeError("Unsupported forecast input query parameter");
          }
          horizonHours = requestedForecastInputHorizons(url.searchParams);
          if (!url.searchParams.has("after")) {
            if (url.searchParams.has("limit")) {
              throw new TypeError("Forecast input limit requires an after cursor");
            }
            const tail = await resolvedForecastInputStream.tail();
            sendJson(response, 200, {
              inputs: [],
              cursor: tail.cursor,
              next_cursor: String(tail.cursor),
              has_more: false,
              outcome_revision_gate: tail.outcome_revision_gate,
              ...(horizonHours === null ? {} : { horizon_hours: horizonHours }),
            });
            return;
          }
          const rawAfter = url.searchParams.get("after");
          if (!/^(?:0|[1-9][0-9]*)$/.test(rawAfter ?? "")) {
            throw new TypeError("Forecast input cursor must be an explicit integer");
          }
          const rawLimit = url.searchParams.get("limit") ?? "100";
          if (!/^[1-9][0-9]*$/.test(rawLimit)) {
            throw new TypeError("Forecast input limit must be an explicit positive integer");
          }
          const limit = Number(rawLimit);
          const page = await resolvedForecastInputStream.listAfter(
            Number(rawAfter),
            { limit },
          );
          sendJson(response, 200, projectForecastInputPage(page, horizonHours));
        } catch (error) {
          if (error?.code === "forecast_input_cursor_reset_required") {
            const outcomeRevisionGate =
              typeof resolvedForecastInputStream.currentOutcomeRevisionGate === "function"
                ? await resolvedForecastInputStream.currentOutcomeRevisionGate()
                : null;
            sendJson(response, 409, {
              error: error.code,
              reason: error.reason,
              cursor: error.cursor,
              next_cursor: String(error.cursor),
              has_more: false,
              outcome_revision_gate: outcomeRevisionGate,
              ...(horizonHours === null ? {} : { horizon_hours: horizonHours }),
            });
            return;
          }
          sendJson(response, 400, {
            error: "invalid_forecast_input_cursor",
            message: error.message,
          });
        }
        return;
      }
      if (url.pathname === "/api/notifications/events") {
        try {
          if (!url.searchParams.has("after")) {
            const cursor = await notifications.getCursor();
            sendJson(response, 200, {
              events: [],
              cursor,
              next_cursor: String(cursor),
              has_more: false,
            });
            return;
          }
          const rawAfter = url.searchParams.get("after");
          if (!/^(?:0|[1-9][0-9]*)$/.test(rawAfter ?? "")) {
            throw new TypeError("Publication cursor must be an explicit integer");
          }
          const after = Number(rawAfter);
          const limit = Number(url.searchParams.get("limit") ?? 100);
          const page = await notifications.listAfter(after, { limit });
          sendJson(response, 200, page);
        } catch (error) {
          if (error?.code === "publication_cursor_reset_required") {
            sendJson(response, 409, {
              error: "publication_cursor_reset_required",
              reason: error.reason ?? "ahead_of_tail",
              message: error.message,
              events: [],
              cursor: error.cursor,
              tail_sequence: error.cursor,
              next_cursor: String(error.cursor),
              has_more: false,
            });
            return;
          }
          sendJson(response, 400, {
            error: "invalid_notification_cursor",
            message: error.message,
          });
        }
        return;
      }
      if (["/feed.xml", "/feeds/experimental.xml"].includes(url.pathname)) {
        const feed = renderPublicationAtom(await notifications.all(), {
          publicBaseUrl: config.runtime.public_base_url,
          includeExperimental: url.pathname === "/feeds/experimental.xml",
          now: now(),
        });
        sendAtom(request, response, feed);
        return;
      }
      if (url.pathname === "/feeds/probability.xml") {
        let preferences;
        let baselineSequence;
        try {
          if (
            !url.searchParams.has("horizon_hours") ||
            !url.searchParams.has("probability_threshold") ||
            !url.searchParams.has("after") ||
            [...url.searchParams.keys()].some((key) =>
              !["horizon_hours", "probability_threshold", "after"].includes(key)
            ) ||
            ["horizon_hours", "probability_threshold", "after"].some(
              (key) => url.searchParams.getAll(key).length !== 1,
            )
          ) {
            throw new TypeError(
              "All three probability feed parameters are required exactly once",
            );
          }
          preferences = normalizedNotificationPreferences({
            schema_version: "notification-preferences/1",
            horizon_hours: parseProbabilityProfileHorizon(
              url.searchParams.get("horizon_hours"),
            ),
            probability_threshold: (() => {
              const raw = url.searchParams.get("probability_threshold") ?? "";
              if (!/^0\.[0-9]+$/.test(raw)) {
                throw new TypeError(
                  "probability_threshold must be an explicit decimal from 0.01 through 0.99",
                );
              }
              return Number(raw);
            })(),
          });
          const rawAfter = url.searchParams.get("after") ?? "";
          if (!/^(?:0|[1-9][0-9]*)$/.test(rawAfter)) {
            throw new TypeError("after must be an explicit non-negative integer");
          }
          baselineSequence = Number(rawAfter);
        } catch (error) {
          sendJson(response, 400, {
            error: "invalid_probability_feed_preferences",
            message: error.message,
          });
          return;
        }
        if (typeof resolvedForecastInputStream?.all !== "function") {
          sendSemanticUnavailable(response, {
            error: "probability_feed_unavailable",
            message: "Personalized forecast input stream is unavailable",
          });
          return;
        }
        try {
          const [inputs, outcomeRevisionGate] = await Promise.all([
            resolvedForecastInputStream.all(),
            typeof resolvedForecastInputStream.currentOutcomeRevisionGate === "function"
              ? resolvedForecastInputStream.currentOutcomeRevisionGate()
              : Promise.resolve({
                  revision_token: null,
                  latest_known_at: null,
                  closes_episode: false,
                  current_outcomes: [],
                }),
          ]);
          sendAtom(
            request,
            response,
            renderProbabilityAtom(inputs, preferences, {
              publicBaseUrl: config.runtime.public_base_url,
              now: now(),
              baselineSequence,
              outcomeRevisionGate,
            }),
          );
        } catch (error) {
          if (error?.code === "probability_feed_baseline_ahead") {
            sendJson(response, 409, {
              error: error.code,
              cursor: error.cursor,
              next_cursor: String(error.cursor),
            });
            return;
          }
          sendSemanticUnavailable(response, {
            error: "probability_feed_unavailable",
            message: error.message,
          });
        }
        return;
      }
      if (url.pathname.startsWith("/api/forecast/snapshots/")) {
        const reference = forecastSnapshotPath(url.pathname);
        if (!reference) {
          sendJson(response, 404, { error: "forecast_snapshot_not_found" });
          return;
        }
        const prediction = exactPrediction(
          await resolvedSnapshotGetter(),
          reference.recordId,
          reference.revision,
        );
        if (!prediction) {
          sendJson(response, 404, { error: "forecast_snapshot_not_found" });
          return;
        }
        const etag = `"${hashLabel(prediction).slice("sha256:".length)}"`;
        sendImmutableJson(request, response, prediction, etag);
        return;
      }
      if (url.pathname === "/api/health") {
        const requestNow = now();
        const projection = await dynamicServingProjection(requestNow);
        if (!projection) {
          const providerFreshness = computeProviderFreshnessFromStates(
            {},
            config,
            requestNow,
          );
          const states = Object.values(providerFreshness.providers);
          response.setHeader("retry-after", "5");
          sendSemanticUnavailable(response, {
            status: "warming",
            error: "forecast_warming",
            message: "Published serving snapshot is not available yet.",
            effective_stale: true,
            now: requestNow.toISOString(),
            forecast_issued_at: null,
            knowledge_cutoff: null,
            current_prediction_ref: null,
            display_available: false,
            display_snapshot_status: "warming",
            display_snapshot_materialized_at: null,
            forecast: null,
            provider_last_success_at: latestProviderSuccess(...states),
            provider_last_error: latestProviderError(...states),
            providers: providerFreshness.providers,
            provider_freshness: providerFreshness.groups,
            pipeline_last_success_at: null,
            pipeline_last_failure_at: null,
            pipeline_last_error: null,
            pipeline_status: "warming",
            coverage_waiting: null,
            evaluation_waiting: null,
            serving_ready: false,
            serving_stage: "blocked",
            serving_blockers: ["serving_snapshot_warming"],
            synthetic_only: false,
            publication_ready: false,
            publication_blockers: ["serving_snapshot_warming"],
          });
          return;
        }
        const {
          snapshot,
          snapshotCurrent,
          prediction,
          runtimeState,
          evaluationResult,
          readiness,
        } = projection;
        const providers = readiness.provider_freshness.providers;
        const states = Object.values(providers);
        const forecastStatus = readiness.current_forecast.status;
        const contextStatus = readiness.provider_freshness.groups.context.status;
        const optionalContextDegraded = ![
          "fresh",
          "disabled",
        ].includes(contextStatus);
        const waitingForPipeline = [
          "waiting_for_coverage",
          "waiting_for_evaluation",
        ].includes(readiness.pipeline_status);
        const syntheticDemo = Boolean(
          readiness.synthetic_only && readiness.forecast_available,
        );
        const status = waitingForPipeline && !prediction
          ? "waiting"
          : !prediction
            ? "not_ready"
          : ["stale", "invalid"].includes(forecastStatus)
            ? "stale"
          : !readiness.serving_ready && !syntheticDemo
            ? "not_ready"
          : readiness.publication_ready && !optionalContextDegraded
            ? "ok"
            : "degraded";
        if (["not_ready", "stale", "waiting"].includes(status)) {
          response.forecasterSemanticUnavailable = true;
        }
        sendJson(
          response,
          ["not_ready", "stale", "waiting"].includes(status) ? 503 : 200,
          {
            status,
            effective_stale: status !== "ok",
            now: requestNow.toISOString(),
            forecast_issued_at: prediction?.data.issued_at ?? null,
            knowledge_cutoff: prediction?.data.knowledge_cutoff ?? null,
            current_prediction_ref: prediction
              ? {
                  record_id: prediction.record_id,
                  revision: prediction.revision,
                  issued_at: prediction.data.issued_at,
                  knowledge_cutoff: prediction.data.knowledge_cutoff,
                  snapshot_url:
                    `/api/forecast/snapshots/${encodeURIComponent(prediction.record_id)}/${prediction.revision}`,
                }
              : null,
            display_available: Boolean(prediction),
            display_snapshot_status: snapshotCurrent ? "current" : "last_good",
            display_snapshot_materialized_at: snapshot.materialized_at,
            forecast: readiness.current_forecast,
            provider_last_success_at: latestProviderSuccess(...states),
            provider_last_error: latestProviderError(...states),
            providers,
            provider_freshness: readiness.provider_freshness.groups,
            pipeline_last_success_at: runtimeState.last_success_at ?? null,
            pipeline_last_failure_at: runtimeState.last_failure_at ?? null,
            pipeline_last_error: runtimeState.last_error ?? null,
            pipeline_status: readiness.pipeline_status,
            coverage_waiting: readiness.coverage_waiting,
            evaluation_waiting: readiness.evaluation_waiting,
            promotion_guard: readiness.promotion_guard,
            evaluation_gate_passed:
              evaluationResult.evaluation?.gate?.passed ?? false,
            evaluation_invalidated: evaluationResult.invalidated,
            serving_ready: readiness.serving_ready,
            serving_stage: readiness.serving_stage,
            serving_blockers: readiness.serving_blockers,
            provisional_model: readiness.provisional_model,
            synthetic_only: readiness.synthetic_only,
            publication_ready: readiness.publication_ready,
            publication_blockers: readiness.publication_blockers,
          },
        );
        return;
      }
      if (url.pathname === "/api/forecast/current") {
        const requestNow = now();
        const projection = await dynamicServingProjection(requestNow);
        if (!projection) {
          response.setHeader("retry-after", "5");
          sendSemanticUnavailable(response, {
            error: "forecast_warming",
            message: "Published serving snapshot is not available yet.",
          });
          return;
        }
        const { prediction, readiness } = projection;
        if (!prediction) {
          sendSemanticUnavailable(response, {
            error: "forecast_not_ready",
            message: readiness.coverage_waiting
              ? "Outcome coverage candidates are still completing their stability observation."
              : "No active model forecast has been published yet.",
            pipeline_status: readiness.pipeline_status,
            coverage_waiting: readiness.coverage_waiting,
            evaluation_waiting: readiness.evaluation_waiting,
            publication_blockers: readiness.publication_blockers,
          });
          return;
        }
        const freshness = assessPredictionFreshness(prediction, config, requestNow);
        const incompatible = readiness.serving_blockers.some((blocker) =>
          [
            "active_model_unavailable",
            "forecast_model_mismatch",
            "forecast_integrity_failed",
            "forecast_validation_status_invalid",
            "forecast_validation_status_missing",
            "provisional_model_ineligible",
            "provisional_guard_rejected",
          ].includes(blocker)
        );
        const stale = ["stale", "invalid"].includes(freshness.status);
        const syntheticDemo = Boolean(
          readiness.synthetic_only &&
            readiness.forecast_available &&
            !stale &&
            !incompatible,
        );
        const provisional = Boolean(
          readiness.serving_ready && readiness.serving_stage === "provisional",
        );
        const unavailable = stale ||
          incompatible ||
          (!readiness.serving_ready && !syntheticDemo);
        const notServing = unavailable && !stale && !incompatible;
        const serving = {
          ...freshness,
          status: provisional
            ? "provisional"
            : syntheticDemo
              ? "synthetic_demo"
              : notServing
                ? "not_publishable"
                : freshness.status,
          ready: readiness.serving_ready || syntheticDemo,
          serving_ready: readiness.serving_ready || syntheticDemo,
          stage: provisional
            ? "provisional"
            : syntheticDemo
              ? "validated"
              : readiness.serving_stage,
          serving_stage: provisional
            ? "provisional"
            : syntheticDemo
              ? "validated"
              : readiness.serving_stage,
          blockers: readiness.serving_blockers,
          serving_blockers: readiness.serving_blockers,
          publication_ready: readiness.publication_ready,
          publication_blockers: readiness.publication_blockers,
          synthetic_demo: syntheticDemo,
          provisional_model: readiness.provisional_model,
        };
        if (unavailable) {
          sendSemanticUnavailable(response, {
            error: incompatible
              ? "forecast_incompatible"
              : stale
                ? "forecast_stale"
                : "forecast_not_publishable",
            message: incompatible
              ? "The latest saved forecast was produced by an incompatible model contract."
              : stale
                ? "The latest saved forecast is no longer a current rolling 168-hour forecast."
                : `Forecast serving is blocked: ${readiness.serving_blockers.join(", ")}.`,
            saved_prediction_ref: {
              record_id: prediction.record_id,
              revision: prediction.revision,
              issued_at: prediction.data.issued_at,
              knowledge_cutoff: prediction.data.knowledge_cutoff,
            },
            serving,
            pipeline_status: readiness.pipeline_status,
            coverage_waiting: readiness.coverage_waiting,
            evaluation_waiting: readiness.evaluation_waiting,
          });
          return;
        }
        sendJson(response, 200, {
          ...prediction,
          serving,
        });
        return;
      }
      if (url.pathname === "/api/readiness") {
        const projection = await dynamicServingProjection(now());
        if (!projection) {
          response.setHeader("retry-after", "5");
          sendSemanticUnavailable(response, {
            error: "serving_snapshot_warming",
            message: "Published serving snapshot is not available yet.",
          });
          return;
        }
        sendJson(response, 200, projection.readiness);
        return;
      }
      if (url.pathname === "/api/history/results") {
        const snapshot = await resolvedSnapshotGetter();
        if (Array.isArray(snapshot?.history_results)) {
          sendJson(response, 200, { results: snapshot.history_results });
          return;
        }
        response.setHeader("retry-after", "5");
        sendSemanticUnavailable(response, {
          error: "history_read_model_warming",
          message: "History read model is not published yet.",
        });
        return;
      }
      if (url.pathname === "/api/evaluation/summary") {
        const snapshot = await resolvedSnapshotGetter();
        const result = snapshot?.evaluation_result ?? null;
        if (!result) {
          response.setHeader("retry-after", "5");
          sendSemanticUnavailable(response, {
            error: "evaluation_read_model_warming",
            message: "Evaluation read model is not published yet.",
          });
          return;
        }
        const evaluation = result.evaluation;
        if (!evaluation) {
          sendSemanticUnavailable(response, {
            error: result.invalidated?.length > 0
              ? "evaluation_invalidated"
              : "evaluation_not_ready",
            invalidated: result.invalidated ?? [],
          });
          return;
        }
        sendJson(response, 200, {
          ...evaluation,
          compatibility: result.compatibility,
          reporting_status: result.reporting_status,
          sample_gate: result.sample_gate,
          metric_availability: result.metric_availability,
          reporting_view: result.reporting_view,
          invalidated_fallbacks: result.invalidated,
          ranking_policy: {
            window_hours: 4,
            top_window_hours_per_week:
              config.model.promotion.top_window_hours_per_week,
            budget_scope: "shared_per_168h_fold",
            selection: "highest_probability_windows",
            recall_definition: "confirmed_event_overlaps_selected_window",
          },
        });
        return;
      }
      if (url.pathname === "/api/evaluation/events") {
        const reportingScope = url.searchParams.get("scope") === "reporting";
        const snapshot = await resolvedSnapshotGetter();
        const views = snapshot?.evaluation_event_views ?? null;
        if (!views) {
          response.setHeader("retry-after", "5");
          sendSemanticUnavailable(response, {
            error: "evaluation_events_read_model_warming",
            message: "Evaluation event read model is not published yet.",
          });
          return;
        }
        sendJson(response, 200, {
          scope: reportingScope ? "reporting" : "all_history",
          events: reportingScope ? views.reporting : views.all_history,
        });
        return;
      }
      if (url.pathname === "/api/evidence/recent") {
        const requestedEvidenceView = url.searchParams.get("view") ?? "forecast";
        const snapshot = await resolvedSnapshotGetter();
        if (snapshot?.evidence_projection) {
          sendJson(
            response,
            200,
            evidenceResponseForView(
              snapshot.evidence_projection,
              requestedEvidenceView,
            ),
          );
          return;
        }
        response.setHeader("retry-after", "5");
        sendSemanticUnavailable(response, {
          error: "evidence_read_model_warming",
          message: "Evidence read model is not published yet.",
        });
        return;
      }
      const canonicalStaticPath = CANONICAL_STATIC_REDIRECTS.get(url.pathname);
      if (canonicalStaticPath) {
        response.writeHead(308, {
          location: `${canonicalStaticPath}${url.search}`,
          "cache-control": "public, max-age=3600",
        });
        response.end();
        return;
      }
      if (await serveStatic(response, url.pathname)) return;
      sendJson(response, 404, { error: "not_found" });
    } catch (error) {
      sendJson(response, 500, {
        error: "internal_error",
        message: error.message,
      });
    }
  };
}
