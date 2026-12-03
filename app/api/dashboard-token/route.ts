import crypto from "node:crypto";
import { NextRequest, NextResponse } from "next/server";
import {
  DatabricksApiError,
  mintExternalDashboardToken,
  type ScopedDashboardToken,
} from "@/lib/databricks";

export const dynamic = "force-dynamic";
export const runtime = "nodejs";

const NO_STORE_HEADERS = {
  "Cache-Control": "no-store, no-cache, must-revalidate, proxy-revalidate",
  Pragma: "no-cache",
  Expires: "0",
};

// Short server-side cache (< token lifetime) to stay well below Databricks' 20 loads/sec limit.
// Note: Because this cached token is shared across visitors, external_viewer_id is not per-visitor.
const MAX_CACHE_TTL_MS = 5 * 60 * 1000; // 5 minutes (Databricks tokens are typically 1 hour)
let cachedToken: { payload: ScopedDashboardToken; expiresAt: number } | null = null;

// Basic sliding-window rate limiter (15 requests/sec, below Databricks' 20/sec ceiling).
const RATE_LIMIT_WINDOW_MS = 1000;
const RATE_LIMIT_MAX_REQUESTS = 15;
const requestTimestamps: number[] = [];

function isRateLimited(now: number): boolean {
  while (
    requestTimestamps.length > 0 &&
    now - requestTimestamps[0] >= RATE_LIMIT_WINDOW_MS
  ) {
    requestTimestamps.shift();
  }
  if (requestTimestamps.length >= RATE_LIMIT_MAX_REQUESTS) {
    return true;
  }
  requestTimestamps.push(now);
  return false;
}

function isAllowedOrigin(request: NextRequest): boolean {
  const origin = request.headers.get("origin");
  if (!origin) {
    const secFetchSite = request.headers.get("sec-fetch-site");
    if (secFetchSite && secFetchSite !== "same-origin" && secFetchSite !== "none") {
      return false;
    }
    return true;
  }

  if (origin === request.nextUrl.origin) {
    return true;
  }

  const extraOrigins = (process.env.ALLOWED_ORIGINS ?? "")
    .split(",")
    .map((item) => item.trim())
    .filter(Boolean);

  return extraOrigins.includes(origin);
}

export async function GET(request: NextRequest) {
  if (!isAllowedOrigin(request)) {
    return NextResponse.json(
      { error: "Forbidden origin." },
      { status: 403, headers: NO_STORE_HEADERS }
    );
  }

  const now = Date.now();
  const forceRefresh = request.nextUrl.searchParams.get("refresh") === "1";

  if (!forceRefresh && cachedToken && now < cachedToken.expiresAt) {
    return NextResponse.json(
      {
        token: cachedToken.payload.token,
        expiresIn: Math.max(1, Math.floor((cachedToken.expiresAt - now) / 1000)),
        instanceUrl: cachedToken.payload.instanceUrl,
        workspaceId: cachedToken.payload.workspaceId,
        dashboardId: cachedToken.payload.dashboardId,
      },
      { status: 200, headers: NO_STORE_HEADERS }
    );
  }

  if (isRateLimited(now)) {
    return NextResponse.json(
      { error: "Too many requests. Please try again shortly." },
      {
        status: 429,
        headers: {
          ...NO_STORE_HEADERS,
          "Retry-After": "1",
        },
      }
    );
  }

  try {
    // Non-PII anonymous session identifier for external-user embedding auditability.
    const externalViewerId = `portfolio-viewer-${crypto.randomUUID().slice(0, 12)}`;
    const scopedToken = await mintExternalDashboardToken(externalViewerId, "public");

    const ttlMs = Math.min(
      MAX_CACHE_TTL_MS,
      Math.max(30_000, Math.floor(scopedToken.expiresIn * 500))
    );
    cachedToken = {
      payload: scopedToken,
      expiresAt: Date.now() + ttlMs,
    };

    return NextResponse.json(
      {
        token: scopedToken.token,
        expiresIn: scopedToken.expiresIn,
        instanceUrl: scopedToken.instanceUrl,
        workspaceId: scopedToken.workspaceId,
        dashboardId: scopedToken.dashboardId,
      },
      { status: 200, headers: NO_STORE_HEADERS }
    );
  } catch (error) {
    if (error instanceof DatabricksApiError) {
      console.error(
        `[dashboard-token] Databricks error (${error.status}): ${error.message}`
      );
      return NextResponse.json(
        { error: "Dashboard could not be loaded. Please try again later." },
        { status: error.status, headers: NO_STORE_HEADERS }
      );
    }

    console.error("[dashboard-token] Unexpected server error while minting token.");
    return NextResponse.json(
      { error: "Dashboard could not be loaded. Please try again later." },
      { status: 500, headers: NO_STORE_HEADERS }
    );
  }
}
