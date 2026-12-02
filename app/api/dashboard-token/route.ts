import crypto from "node:crypto";
import { NextRequest, NextResponse } from "next/server";
import { DatabricksApiError, mintExternalDashboardToken } from "@/lib/databricks";

export const dynamic = "force-dynamic";
export const runtime = "nodejs";

const NO_STORE_HEADERS = {
  "Cache-Control": "no-store, no-cache, must-revalidate, proxy-revalidate",
  Pragma: "no-cache",
  Expires: "0",
};

function isAllowedOrigin(request: NextRequest): boolean {
  const origin = request.headers.get("origin");
  if (!origin) {
    // Same-origin GET requests from browsers may omit the Origin header.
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

  try {
    // Non-PII anonymous session identifier for external-user embedding auditability.
    const externalViewerId = `portfolio-viewer-${crypto.randomUUID().slice(0, 12)}`;
    const scopedToken = await mintExternalDashboardToken(
      externalViewerId,
      "public-portfolio"
    );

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
