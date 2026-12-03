export interface DatabricksConfig {
  instanceUrl: string;
  workspaceId: string;
  dashboardId: string;
  clientId: string;
  clientSecret: string;
}

export interface ScopedDashboardToken {
  token: string;
  expiresIn: number;
  instanceUrl: string;
  workspaceId: string;
  dashboardId: string;
}

interface OidcTokenResponse {
  access_token?: string;
  expires_in?: number;
  token_type?: string;
  error?: string;
  error_description?: string;
}

interface TokenInfoResponse {
  authorization_details?: unknown;
  [key: string]: unknown;
}

export class DatabricksApiError extends Error {
  public readonly status: number;

  constructor(status: number, message: string) {
    super(message);
    this.name = "DatabricksApiError";
    this.status = status;
  }
}

function normalizeHttpStatus(status: number): number {
  if (status === 401 || status === 403 || status === 404 || status === 429) {
    return status;
  }
  return 500;
}

export function getDatabricksConfig(): DatabricksConfig {
  const instanceUrl = process.env.DATABRICKS_INSTANCE_URL?.trim().replace(/\/+$/, "");
  const workspaceId = process.env.DATABRICKS_WORKSPACE_ID?.trim();
  const dashboardId = process.env.DATABRICKS_DASHBOARD_ID?.trim();
  const clientId = (
    process.env.DATABRICKS_SP_CLIENT_ID ?? process.env.DATABRICKS_CLIENT_ID
  )?.trim();
  const clientSecret = (
    process.env.DATABRICKS_SP_CLIENT_SECRET ?? process.env.DATABRICKS_CLIENT_SECRET
  )?.trim();

  if (
    !instanceUrl ||
    !workspaceId ||
    !dashboardId ||
    !clientId ||
    !clientSecret ||
    clientId.startsWith("<") ||
    clientSecret.startsWith("<")
  ) {
    throw new DatabricksApiError(
      500,
      "Missing or unconfigured server-side Databricks environment variables."
    );
  }

  return {
    instanceUrl,
    workspaceId,
    dashboardId,
    clientId,
    clientSecret,
  };
}

function buildBasicAuthHeader(clientId: string, clientSecret: string): string {
  const credentials = Buffer.from(`${clientId}:${clientSecret}`, "utf8").toString("base64");
  return `Basic ${credentials}`;
}

async function fetchServicePrincipalToken(config: DatabricksConfig): Promise<string> {
  const tokenUrl = `${config.instanceUrl}/oidc/v1/token?o=${encodeURIComponent(
    config.workspaceId
  )}`;
  const body = new URLSearchParams({
    grant_type: "client_credentials",
    scope: "all-apis",
  });

  const response = await fetch(tokenUrl, {
    method: "POST",
    headers: {
      Authorization: buildBasicAuthHeader(config.clientId, config.clientSecret),
      "Content-Type": "application/x-www-form-urlencoded",
    },
    body: body.toString(),
    cache: "no-store",
  });

  if (!response.ok) {
    throw new DatabricksApiError(
      normalizeHttpStatus(response.status),
      `Service principal OAuth request failed with status ${response.status}.`
    );
  }

  const data = (await response.json()) as OidcTokenResponse;
  if (!data.access_token) {
    throw new DatabricksApiError(500, "Service principal OAuth response did not include access_token.");
  }

  return data.access_token;
}

async function fetchPublishedTokenInfo(
  config: DatabricksConfig,
  servicePrincipalToken: string,
  externalViewerId: string,
  externalValue: string
): Promise<TokenInfoResponse> {
  const url = new URL(
    `${config.instanceUrl}/api/2.0/lakeview/dashboards/${encodeURIComponent(
      config.dashboardId
    )}/published/tokeninfo`
  );
  url.searchParams.set("o", config.workspaceId);
  url.searchParams.set("external_viewer_id", externalViewerId);
  url.searchParams.set("external_value", externalValue);

  const response = await fetch(url.toString(), {
    method: "GET",
    headers: {
      Authorization: `Bearer ${servicePrincipalToken}`,
      Accept: "application/json",
    },
    cache: "no-store",
  });

  if (!response.ok) {
    throw new DatabricksApiError(
      normalizeHttpStatus(response.status),
      `Dashboard tokeninfo request failed with status ${response.status}.`
    );
  }

  const data = (await response.json()) as TokenInfoResponse;
  if (!data.authorization_details) {
    throw new DatabricksApiError(
      500,
      "Dashboard tokeninfo response did not include authorization_details."
    );
  }

  return data;
}

async function exchangeScopedDashboardToken(
  config: DatabricksConfig,
  tokenInfo: TokenInfoResponse
): Promise<{ accessToken: string; expiresIn: number }> {
  const tokenUrl = `${config.instanceUrl}/oidc/v1/token?o=${encodeURIComponent(
    config.workspaceId
  )}`;
  const { authorization_details, ...params } = tokenInfo;
  const stringifiedParams: Record<string, string> = {};
  for (const [key, value] of Object.entries(params)) {
    if (value === undefined || value === null) continue;
    stringifiedParams[key] =
      typeof value === "string"
        ? value
        : typeof value === "object"
          ? JSON.stringify(value)
          : String(value);
  }
  const body = new URLSearchParams({
    grant_type: "client_credentials",
    ...stringifiedParams,
    authorization_details: JSON.stringify(authorization_details),
  });

  const response = await fetch(tokenUrl, {
    method: "POST",
    headers: {
      Authorization: buildBasicAuthHeader(config.clientId, config.clientSecret),
      "Content-Type": "application/x-www-form-urlencoded",
    },
    body: body.toString(),
    cache: "no-store",
  });

  if (!response.ok) {
    throw new DatabricksApiError(
      normalizeHttpStatus(response.status),
      `Scoped dashboard OIDC token exchange failed with status ${response.status}.`
    );
  }

  const data = (await response.json()) as OidcTokenResponse;
  if (!data.access_token) {
    throw new DatabricksApiError(
      500,
      "Scoped dashboard OIDC response did not include access_token."
    );
  }

  return {
    accessToken: data.access_token,
    expiresIn: typeof data.expires_in === "number" ? data.expires_in : 3600,
  };
}

/**
 * Generates a short-lived, viewer-scoped Databricks AI/BI dashboard token
 * using the service principal OAuth -> /published/tokeninfo -> OIDC exchange flow.
 */
export async function mintExternalDashboardToken(
  externalViewerId: string,
  externalValue = "public-portfolio"
): Promise<ScopedDashboardToken> {
  const config = getDatabricksConfig();
  const servicePrincipalToken = await fetchServicePrincipalToken(config);
  const tokenInfo = await fetchPublishedTokenInfo(
    config,
    servicePrincipalToken,
    externalViewerId,
    externalValue
  );
  const { accessToken, expiresIn } = await exchangeScopedDashboardToken(config, tokenInfo);

  return {
    token: accessToken,
    expiresIn,
    instanceUrl: config.instanceUrl,
    workspaceId: config.workspaceId,
    dashboardId: config.dashboardId,
  };
}
