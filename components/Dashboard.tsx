"use client";

import { useCallback, useEffect, useRef, useState } from "react";
import { DatabricksDashboard as AIBIDashboard } from "@databricks/aibi-client";

interface DashboardTokenResponse {
  token: string;
  expiresIn: number;
  instanceUrl: string;
  workspaceId: string;
  dashboardId: string;
}

type DashboardStatus = "loading" | "ready" | "error";

async function fetchDashboardToken(forceRefresh = false): Promise<DashboardTokenResponse> {
  const endpoint = forceRefresh
    ? "/api/dashboard-token?refresh=1"
    : "/api/dashboard-token";

  const response = await fetch(endpoint, {
    method: "GET",
    cache: "no-store",
  });

  if (!response.ok) {
    throw new Error(`Token endpoint returned status ${response.status}`);
  }

  const data = (await response.json()) as Partial<DashboardTokenResponse>;
  if (
    !data.token ||
    !data.instanceUrl ||
    !data.workspaceId ||
    !data.dashboardId
  ) {
    throw new Error("Incomplete dashboard token payload.");
  }

  return data as DashboardTokenResponse;
}

export default function Dashboard() {
  const containerRef = useRef<HTMLDivElement | null>(null);
  const dashboardRef = useRef<AIBIDashboard | null>(null);
  const [status, setStatus] = useState<DashboardStatus>("loading");
  const [attempt, setAttempt] = useState(0);

  const handleRetry = useCallback(() => {
    setStatus("loading");
    setAttempt((prev) => prev + 1);
  }, []);

  useEffect(() => {
    let isCancelled = false;
    let readyTimeoutId: ReturnType<typeof setTimeout> | null = null;

    async function mountDashboard() {
      const container = containerRef.current;
      if (!container) return;

      setStatus("loading");

      try {
        const payload = await fetchDashboardToken(false);
        if (isCancelled || !containerRef.current) return;

        if (dashboardRef.current) {
          dashboardRef.current.destroy();
          dashboardRef.current = null;
        }

        const dashboard = new AIBIDashboard({
          instanceUrl: payload.instanceUrl,
          workspaceId: payload.workspaceId,
          dashboardId: payload.dashboardId,
          token: payload.token,
          container: containerRef.current,
          colorScheme: "light",
          getNewToken: async () => {
            const refreshed = await fetchDashboardToken(true);
            return refreshed.token;
          },
        });

        dashboardRef.current = dashboard;
        dashboard.initialize();
        // @databricks/aibi-client exposes no onLoad callback; hold the loading overlay
        // briefly so the embedded iframe can finish initial paint before revealing it.
        readyTimeoutId = setTimeout(() => {
          if (!isCancelled) {
            setStatus("ready");
          }
        }, 2000);
      } catch {
        if (!isCancelled) {
          setStatus("error");
        }
      }
    }

    mountDashboard();

    return () => {
      isCancelled = true;
      if (readyTimeoutId !== null) {
        clearTimeout(readyTimeoutId);
      }
      if (dashboardRef.current) {
        dashboardRef.current.destroy();
        dashboardRef.current = null;
      }
    };
  }, [attempt]);

  return (
    <div className="dashboard-viewport">
      {status === "loading" && (
        <div className="dashboard-state-overlay" role="status" aria-live="polite">
          <div className="loading-caption">
            <div className="spinner" aria-hidden="true" />
            <p className="state-message">Loading analytics dashboard...</p>
          </div>
          <div className="skeleton-shell" aria-hidden="true">
            <div className="skeleton-kpi-row">
              <div className="skeleton-box skeleton-kpi" />
              <div className="skeleton-box skeleton-kpi" />
              <div className="skeleton-box skeleton-kpi" />
              <div className="skeleton-box skeleton-kpi" />
            </div>
            <div className="skeleton-charts-row">
              <div className="skeleton-box skeleton-chart-lg" />
              <div className="skeleton-box skeleton-chart-lg" />
            </div>
          </div>
          <p className="state-submessage">
            First load may take 10&ndash;30s if the SQL Warehouse is resuming.
          </p>
        </div>
      )}

      {status === "error" && (
        <div className="dashboard-state-overlay" role="alert">
          <p className="state-message state-error">
            Dashboard could not be loaded. Please try again later.
          </p>
          <button
            type="button"
            className="retry-button"
            onClick={handleRetry}
          >
            Retry
          </button>
        </div>
      )}

      <div
        id="dashboard-container"
        ref={containerRef}
        className={`dashboard-mount${status === "ready" ? " is-ready" : ""}`}
      />
    </div>
  );
}
