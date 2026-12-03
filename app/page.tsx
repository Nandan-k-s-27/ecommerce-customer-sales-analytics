import Link from "next/link";
import Dashboard from "@/components/Dashboard";

const TECHNOLOGIES = [
  "Databricks AI/BI",
  "Delta Lake",
  "Unity Catalog",
  "Databricks SQL",
  "Azure",
  "Python",
  "SQL",
  "Next.js 15",
  "TypeScript",
];

export default function HomePage() {
  return (
    <div className="page-shell">
      <header className="site-header">
        <div className="header-inner">
          <div className="header-title-group">
            <div className="header-eyebrow">
              <span className="live-dot" aria-hidden="true" />
              <span>Databricks Lakehouse &bull; Public External-User Embed</span>
            </div>
            <h1>E-Commerce Customer &amp; Sales Analytics</h1>
            <p className="header-subtitle">
              Interactive 5-page Databricks AI/BI dashboard backed by Unity Catalog Gold
              tables and server-side OIDC token exchange &mdash; no Databricks login
              required.
            </p>
          </div>
          <div className="header-actions">
            <span className="badge badge-live">Live Lakehouse</span>
            <span className="badge">OAuth Scoped Token</span>
            <Link href="/dashboard" className="header-cta">
              Focused View &rarr;
            </Link>
          </div>
        </div>
      </header>

      <main className="main-content">
        <section className="dashboard-card" aria-label="Interactive Analytics Dashboard">
          <div className="dashboard-card-bar">
            <div className="dashboard-card-title-wrap">
              <span className="dashboard-card-dot" aria-hidden="true" />
              <span className="dashboard-card-label">
                Databricks AI/BI Dashboard
              </span>
            </div>
            <div className="dashboard-card-meta">
              <span className="meta-pill">5 Pages</span>
              <span className="meta-pill">
                Filters: Date Range &bull; Customer State &bull; Product Category
              </span>
            </div>
          </div>
          <Dashboard />
        </section>

        <footer className="portfolio-footer">
          <div className="footer-card">
            <h2>Project Architecture</h2>
            <p>
              <strong>Medallion Lakehouse Pipeline</strong> &mdash; Bronze, Silver, and
              Gold Delta tables in Unity Catalog power the published Databricks AI/BI
              dashboard as the single analytics source of truth.
            </p>
          </div>
          <div className="footer-card">
            <h2>Security &amp; Embedding</h2>
            <p>
              Server-side Vercel API route exchanges Service Principal OAuth credentials
              for a short-lived, dashboard-scoped OIDC token. No client secrets are
              exposed to the browser.
            </p>
          </div>
          <div className="footer-card">
            <h2>Technology Stack</h2>
            <ul className="tech-list">
              {TECHNOLOGIES.map((tech) => (
                <li key={tech} className="tech-pill">
                  {tech}
                </li>
              ))}
            </ul>
          </div>
        </footer>
      </main>
    </div>
  );
}
