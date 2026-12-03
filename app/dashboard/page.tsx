import Link from "next/link";
import Dashboard from "@/components/Dashboard";

export default function DashboardPage() {
  return (
    <div className="page-shell">
      <main className="main-content main-content-compact">
        <section className="dashboard-card" aria-label="Interactive Analytics Dashboard">
          <div className="dashboard-card-bar">
            <div className="dashboard-card-title-wrap">
              <span className="dashboard-card-dot" aria-hidden="true" />
              <span className="dashboard-card-label">
                E-Commerce Customer &amp; Sales Analytics &mdash; Focused View
              </span>
            </div>
            <div className="dashboard-card-meta">
              <span className="meta-pill">
                5 Pages &bull; Date Range &bull; State &bull; Category
              </span>
              <Link href="/" className="back-link">
                &larr; Overview
              </Link>
            </div>
          </div>
          <Dashboard />
        </section>
      </main>
    </div>
  );
}
