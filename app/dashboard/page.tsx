import Link from "next/link";
import Dashboard from "@/components/Dashboard";

export default function DashboardPage() {
  return (
    <div className="page-shell">
      <main className="main-content">
        <section className="dashboard-frame" aria-label="Interactive Analytics Dashboard">
          <div className="dashboard-toolbar">
            <span className="toolbar-label">
              E-Commerce Customer &amp; Sales Analytics
            </span>
            <Link href="/" className="nav-link">
              &larr; Back to Overview
            </Link>
          </div>
          <Dashboard />
        </section>
      </main>
    </div>
  );
}
