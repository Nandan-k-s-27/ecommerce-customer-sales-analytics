import Link from "next/link";
import Dashboard from "@/components/Dashboard";
import { ThemeToggle } from "@/components/ThemeContext";

export default function DashboardPage() {
  return (
    <div className="page-shell">
      <main className="main-content">
        <section className="dashboard-frame" aria-label="Interactive Analytics Dashboard">
          <div className="dashboard-toolbar">
            <span className="toolbar-label">
              E-Commerce Customer &amp; Sales Analytics
            </span>
            <div className="topbar-nav">
              <ThemeToggle />
              <Link href="/" className="nav-link">
                &larr; Back to Overview
              </Link>
            </div>
          </div>
          <Dashboard />
        </section>
      </main>
    </div>
  );
}
