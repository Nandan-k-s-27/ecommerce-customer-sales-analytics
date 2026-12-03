import Link from "next/link";
import Dashboard from "@/components/Dashboard";
import { ThemeToggle } from "@/components/ThemeContext";

export default function HomePage() {
  return (
    <div className="page-shell">
      <header className="topbar">
        <div className="topbar-inner">
          <div className="topbar-brand">
            <h1 className="topbar-title">E-Commerce Customer &amp; Sales Analytics</h1>
            <span className="topbar-divider" aria-hidden="true">
              /
            </span>
            <span className="topbar-subtitle">Databricks AI/BI</span>
          </div>
          <nav className="topbar-nav" aria-label="Primary">
            <ThemeToggle />
            <a
              href="https://github.com/Nandan-k-s-27/ecommerce-customer-sales-analytics"
              target="_blank"
              rel="noreferrer"
              className="nav-link"
            >
              GitHub
            </a>
            <Link href="/dashboard" className="nav-link nav-link-primary">
              Full Screen
            </Link>
          </nav>
        </div>
      </header>

      <main className="main-content">
        <section className="dashboard-frame" aria-label="Interactive Analytics Dashboard">
          <div className="dashboard-toolbar">
            <span className="toolbar-label">
              Executive Overview &middot; Sales &middot; Product &middot; Customers &middot; Delivery
            </span>
            <span className="toolbar-meta">
              Global filters: Date Range, Customer State, Product Category
            </span>
          </div>
          <Dashboard />
        </section>
      </main>

      <footer className="site-footer">
        <div className="footer-inner">
          <span>
            E-Commerce Lakehouse Analytics &mdash; Public external-user embedding via
            Databricks OAuth
          </span>
          <span className="footer-stack">
            Databricks &middot; Delta Lake &middot; Unity Catalog &middot; Azure &middot; Next.js
          </span>
        </div>
      </footer>
    </div>
  );
}
