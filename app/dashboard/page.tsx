import Dashboard from "@/components/Dashboard";

export default function DashboardPage() {
  return (
    <main className="main-content">
      <section className="dashboard-card" aria-label="Interactive Analytics Dashboard">
        <div className="dashboard-card-bar">
          <span className="dashboard-card-label">
            E-Commerce Customer &amp; Sales Analytics &mdash; Live Dashboard
          </span>
          <span className="dashboard-card-hint">
            5 Pages &bull; Global Filters: Date Range, Customer State, Product Category
          </span>
        </div>
        <Dashboard />
      </section>
    </main>
  );
}
