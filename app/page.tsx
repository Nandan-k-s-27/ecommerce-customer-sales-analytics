import DatabricksDashboard from "@/components/DatabricksDashboard";

const TECHNOLOGIES = [
  "Databricks",
  "Delta Lake",
  "Unity Catalog",
  "Databricks SQL",
  "Azure",
  "Python",
  "SQL",
  "Next.js",
  "TypeScript",
];

export default function HomePage() {
  return (
    <div className="page-shell">
      <header className="site-header">
        <div className="header-inner">
          <div className="header-title-group">
            <h1>E-Commerce Customer &amp; Sales Analytics</h1>
            <p className="header-subtitle">
              Databricks | Azure | SQL | Data Engineering
            </p>
          </div>
          <div className="header-badges">
            <span className="badge badge-live">Interactive Analytics Dashboard</span>
            <span className="badge">External-User Embedding</span>
          </div>
        </div>
      </header>

      <main className="main-content">
        <section className="dashboard-card" aria-label="Interactive Analytics Dashboard">
          <div className="dashboard-card-bar">
            <span className="dashboard-card-label">
              Databricks AI/BI Dashboard &mdash; Live Interactive View
            </span>
            <span className="dashboard-card-hint">
              5 Pages &bull; Global Filters: Date Range, Customer State, Product Category
            </span>
          </div>
          <DatabricksDashboard />
        </section>

        <footer className="portfolio-footer">
          <div className="footer-section">
            <h2>Project</h2>
            <p>
              <strong>E-Commerce Customer &amp; Sales Analytics Pipeline</strong> &mdash;
              End-to-end Lakehouse analytics powered by Databricks AI/BI, Unity Catalog
              Gold tables, and secure server-side OAuth token exchange for public
              external-user embedding.
            </p>
          </div>
          <div className="footer-section">
            <h2>Technology</h2>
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
