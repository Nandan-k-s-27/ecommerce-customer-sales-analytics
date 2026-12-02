import type { Metadata } from "next";
import "./globals.css";

export const metadata: Metadata = {
  title: "E-Commerce Customer & Sales Analytics | Databricks AI/BI Dashboard",
  description:
    "Public interactive E-Commerce Customer & Sales Analytics dashboard powered by Databricks AI/BI external-user embedding, Delta Lake, and Unity Catalog.",
};

export default function RootLayout({
  children,
}: Readonly<{
  children: React.ReactNode;
}>) {
  return (
    <html lang="en">
      <body>{children}</body>
    </html>
  );
}
