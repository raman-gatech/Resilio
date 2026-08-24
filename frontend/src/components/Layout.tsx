import {
  Activity,
  Boxes,
  CircleGauge,
  Menu,
  Plus,
  Server,
  ShieldCheck,
  X,
} from "lucide-react";
import { useState } from "react";
import { NavLink, Outlet } from "react-router-dom";

const navigation = [
  { to: "/", label: "Overview", icon: CircleGauge, end: true },
  { to: "/workflows", label: "Workflows", icon: Boxes },
  { to: "/workers", label: "Workers", icon: Server },
  { to: "/dead-letter", label: "Dead letter", icon: Activity },
  { to: "/create", label: "Create workflow", icon: Plus },
];

export function Layout() {
  const [menuOpen, setMenuOpen] = useState(false);
  return (
    <div className="app-shell">
      <a className="skip-link" href="#main-content">Skip to content</a>
      <header className="mobile-header">
        <Brand />
        <button
          className="icon-button"
          type="button"
          aria-label={menuOpen ? "Close navigation" : "Open navigation"}
          aria-expanded={menuOpen}
          onClick={() => setMenuOpen((value) => !value)}
        >
          {menuOpen ? <X size={20} /> : <Menu size={20} />}
        </button>
      </header>
      <aside className={`sidebar ${menuOpen ? "is-open" : ""}`}>
        <Brand />
        <nav aria-label="Primary navigation">
          {navigation.map(({ to, label, icon: Icon, end }) => (
            <NavLink
              key={to}
              to={to}
              end={end}
              onClick={() => setMenuOpen(false)}
              className={({ isActive }) => (isActive ? "nav-link active" : "nav-link")}
            >
              <Icon size={17} aria-hidden="true" />
              {label}
            </NavLink>
          ))}
        </nav>
        <div className="sidebar-foot">
          <span className="live-dot" aria-hidden="true" />
          <div>
            <strong>Local cluster</strong>
            <span>development</span>
          </div>
        </div>
      </aside>
      {menuOpen && <button className="scrim" aria-label="Close navigation" onClick={() => setMenuOpen(false)} />}
      <main id="main-content" className="main-content">
        <Outlet />
      </main>
    </div>
  );
}

function Brand() {
  return (
    <NavLink className="brand-lockup" to="/" aria-label="Resilio overview">
      <span className="brand-mark"><ShieldCheck size={19} aria-hidden="true" /></span>
      <span><strong>Resilio</strong><small>operations</small></span>
    </NavLink>
  );
}
