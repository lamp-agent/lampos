import type { ReactNode } from "react";
import { Icon } from "./Symbol";
import { ThemeToggle } from "./ThemeToggle";

export function StudioHeader({ title, description, icon, onDock, children }: {
  title: string;
  description: string;
  icon: string;
  onDock: () => void;
  children?: ReactNode;
}) {
  return (
    <header className="studio-header">
      <div className="studio-topbar">
        <button type="button" className="icon-btn mobile-only" aria-label="Open sessions" onClick={onDock}>
          <Icon name="panes" />
        </button>
        <span className="studio-emblem"><Icon name={icon} size={19} /></span>
        <div className="studio-heading">
          <h1>{title}</h1>
          <p>{description}</p>
        </div>
        <ThemeToggle compact />
      </div>
      {children}
    </header>
  );
}
