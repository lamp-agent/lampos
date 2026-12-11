"use client";

import { useEffect, useState } from "react";
import { Icon } from "./Symbol";

export type ThemeMode = "dark" | "light";

export function useTheme() {
  const [theme, setTheme] = useState<ThemeMode>("dark");

  useEffect(() => {
    const current = document.documentElement.getAttribute("data-theme");
    if (current === "light" || current === "dark") setTheme(current);
    const sync = () => {
      const next = document.documentElement.getAttribute("data-theme");
      if (next === "light" || next === "dark") setTheme(next);
    };
    window.addEventListener("lampos:theme-change", sync);
    return () => window.removeEventListener("lampos:theme-change", sync);
  }, []);

  function setMode(next: ThemeMode) {
    document.documentElement.setAttribute("data-theme", next);
    try {
      localStorage.setItem("lampos.theme", next);
    } catch {}
    setTheme(next);
    window.dispatchEvent(new Event("lampos:theme-change"));
  }

  function toggle() {
    setMode(theme === "dark" ? "light" : "dark");
  }

  return { theme, toggle, setMode };
}

export function ThemeToggle({ compact = false }: { compact?: boolean }) {
  const { theme, toggle } = useTheme();
  const label = theme === "dark" ? "Switch to light mode" : "Switch to dark mode";
  return (
    <button
      type="button"
      className={compact ? "icon-btn" : "theme-toggle"}
      onClick={toggle}
      title={label}
      aria-label={label}
    >
      <Icon name={theme === "dark" ? "sun" : "moon"} size={16} />
      {!compact && <span>{theme === "dark" ? "Light" : "Dark"}</span>}
    </button>
  );
}
