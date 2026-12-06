import type { ReactNode } from "react";

const glyphs: Record<string, ReactNode> = {
  phone: <path d="M7 3 4.5 4c-2 1-.5 6.5 4 11s10 6 11 4l1-2.5-5-2.5-1.5 2c-2.5-1-5-3.5-6-6L10 8z"/>,
  hangup: <path d="M3 14c0-5 4-7 9-7s9 2 9 7l-1 2-5-1v-3a12 12 0 0 0-6 0v3l-5 1z"/>,
  mic: <><rect x="9" y="2" width="6" height="13" rx="3"/><path d="M5 10a7 7 0 0 0 14 0m-7 7v4m-4 0h8"/></>,
  "mic-off": <><path d="m3 3 18 18M9 9v3a3 3 0 0 0 5 2m1-4V5a3 3 0 0 0-5-2M5 10a7 7 0 0 0 12 5m-5 2v4m-4 0h8"/></>,
  chevron: <path d="m6 9 6 6 6-6"/>,
  dot: <><circle cx="12" cy="12" r="7"/><circle cx="12" cy="12" r="2" fill="currentColor"/></>,
  panes: <><rect x="3" y="4" width="18" height="16" rx="3"/><path d="M9 4v16"/></>,
  stack: <><path d="m3 8 9-5 9 5-9 5zM3 12l9 5 9-5M3 16l9 5 9-5"/></>,
  plus: <path d="M12 5v14M5 12h14"/>,
  close: <path d="m6 6 12 12M18 6 6 18"/>,
  send: <path d="M12 19V5m-6 6 6-6 6 6"/>,
  image: <><rect x="3" y="3" width="18" height="18" rx="3"/><circle cx="9" cy="8" r="1.4"/><path d="m4 17 5-5 4 4 3-3 4 4"/></>,
  video: <><rect x="3" y="6" width="12" height="12" rx="3"/><path d="m15 10 6-3v10l-6-3"/></>,
  desktop: <><rect x="2.5" y="4" width="19" height="13" rx="2"/><path d="M8 21h8m-4-4v4"/></>,
  devices: <><rect x="2" y="4" width="14" height="11" rx="2"/><path d="M5 19h8m-4-4v4"/><rect x="17" y="9" width="5" height="12" rx="1.5"/></>,
  exit: <><path d="M10 4H5v16h5m-1-8h12m-5-5 5 5-5 5"/></>,
  power: <><path d="M12 2v9m-5-7a9 9 0 1 0 10 0"/></>,
  wave: <path d="M3 12h3l2-6 3 12 3-12 2 6h5"/>,
  arrow: <path d="M4 12h16m-6-6 6 6-6 6"/>,
  folder: <path d="M3 6a2 2 0 0 1 2-2h4l2 3h8a2 2 0 0 1 2 2v10H3z"/>,
  archive: <><path d="M4 8v12h16V8M9 12h6"/><rect x="2" y="4" width="20" height="4" rx="1"/></>,
  stop: <rect x="6" y="6" width="12" height="12" rx="2" fill="currentColor"/>,
  terminal: <><path d="m4 6 6 6-6 6m9-1h7"/></>,
};

export function Icon({ name, size = 18 }: { name: string; size?: number }) {
  return <svg aria-hidden="true" width={size} height={size} viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="1.6" strokeLinecap="round" strokeLinejoin="round">{glyphs[name]}</svg>;
}

export function Brand() {
  return <div className="brand"><span className="brand-symbol" aria-hidden="true">◒</span><strong>LampOS</strong></div>;
}

export function Orb({ small = false }: { small?: boolean }) {
  return <div aria-hidden="true" className={"orb" + (small ? " small" : "")}><i/><i/><i/><b/></div>;
}
