"use client";

import { useEffect, useState } from "react";

export function JumpShortcut() {
  const [apple, setApple] = useState(false);
  useEffect(() => setApple(/Mac|iPhone|iPad/.test(navigator.platform)), []);
  return <kbd className="kbd">{apple ? "⌘K" : "Ctrl K"}</kbd>;
}
