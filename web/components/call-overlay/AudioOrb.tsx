"use client";

import { useEffect, useRef } from "react";
import type { Stage } from "./session";

export function AudioOrb({
  stage,
  muted = false,
  size = 240,
}: {
  stage: Stage | "Idle";
  muted?: boolean;
  size?: number;
}) {
  const canvasRef = useRef<HTMLCanvasElement>(null);

  useEffect(() => {
    const canvas = canvasRef.current;
    if (!canvas) return;
    const ctx = canvas.getContext("2d");
    if (!ctx) return;

    const dpr = Math.min(window.devicePixelRatio || 1, 2);
    canvas.width = size * dpr;
    canvas.height = size * dpr;
    ctx.setTransform(dpr, 0, 0, dpr, 0, 0);

    const reduced = window.matchMedia?.("(prefers-reduced-motion: reduce)").matches;
    let raf = 0;
    let t = 0;

    function draw() {
      if (!ctx) return;
      const cx = size / 2;
      const cy = size / 2;
      ctx.clearRect(0, 0, size, size);

      const speed =
        stage === "Speaking"
          ? 0.068
          : stage === "Thinking" || stage === "Spawning sub-agent"
            ? 0.045
            : stage === "Listening" && !muted
              ? 0.028
              : 0.015;
      t += reduced ? 0 : speed;

      const energy =
        stage === "Speaking"
          ? 1.0
          : stage === "Thinking" || stage === "Spawning sub-agent"
            ? 0.68
            : stage === "Listening" && !muted
              ? 0.42
              : 0.16;

      // Ambient radial glow
      const glowRadius = size * (0.44 + Math.sin(t * 1.4) * 0.03 * energy);
      const glow = ctx.createRadialGradient(cx, cy, size * 0.08, cx, cy, glowRadius);
      if (muted && stage === "Listening") {
        glow.addColorStop(0, "rgba(148, 163, 184, 0.24)");
        glow.addColorStop(0.6, "rgba(100, 116, 139, 0.08)");
        glow.addColorStop(1, "rgba(0, 0, 0, 0)");
      } else if (stage === "Thinking" || stage === "Spawning sub-agent") {
        glow.addColorStop(0, "rgba(94, 234, 212, 0.38)");
        glow.addColorStop(0.55, "rgba(16, 185, 129, 0.14)");
        glow.addColorStop(1, "rgba(0, 0, 0, 0)");
      } else {
        glow.addColorStop(0, "rgba(62, 224, 158, 0.44)");
        glow.addColorStop(0.55, "rgba(16, 185, 129, 0.14)");
        glow.addColorStop(1, "rgba(0, 0, 0, 0)");
      }
      ctx.fillStyle = glow;
      ctx.beginPath();
      ctx.arc(cx, cy, glowRadius, 0, Math.PI * 2);
      ctx.fill();

      // 48-bar radial harmonic spectrum
      const bars = 48;
      const baseR = size * 0.265;
      for (let i = 0; i < bars; i++) {
        const angle = (i / bars) * Math.PI * 2 - Math.PI / 2;
        const harmonic =
          Math.sin(t * 2.2 + i * 0.45) * 0.5 +
          Math.cos(t * 3.1 - i * 0.28) * 0.35 +
          Math.sin(t * 1.3 + i * 0.9) * 0.15;
        const amp = Math.max(0.08, (0.5 + harmonic * 0.5) * energy);
        const len = size * (0.025 + amp * 0.115);

        const x1 = cx + Math.cos(angle) * baseR;
        const y1 = cy + Math.sin(angle) * baseR;
        const x2 = cx + Math.cos(angle) * (baseR + len);
        const y2 = cy + Math.sin(angle) * (baseR + len);

        ctx.strokeStyle =
          muted && stage === "Listening"
            ? `rgba(148, 163, 184, ${0.28 + amp * 0.4})`
            : stage === "Speaking"
              ? `rgba(110, 245, 190, ${0.38 + amp * 0.62})`
              : `rgba(62, 224, 158, ${0.28 + amp * 0.55})`;
        ctx.lineWidth = Math.max(1.8, size * 0.011);
        ctx.lineCap = "round";
        ctx.beginPath();
        ctx.moveTo(x1, y1);
        ctx.lineTo(x2, y2);
        ctx.stroke();
      }

      // Inner orbital glass ring
      ctx.save();
      ctx.translate(cx, cy);
      ctx.rotate(t * 0.38);
      ctx.strokeStyle = "rgba(167, 243, 208, 0.34)";
      ctx.lineWidth = 1.2;
      ctx.beginPath();
      ctx.ellipse(0, 0, size * 0.22, size * 0.13, 0, 0, Math.PI * 2);
      ctx.stroke();
      ctx.rotate(Math.PI / 3);
      ctx.strokeStyle = "rgba(94, 234, 212, 0.24)";
      ctx.beginPath();
      ctx.ellipse(0, 0, size * 0.22, size * 0.13, 0, 0, Math.PI * 2);
      ctx.stroke();
      ctx.restore();

      // Core liquid glass sphere
      const coreR = size * (0.165 + Math.sin(t * 2.1) * 0.014 * energy);
      const core = ctx.createRadialGradient(
        cx - coreR * 0.32,
        cy - coreR * 0.35,
        coreR * 0.1,
        cx,
        cy,
        coreR,
      );
      if (muted && stage === "Listening") {
        core.addColorStop(0, "#cbd5e1");
        core.addColorStop(0.55, "#475569");
        core.addColorStop(1, "#1e293b");
      } else {
        core.addColorStop(0, "#ecfdf5");
        core.addColorStop(0.35, "#5eead4");
        core.addColorStop(0.72, "#10b981");
        core.addColorStop(1, "#064e3b");
      }
      ctx.fillStyle = core;
      ctx.beginPath();
      ctx.arc(cx, cy, coreR, 0, Math.PI * 2);
      ctx.fill();

      // Specular crescent highlight
      ctx.fillStyle = "rgba(255, 255, 255, 0.36)";
      ctx.beginPath();
      ctx.ellipse(cx - coreR * 0.28, cy - coreR * 0.32, coreR * 0.26, coreR * 0.13, -0.5, 0, Math.PI * 2);
      ctx.fill();

      if (!reduced) raf = requestAnimationFrame(draw);
    }

    draw();
    return () => cancelAnimationFrame(raf);
  }, [stage, muted, size]);

  return (
    <canvas
      ref={canvasRef}
      className="audio-orb-canvas"
      style={{ width: size, height: size }}
      aria-hidden="true"
    />
  );
}
