"use client";

import { useEffect, useRef, useState } from "react";
import { Pause, Play } from "lucide-react";
import type { FieldActivity, mountField } from "./field";

const motionKey = "lampos.lumi.paused";

export function LumiField({ compact = false, activity = "idle" }: { compact?: boolean; activity?: FieldActivity }) {
  const canvas = useRef<HTMLCanvasElement>(null);
  const [mode, setMode] = useState<"loading" | "static" | "playing" | "paused">("loading");
  const field = useRef<ReturnType<typeof mountField> | null>(null);
  const current = useRef(activity);
  useEffect(() => {
    current.current = activity;
    field.current?.setActivity(activity);
  }, [activity]);
  useEffect(() => {
    const motion = matchMedia("(prefers-reduced-motion: reduce)");
    let active = true;
    function stop() {
      if (!active) return;
      field.current?.dispose();
      field.current = null;
      setMode("static");
    }
    function preference() {
      if (field.current) {
        let paused = motion.matches;
        try { paused ||= localStorage.getItem(motionKey) === "1"; } catch { /* Session-only controls. */ }
        field.current.pause(paused);
        setMode(paused ? "paused" : "playing");
      }
    }
    motion.addEventListener("change", preference);
    void import("./field").then(({ mountField }) => {
      if (!active || !canvas.current) return;
      field.current = mountField(canvas.current, compact, stop);
      field.current.setActivity(current.current);
      preference();
    }).catch(stop);
    return () => {
      active = false;
      motion.removeEventListener("change", preference);
      field.current?.dispose();
      field.current = null;
    };
  }, [compact]);

  const playing = mode === "playing";
  return (
    <div className={"lumi-field" + (compact ? " compact" : "")} data-motion={mode} data-activity={activity}>
      <div className="lumi-halo" aria-hidden="true" />
      <canvas aria-hidden="true" ref={canvas} />
      {(playing || mode === "paused") && (
        <button
          className="motion-control"
          type="button"
          aria-label={playing ? "Pause Lumi animation" : "Play Lumi animation"}
          title={playing ? "Pause animation" : "Play animation"}
          onClick={() => {
            try {
              if (playing) localStorage.setItem(motionKey, "1");
              else localStorage.removeItem(motionKey);
            } catch { /* The in-memory control still works. */ }
            field.current?.pause(playing);
            setMode(playing ? "paused" : "playing");
          }}
        >
          {playing ? <Pause size={13} /> : <Play size={13} />}
        </button>
      )}
    </div>
  );
}
