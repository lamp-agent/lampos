import { useEffect, useRef, useState } from "react";
import { errorMessage, GatewayError, request } from "../../lib/gateway";
import { type Download, saveDownload } from "../../lib/download";
import { Icon } from "./Symbol";

function downloadError(err: unknown) {
  if (err instanceof GatewayError) {
    if (err.status === 403 || err.status === 404) return "This file is unavailable in this session.";
    if (err.status === 429) return "Too many downloads. Please try again in a moment.";
    return "The file could not be downloaded. Please try again.";
  }
  if (err instanceof TypeError) return "Download interrupted. Check your connection and try again.";
  return errorMessage(err);
}

export function DownloadButton({file, label = "Download"}: {file?: Download; label?: string}) {
  const active = useRef<AbortController | undefined>(undefined);
  const [percent, setPercent] = useState<number | null>(null);
  const [error, setError] = useState("");
  useEffect(() => {
    setError(""); setPercent(null);
    return () => { active.current?.abort(); active.current = undefined; };
  }, [file?.path]);
  if (!file) return null;
  async function save(file: Download) {
    if (active.current) { active.current.abort(); return; }
    const controller = new AbortController();
    active.current = controller;
    setError(""); setPercent(0);
    try {
      await saveDownload(file, request, controller.signal, p => {
        if (active.current === controller) setPercent(p);
      });
    } catch (err) {
      if (!controller.signal.aborted && !(err instanceof DOMException && err.name === "AbortError")) {
        setError(downloadError(err));
      }
    } finally {
      if (active.current === controller) { active.current = undefined; setPercent(null); }
    }
  }
  return <>
    <button className="text-btn" type="button" onClick={() => void save(file)}>
      <Icon name="download" size={14}/>{percent == null ? label : "Cancel · " + percent + "%"}
    </button>
    {error && <small role="alert" className="error">{error}</small>}
  </>;
}
