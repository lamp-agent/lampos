import { useEffect, useRef, useState } from "react";
import { errorMessage, request, type HistoryEvent } from "../../lib/gateway";
import { callDownload } from "../../lib/download";
import { DownloadButton } from "../workbench/DownloadButton";
import { Icon } from "../workbench/Symbol";

export function CallMedia({ session, event, item }: { session: string; event: HistoryEvent; item: { uri: string; mime: string } }) {
  const [url, setURL] = useState("");
  const [error, setError] = useState("");
  const [loading, setLoading] = useState(false);
  const active = useRef<AbortController | null>(null);
  const blobURL = useRef("");
  useEffect(() => () => {
    active.current?.abort();
    if (blobURL.current) URL.revokeObjectURL(blobURL.current);
  }, []);
  const image = item.mime.startsWith("image/");
  async function open() {
    if (!event.call || active.current) return;
    const abort = new AbortController(); active.current = abort; setLoading(true); setError("");
    const params = new URLSearchParams({ session_id: session, turn_id: event.call.turn_id, role: event.role, uri: item.uri });
    try {
      const response = await request("/realtime/calls/" + encodeURIComponent(event.call.call_id) + "/media?" + params, { signal: abort.signal });
      const blob = await response.blob();
      if (abort.signal.aborted) return;
      if (blob.type.split(";")[0] !== (image ? "image/jpeg" : "audio/wav")) throw new Error("Unexpected recording format.");
      blobURL.current = URL.createObjectURL(blob); setURL(blobURL.current);
    } catch (err) { if (!abort.signal.aborted) setError(errorMessage(err)); }
    finally { active.current = null; if (!abort.signal.aborted) setLoading(false); }
  }
  return <div className="turn-media">{url ? image ? <img src={url} alt="Shared call frame"/> : <audio controls preload="metadata" src={url}/> :
    <button className="text-btn" disabled={loading} onClick={() => void open()}><Icon name={image ? "image" : "wave"} size={14}/>{image ? "View frame" : "Load recording"}</button>}
    <DownloadButton file={callDownload(session, event, item)} label={image ? "Download frame" : "Download recording"}/>
    {error && <small role="alert" className="error">{error}</small>}</div>;
}
