import { useEffect, useRef, useState } from "react";
import { api, errorMessage, isActive, runLabel, type Run } from "../../lib/gateway";
import { Icon } from "./Symbol";

export function RunStatus({ run, recoveryEpoch, queued, onChange }: { run: Run; recoveryEpoch?: number; queued: number; onChange: () => void }) {
  const [busy, setBusy] = useState(false);
  const [clear, setClear] = useState(false);
  const [error, setError] = useState("");
  const controller = useRef<AbortController | null>(null);
  useEffect(() => () => controller.current?.abort(), []);
  async function stop() {
    if (controller.current) return;
    const c = new AbortController(); controller.current = c; setBusy(true); setError("");
    try {
      await api("/runs/" + encodeURIComponent(run.id) + "/cancel?clear_queue=" + clear, { method: "POST", signal: c.signal });
      if (!c.signal.aborted) onChange();
    } catch (e) { if (!c.signal.aborted) setError(errorMessage(e)); }
    finally { controller.current = null; if (!c.signal.aborted) setBusy(false); }
  }
  return <><div className="run-strip" role="status"><span className="run-dot"/>{runLabel(run, recoveryEpoch)}
    {run.last_error && <span>{run.last_error}</span>}
    {isActive(run) && <>{queued > 0 && <label><input type="checkbox" checked={clear} onChange={e => setClear(e.target.checked)}/> Clear queue on stop</label>}
    <button className="text-btn" disabled={busy} onClick={() => void stop()}><Icon name="stop" size={13}/>Stop run</button></>}</div>
    {error && <p role="alert" className="error">{error}</p>}</>;
}
