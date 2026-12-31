import { useEffect, useRef, useState } from "react";
import { api, errorMessage, isActive, recoveryMode, runLabel, type Run } from "../../lib/gateway";
import type { AssistantTurn } from "../../lib/view";
import { Icon } from "./Symbol";

export function RunStatus({ run, recoveryEpoch, recovery, queued, onChange }: {
  run: Run; recoveryEpoch?: number; recovery?: AssistantTurn["recovery"]; queued: number; onChange: () => void;
}) {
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
  const waiting = run.status === "WAITING_APPROVAL" && recoveryMode(run.interaction?.risk_reason ?? run.last_error);
  const review = !waiting && recovery;
  const label = review && run.status === "COMPLETED" ? "Run finished" : runLabel(run, recoveryEpoch);
  return <><div className="run-strip" role="status"><span className="run-dot"/>{label}
    {review && <span className="run-recovery">
      {review.decision && (review.decision === "REJECT" ? "Retry declined · " : "Retry approved · ")}
      Check the result in the destination app.
    </span>}
    {run.last_error && !recoveryMode(run.last_error) && <span>{run.last_error}</span>}
    {isActive(run) && <>{queued > 0 && <label><input type="checkbox" checked={clear} onChange={e => setClear(e.target.checked)}/> Clear queue on stop</label>}
    <button className="text-btn" disabled={busy} onClick={() => void stop()}><Icon name="stop" size={13}/>Stop run</button></>}</div>
    {error && <p role="alert" className="error">{error}</p>}</>;
}
