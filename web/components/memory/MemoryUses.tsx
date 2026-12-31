import { useEffect, useRef, useState } from "react";
import { agentName } from "../../lib/agents";
import { api, errorMessage, type Session } from "../../lib/gateway";

export type InspectMemory = (session: Session, seq: number, run?: string) => void;

const sources = { automatic: "Automatic recall", search: "Memory search", both: "Automatic recall and search" };
type Use = {
  run_id: string; session_id: string; answer_seq: number; answered_at: string;
  agent_id: string; via: keyof typeof sources;
};
type Uses = { items: Use[]; recent_run_limit: number };
type Props = { path: string; onInspect: InspectMemory };

export function MemoryLink({ path, onInspect, session, seq, run }: Props & {
  session: string; seq: number; run?: string;
}) {
  const [busy, setBusy] = useState(false);
  const [problem, setProblem] = useState("");
  const controller = useRef<AbortController | null>(null);
  useEffect(() => () => controller.current?.abort(), [path, session, seq, run]);

  async function open() {
    controller.current?.abort();
    controller.current = new AbortController();
    const { signal } = controller.current;
    setBusy(true);
    setProblem("");
    try {
      // An open card can outlive a correction, deletion, rewind or revocation.
      const current = await api<Uses>(path, { signal });
      if (run && !current.items.some(row => row.run_id === run && row.session_id === session && row.answer_seq === seq))
        throw new Error();
      const data = await api<Session>("/sessions/" + encodeURIComponent(session), { signal });
      if (data.id !== session || data.app_id || data.status !== "ACTIVE" || seq > (data.active_head_seq_no ?? data.last_seq_no ?? 0))
        throw new Error();
      if (!signal.aborted) onInspect(data, seq, run);
    } catch {
      if (!signal.aborted) setProblem("This conversation is no longer available here.");
    } finally {
      if (!signal.aborted) setBusy(false);
    }
  }

  return <>
    <button className="studio-button" type="button" disabled={busy} onClick={() => void open()}>
      {busy ? "Opening…" : run ? "View answer" : "View source"}
    </button>
    {problem && <span role="alert" className="memory-error">{problem}</span>}
  </>;
}

export function MemoryUses({ path, onInspect }: Props) {
  const [expanded, setExpanded] = useState(false);
  const [result, setResult] = useState<Uses>();
  const [error, setError] = useState("");
  useEffect(() => {
    if (!expanded) return;
    const controller = new AbortController();
    const { signal } = controller;
    void api<Uses>(path, { signal }).then(
      data => { if (!signal.aborted) setResult(data); },
      reason => { if (!signal.aborted) setError(errorMessage(reason)); },
    );
    return () => controller.abort();
  }, [expanded, path]);

  return (
    <div className="memory-evidence memory-uses">
      <button className="studio-badge" type="button" aria-expanded={expanded} onClick={() => {
        setResult(undefined);
        setError("");
        setExpanded(!expanded);
      }}>Recent answers</button>
      {expanded && (error ? <span role="alert" className="memory-error">{error}</span> : !result
        ? <span role="status">Checking recent answers…</span> : <>
          <p>{result.items.length
            ? "The model received this version when preparing each reply below. It may not have relied on it."
            : "No recorded matches for this version."} Checked up to {result.recent_run_limit} recent replies.</p>
          {result.items.map(row => (
            <div key={row.run_id} className="memory-use">
              <div>
                <strong>{agentName(row.agent_id)}</strong> · <time dateTime={row.answered_at}>
                  {new Date(row.answered_at).toLocaleString()}
                </time>
                <br />{sources[row.via]} · Event {row.answer_seq}
              </div>
              <MemoryLink path={path} session={row.session_id} run={row.run_id} seq={row.answer_seq} onInspect={onInspect} />
            </div>
          ))}
        </>)}
    </div>
  );
}
