import { useEffect, useState } from "react";
import { ChartNoAxesColumn, ChevronDown } from "lucide-react";
import { api, GatewayError } from "../../lib/gateway";
import { validInboxMetrics, type InboxMetrics } from "../../lib/inboxMetrics";

const percent = new Intl.NumberFormat(undefined, { style: "percent", maximumFractionDigits: 1 });
const date = new Intl.DateTimeFormat(undefined, { dateStyle: "medium", timeStyle: "short" });

function Totals({ metrics: m }: { metrics: InboxMetrics }) {
  const decisions = m.approved + m.dismissed;
  const finished = m.calendar_approved - m.queued;
  return <>
    <small>Items created in personal conversations you can access<br />
      <time dateTime={m.window_start}>{date.format(Date.parse(m.window_start))}</time> – <time dateTime={m.as_of}>{date.format(Date.parse(m.as_of))}</time>
    </small>
    <section aria-label="Proposal decisions">
      <h4>Approval rate <strong>{m.adoption_rate === null ? "No decisions" : percent.format(m.adoption_rate)}</strong></h4>
      {decisions > 0 && <p>Approved {m.approved} of {decisions} · {m.dismissed} dismissed</p>}
      <p>{m.proposed} proposed · {m.pending} pending · {m.expired} expired</p>
      <small>Information only · {m.info_only} including dismissed updates</small>
    </section>
    <section aria-label="Calendar outcomes">
      <h4>Calendar verification <strong>{m.verified_rate === null ? "No finished checks" : percent.format(m.verified_rate)}</strong></h4>
      {finished > 0 && <p>Verified {m.verified} of {finished} finished {finished === 1 ? "check" : "checks"}</p>}
      <p>{m.calendar_approved} approved · {m.queued} queued · {m.uncertain} uncertain · {m.failed} failed</p>
      <small>{m.stale} skipped · {m.conflicts} due to a scheduling conflict</small>
    </section>
  </>;
}

function Report() {
  const [metrics, setMetrics] = useState<InboxMetrics>();
  const [error, setError] = useState("");
  useEffect(() => {
    const controller = new AbortController();
    api<unknown>("/inbox/metrics", { signal: controller.signal, redirect: "error" }).then(result => {
      if (controller.signal.aborted) return;
      if (validInboxMetrics(result)) setMetrics(result);
      else setError("Couldn’t verify the activity report.");
    }).catch(err => {
      if (controller.signal.aborted) return;
      setError(err instanceof GatewayError && [401, 403].includes(err.status)
        ? "You don’t have access to this activity report."
        : "Couldn’t load inbox activity.");
    });
    return () => controller.abort();
  }, []);
  if (error) return <p role="alert">{error} Close and reopen the report to check again.</p>;
  return metrics ? <Totals metrics={metrics} /> : <p role="status">Loading inbox activity…</p>;
}

export function InboxActivity({ revision }: { revision: number }) {
  const [available, setAvailable] = useState(false);
  const [expanded, setExpanded] = useState(false);
  const [visible, setVisible] = useState(() => typeof document === "undefined" || !document.hidden);
  useEffect(() => {
    const controller = new AbortController();
    api<{ available: string[] }>("/system/Capabilities", { signal: controller.signal }).then(result => {
      if (!controller.signal.aborted) setAvailable(result.available.includes("proactive_inbox_metrics"));
    }).catch(() => { /* Older deployments still support the regular inbox. */ });
    const changed = () => setVisible(!document.hidden);
    document.addEventListener("visibilitychange", changed);
    return () => {
      controller.abort();
      document.removeEventListener("visibilitychange", changed);
    };
  }, []);
  if (!available) return null;
  return <details className="pulse-activity" onToggle={event => setExpanded(event.currentTarget.open)}>
    <summary><ChartNoAxesColumn size={16} /> Inbox activity · Last 30 days <ChevronDown size={15} /></summary>
    {expanded && visible && <div className="pulse-report"><Report key={revision} /></div>}
  </details>;
}
