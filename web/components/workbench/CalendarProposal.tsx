import { Check, Clock3, TriangleAlert } from "lucide-react";
import { calendarChange, calendarOutcomes } from "../../lib/calendarPrep";

const stamp = (second?: "2-digit") => new Intl.DateTimeFormat(undefined, {
  day: "numeric", month: "short", year: "numeric", hour: "numeric", minute: "2-digit", second, timeZoneName: "short",
});
const short = stamp(), precise = stamp("2-digit");

function Instant({ at }: { at: number }) {
  const utc = new Date(at).toISOString();
  return <time dateTime={utc} title={utc}>{(at % 60_000 ? precise : short).format(at)}</time>;
}

export function CalendarProposal({ change, account }: {
  change: ReturnType<typeof calendarChange>;
  account?: string;
}) {
  if (!change) return <p role="alert">Couldn’t verify the calendar details. Refresh your inbox before acting.</p>;
  const { from, to, start, end, shift, outcome } = change;
  const Indicator = outcome === "VERIFIED" ? Check : outcome === "QUEUED" ? Clock3 : TriangleAlert;
  return <>
    {outcome && <div role="status" className="pulse-outcome" data-state={outcome}>
      <strong><Indicator size={16} />{calendarOutcomes[outcome][0]}</strong>
      <small>{calendarOutcomes[outcome][1]}</small>
    </div>}
    <div className="pulse-draft pulse-calendar">
      <h4>Moved {Math.abs(shift)} min {shift < 0 ? "earlier" : "later"}</h4>
      <dl>
        <div><dt>Was</dt><dd><Instant at={from} /></dd></div>
        <div><dt>Now</dt><dd><Instant at={to} /></dd></div>
      </dl>
      <h4>Private preparation · 15 min</h4>
      <dl>
        <div><dt>Account</dt><dd><bdi>{account || "Default account"}</bdi></dd></div>
        <div><dt>Start</dt><dd><Instant at={start} /></dd></div>
        <div><dt>End</dt><dd><Instant at={end} /></dd></div>
      </dl>
      {!outcome && <small>Primary calendar only. No guests or reminders.</small>}
    </div>
  </>;
}
