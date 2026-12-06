import { useEffect, useState } from "react";
import { api } from "../../lib/gateway";
import "./specialists.css";

interface Benchmark {
  version: number;
  source: "reference" | "candidate";
  passed: number;
  cases: number;
  pass_at_1: number;
  meets_baseline: boolean;
}

interface Specialist {
  agent_id: string;
  display_name: string;
  description: string;
  version: number;
  capabilities: string[];
  benchmark?: Benchmark;
}

const systemID = /^sys\.[a-z][a-z0-9]*(-[a-z0-9]+)*$/;
const versionPin = /^v[1-9][0-9]*$/;

export function splitHandoffs(input: string) {
  const channels = new Set<string>();
  return input.split(/[\s,]+/).filter(ref => {
    // The registry treats the bare ID and @stable as one grant.
    const [id, channel, ...extra] = ref.split("@");
    const key = id.startsWith("sys.") && channel === "stable" && !extra.length ? id : ref;
    if (!ref || channels.has(key)) return false;
    channels.add(key);
    return true;
  });
}

export function validateHandoffs(refs: string[]) {
  for (const ref of refs) {
    if (!ref.startsWith("sys.")) continue;
    const [id, channel = "stable", ...extra] = ref.split("@");
    if (!systemID.test(id) || id.length > 64 || extra.length ||
        (channel !== "stable" && (!versionPin.test(channel) || Number(channel.slice(1)) > 2147483647))) {
      throw new Error("Use a specialist ID with @stable or a version such as @v1.");
    }
  }
  return refs;
}

function catalogEntries(data: { specialists: Specialist[] }) {
  const seen = new Set<string>();
  if (!Array.isArray(data?.specialists)) throw new Error("Missing catalog");
  for (const item of data.specialists) {
    if (!item || !systemID.test(item.agent_id) || typeof item.agent_id !== "string" || seen.has(item.agent_id) ||
        !Number.isSafeInteger(item.version) || item.version < 1 || typeof item.display_name !== "string" || !item.display_name ||
        typeof item.description !== "string" || !Array.isArray(item.capabilities) || !item.capabilities.every(c => typeof c === "string")) {
      throw new Error("Invalid specialist");
    }
    seen.add(item.agent_id);
  }
  return data.specialists;
}

function BenchmarkBadge({ score, version }: { score?: Benchmark; version: number }) {
  if (!score || score.version !== version || !["reference", "candidate"].includes(score.source) ||
      !Number.isSafeInteger(score.cases) || score.cases <= 0 || !Number.isSafeInteger(score.passed) ||
      score.passed < 0 || score.passed > score.cases || typeof score.meets_baseline !== "boolean" ||
      !Number.isFinite(score.pass_at_1) || score.pass_at_1 < 0 || score.pass_at_1 > 1) {
    return <span className="specialist-score">v{version} · No benchmark</span>;
  }
  const source = score.source === "reference" ? "Offline reference" : "Candidate evaluation";
  const rate = new Intl.NumberFormat("en", { style: "percent", maximumFractionDigits: 1 }).format(score.pass_at_1);
  return <span className="specialist-score" data-passing={score.meets_baseline}
    title={source + " · " + score.passed + "/" + score.cases + " cases passed · Pass@1 " + rate}>
    {source} · v{version} · {rate} · {score.meets_baseline ? "Passed" : "Below baseline"}
  </span>;
}

export function SpecialistPicker({ handoffs, onChange }: { handoffs: string[]; onChange: (refs: string[]) => void }) {
  const [items, setItems] = useState<Specialist[] | null>(null);
  const [failed, setFailed] = useState(false);
  const [revision, setRevision] = useState(0);
  useEffect(() => {
    const ctl = new AbortController();
    setFailed(false);
    setItems(null);
    void api<{ specialists: Specialist[] }>("/specialists", { signal: ctl.signal }).then(catalogEntries).then(rows => {
      if (!ctl.signal.aborted) setItems(rows);
    }).catch(() => { if (!ctl.signal.aborted) setFailed(true); });
    return () => ctl.abort();
  }, [revision]);

  const selected = handoffs.filter(ref => ref.startsWith("sys."));
  const remove = (ref: string) => onChange(handoffs.filter(existing => existing !== ref));

  return <section className="specialist-picker" aria-labelledby="specialist-heading">
    <header>
      <h3 id="specialist-heading">Mount Official Platform Specialists <code>sys.*</code></h3>
      <button type="button" className="text-btn" disabled={!failed && !items}
        onClick={() => setRevision(v => v + 1)}>{failed ? "Retry" : "Refresh"}</button>
    </header>
    <p>Choose who can receive delegated tasks. Follow the stable release or pin a version.</p>
    {failed ? <p role="alert" className="error">Couldn’t load specialists. Your handoff IDs are unchanged.</p>
      : !items ? <p role="status">Loading specialists…</p>
      : items.length === 0 && <p role="status">No official specialists are available.</p>}
    {items?.map(item => {
      const id = item.agent_id;
      const refs = selected.filter(ref => ref.split("@")[0] === id);
      const channels = new Set(refs.map(ref => ref.split("@")[1] || "stable"));
      const current = "v" + item.version;
      const multiple = refs.length > 1;
      return <article className="specialist-row" key={id} data-selected={refs.length > 0} aria-label={id}>
        <div className="specialist-title">
          <div><strong>{item.display_name}</strong><code>{id}</code></div>
          {!multiple && <button type="button" role="switch" className="specialist-switch" aria-label={"Mount " + id}
            aria-checked={refs.length === 1} onClick={() => refs.length ? remove(refs[0]) : onChange([...handoffs, id])}><span/></button>}
        </div>
        <p>{item.description}</p>
        <ul className="capability-tags" aria-label="Capabilities">{item.capabilities.map(c => <li key={c}>{c}</li>)}</ul>
        {refs.length === 0 && <footer><BenchmarkBadge score={item.benchmark} version={item.version}/></footer>}
        {refs.map(ref => {
          const channel = ref.split("@")[1] || "stable";
          const pin = versionPin.test(channel) ? channel : "";
          return <footer key={ref}>
            <BenchmarkBadge score={item.benchmark} version={pin ? Number(pin.slice(1)) : item.version}/>
            <select aria-label={"Version for " + (multiple ? ref : id)} value={channel}
              onChange={e => onChange(handoffs.map(existing => existing === ref ? id + "@" + e.target.value : existing))}>
              <option value="stable" disabled={channel !== "stable" && channels.has("stable")}>Stable · {current}</option>
              <option value={current} disabled={channel !== current && channels.has(current)}>Pin {current}</option>
              {pin && pin !== current && <option value={pin}>Pin {pin}</option>}
            </select>
            {multiple && <button type="button" className="text-btn" aria-label={"Remove " + ref} onClick={() => remove(ref)}>Remove</button>}
          </footer>;
        })}
        {refs.length > 0 && (!channels.has("stable") || !channels.has(current)) && <div>
          <button type="button" className="text-btn" onClick={() => onChange([...handoffs, channels.has("stable") ? id + "@" + current : id])}>
            {channels.has("stable") ? "Add pin " + current : "Add stable release"}
          </button>
        </div>}
      </article>;
    })}
    {items && selected.filter(ref => !items.some(item => item.agent_id === ref.split("@")[0])).map(ref =>
      <div className="specialist-missing" key={ref}><span><code>{ref}</code> is unavailable</span>
        <button type="button" className="text-btn" aria-label={"Remove " + ref} onClick={() => remove(ref)}>Remove</button></div>)}
    <p role="status">{selected.length} mounted · Changes apply when you save.</p>
  </section>;
}
