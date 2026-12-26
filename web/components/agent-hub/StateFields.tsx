import { CirclePlus, Trash2 } from "lucide-react";
import { cancellationRule, readStateDraft, type StateCheck } from "./businessState";
import type { ToolCall } from "./offlineTools";

export function ExpectedState({ check }: { check: StateCheck }) {
  return <section className="studio-reply-evidence" aria-label="Expected business outcome">
    <strong>Simulated outcome · <span lang="zh-CN">模拟业务结果</span></strong>
    <dl className="studio-field-rules">
      {Object.entries(check.initial).map(([key,value]) => <div key={key}>
        <dt>{key}</dt><dd>{value} → {check.expected[key]}</dd>
      </div>)}
    </dl>
    <small>Expected effects · {Object.entries(check.expected_effects).map(([name,n]) => name+" × "+n).join(", ") || "None"}</small>
    <details className="studio-schema">
      <summary>Rules for each call</summary>
      <pre>{JSON.stringify(check.transitions,null,2)}</pre>
    </details>
  </section>;
}

export function StateFields({ calls, value, update }: {
  calls: ToolCall[]; value?: string; update: (text?: string) => void;
}) {
  const first = calls.findIndex(call => call.stage === 1);
  if (value === undefined) {
    if (first < 0) return <small>Select Stage 1 on a tool call to check the simulated business outcome.</small>;
    const cancel = calls.findIndex(call => call.name === "cancel_order");
    const release = calls.findIndex(call => call.name === "release_stock");
    const index = cancel < 0 ? first : cancel;
    const example = cancellationRule(index+1,cancel !== -1 && release !== -1 ? release+1 : undefined);
    return <div className="studio-example">
      <button type="button" className="secondary" onClick={() => update(JSON.stringify(example,null,2))}>
        <CirclePlus size={14}/> Add business outcome check
      </button>
      <small>Start with an editable cancellation rule for call {index+1}.</small>
    </div>;
  }
  const {check,issue} = readStateDraft(value,calls);
  return <section className="studio-offline" aria-label="Business outcome check">
    <div className="studio-line">
      <strong>Business outcome · <span lang="zh-CN">业务结果</span></strong>
      <button className="text-btn" type="button" onClick={() => update(undefined)}>
        <Trash2 size={14}/> Remove outcome check
      </button>
    </div>
    <p>Use the call numbers above for <code>fixture</code>. Calls in the same step see the same starting state.
      A failed condition or conflicting writes fail the state check. Every effect counts, including repeats.</p>
    <label>State and effects · JSON
      <textarea rows={11} className="schema-input" aria-label="State and effects" spellCheck={false}
        aria-invalid={!!issue} aria-describedby="outcome-rules" value={value} onChange={e => update(e.target.value)}/>
      <small id="outcome-rules">{issue || "Include every field in expected. Any unlisted effect must occur zero times."}</small>
    </label>
    {check && <ExpectedState check={check}/>}
    <small>Tests use simulated data. In a business canary, the app must report an outcome for each enrolled conversation run before promotion.</small>
    <small lang="zh-CN">评测使用模拟数据。使用此套件的业务灰度需由应用回传每次入组问答的结果，缺失时暂停晋升。</small>
  </section>;
}
