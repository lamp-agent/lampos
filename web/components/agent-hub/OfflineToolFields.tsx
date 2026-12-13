import { useRef } from "react";
import { CirclePlus, Trash2 } from "lucide-react";
import { byteLength } from "./followups";
import { argumentBytes, maxToolCalls, resultBytes, type OfflineTool, type ToolCall } from "./offlineTools";

export function ParameterSchema({ tool }: { tool: OfflineTool }) {
  if (!tool.parameters_schema || typeof tool.parameters_schema !== "object") return null;
  return <details className="studio-schema">
    <summary>Parameters for <code>{tool.name}</code></summary>
    <pre>{JSON.stringify(tool.parameters_schema,null,2)}</pre>
  </details>;
}

function ObjectField({ label, value, limit, index, update }: {
  label: string; value: string; limit: number; index: number; update: (value: string) => void;
}) {
  const length = byteLength(value);
  return <label>{label}
    <textarea rows={3} spellCheck={false} autoCorrect="off" autoCapitalize="off" aria-label={label+" "+(index+1)}
      aria-invalid={length > limit} value={value} onChange={e => update(e.target.value)}/>
    <small>{length.toLocaleString("en-US")} / {limit.toLocaleString("en-US")} bytes · JSON object</small>
  </label>;
}

export function OfflineToolFields({ tools, rows, turns, update, expectNone, setExpectNone }: {
  tools: OfflineTool[]; rows: ToolCall[]; turns: number; update: (next: ToolCall[]) => void;
  expectNone: boolean; setExpectNone: (checked: boolean) => void;
}) {
  const group = useRef<HTMLDivElement>(null);
  const add = useRef<HTMLButtonElement>(null);
  if (!tools.length && !rows.length && !expectNone) return <details className="studio-schema">
    <summary>Test business tools offline</summary>
    <p>Publish a business tool in this agent’s <code>remote_tools</code> through the Agent API. Then reopen Quality Studio to simulate calls or check that the agent avoids them.</p>
  </details>;
  function change(next: ToolCall[], index: number) {
    update(next);
    requestAnimationFrame(() => (group.current?.querySelectorAll<HTMLSelectElement>("[data-tool]")[index] ?? add.current)?.focus());
  }
  function patch(index: number, part: Partial<ToolCall>) {
    update(rows.map((row,i) => index === i ? { ...row, ...part } : row));
  }
  return <div className="studio-offline" role="group" aria-label="Offline business tools" ref={group}>
    <div className="studio-line"><strong>Offline business tools</strong>{!expectNone && <small>{rows.length} / {maxToolCalls} calls</small>}</div>
    <label className="studio-check"><input type="checkbox" checked={expectNone} disabled={!!rows.length}
      onChange={e => setExpectNone(e.target.checked)}/> Expect no tool calls</label>
    {expectNone ? <>
      <p>The runtime profile must allow every published business tool. Any proposed call on any turn fails the tool check. No request reaches the business service.</p>
      <p lang="zh-CN">运行配置须允许全部已发布的业务工具，缺少任何一项都会报错。任一轮提出调用工具，工具检查即失败。评测不会请求业务服务。</p>
      {!tools.length && <p className="error">Publish a business tool or clear the no-call check.</p>}
    </> : <>
      <p>Only matching calls return your simulated results. Calls in a turn can arrive in any order unless you set stages. No request reaches the business service.</p>
      {!!rows.length && <details className="studio-schema">
        <summary>How call stages work · <span lang="zh-CN">调用阶段</span></summary>
        <p>Within each turn, leave all stages unset or number every call from 1 without gaps. Calls in the same stage can run together. The next stage must start in a new model step after all earlier calls succeed.</p>
        <p lang="zh-CN">每轮可以不限制顺序，也可以为全部调用设置阶段，从 1 开始依次排列。同阶段可并行，前面所有调用成功后，模型才能在新一步发起下一阶段的调用。</p>
      </details>}
    </>}
    {rows.map((row,i) => {
      const tool = tools.find(t => t.name === row.name);
      return <div key={i} role="group" aria-label={"Tool call "+(i+1)} className="studio-call">
        <div className="studio-line"><strong>Call {i+1}</strong>
          <button type="button" className="text-btn" aria-label={"Remove tool call "+(i+1)}
            onClick={() => change(rows.filter((_,j) => i !== j),Math.min(i,rows.length-2))}>
            <Trash2 size={14}/> Remove
          </button>
        </div>
        <div className="studio-line">
          <label>Business tool<select data-tool="" aria-label={"Business tool "+(i+1)} value={row.name}
            aria-invalid={!tool} onChange={e => patch(i,{name:e.target.value})}>
            {!tool && <option disabled value={row.name}>{row.name} · Unavailable</option>}
            {tools.map(t => <option key={t.name} value={t.name}>{t.name}</option>)}
          </select></label>
          <label>Conversation turn<select aria-label={"Call turn "+(i+1)} value={row.turn} onChange={e => patch(i,{turn:Number(e.target.value)})}>
            {Array.from({length:turns},(_,n) => <option key={n} value={n+1}>{n+1} · {n ? "Follow-up "+n : "Initial prompt"}</option>)}
          </select></label>
          <label>Call stage<select aria-label={"Call stage "+(i+1)} value={row.stage ?? ""}
            onChange={e => patch(i,{stage:e.target.value ? Number(e.target.value) : undefined})}>
            <option value="">Any order</option>
            {Array.from({length:maxToolCalls},(_,n) => <option key={n} value={n+1}>Stage {n+1}</option>)}
          </select></label>
        </div>
        {tool ? <ParameterSchema tool={tool}/> : <p className="error">This tool is no longer published. Choose a replacement or remove the call.</p>}
        <div className="studio-grid">
          <ObjectField label="Expected arguments" index={i} value={row.arguments} limit={argumentBytes} update={value => patch(i,{arguments:value})}/>
          <ObjectField label="Simulated result" index={i} value={row.result} limit={resultBytes} update={value => patch(i,{result:value})}/>
        </div>
      </div>;
    })}
    {!expectNone && <div className="studio-example">
      <button type="button" className="secondary" ref={add} disabled={!tools.length || rows.length >= maxToolCalls}
        onClick={() => change([...rows,{turn:turns,name:tools[0].name,arguments:"{}",result:"{}"}],rows.length)}>
        <CirclePlus size={14}/> Add tool call
      </button>
      <small>Saved in turn order. Use synthetic data and leave out credentials.</small>
    </div>}
  </div>;
}
