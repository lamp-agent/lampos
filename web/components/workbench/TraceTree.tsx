import { useEffect, useId, useRef, useState } from "react";
import { createPortal } from "react-dom";
import { api, GatewayError, type Run } from "../../lib/gateway";
import { layoutTrace, type TraceNode, type TraceRow, type TraceTarget, type TraceTree } from "../../lib/trace-tree";
import { Icon } from "./Symbol";

const numbers = new Intl.NumberFormat("zh-CN");
const dollars = new Intl.NumberFormat("en-US", { style: "currency", currency: "USD", maximumFractionDigits: 6 });
const cost = (micros: number) => dollars.format(micros / 1_000_000);
const delegation = new Map([["spawn_swarm", "并行分派"], ["spawn_subagent", "子任务"], ["handoff", "交接"]]);
const statuses: Record<Run["status"], string> = {
  QUEUED: "排队中", RUNNING: "运行中", WAITING_REMOTE_JOB: "等待远程作业", WAITING_TIMER: "等待计时器",
  WAITING_SUBAGENTS: "等待子任务", WAITING_APPROVAL: "等待审批", WAITING_USER_INPUT: "等待输入",
  COMPLETED: "已完成", COMPLETED_SUPPRESSED: "已静默完成", FAILED: "失败", CANCELED: "已取消",
  QUARANTINED_POISON_PILL: "已隔离",
};

function Breakdown({ node }: { node: TraceNode }) {
  const self = node.self_usage, all = node.subtree_usage;
  const metrics: [string, number, number][] = [
    ["输入", self.input_tokens, all.input_tokens], ["其中缓存", self.cached_tokens, all.cached_tokens],
    ["输出", self.output_tokens, all.output_tokens], ["工具调用", self.tool_calls, all.tool_calls],
    ["验证调用", self.verifier_calls, all.verifier_calls], ["子任务", self.child_runs, all.child_runs],
    ["未定价调用", self.unpriced_calls, all.unpriced_calls],
  ];
  return <div className="trace-breakdown">
    <table aria-label="用量明细"><thead><tr><th>用量</th><th>自身</th><th>含子任务</th></tr></thead>
      <tbody>{metrics.map(([label, own, total]) => <tr key={label}><th scope="row">{label}</th>
        <td>{numbers.format(own)}</td><td>{numbers.format(total)}</td></tr>)}</tbody></table>
    <dl>
      <dt>运行 ID</dt><dd>{node.run_id}</dd>
      {node.parent_run_id && <><dt>父任务 ID</dt><dd>{node.parent_run_id}</dd></>}
      <dt>分派方式</dt><dd>{delegation.get(node.delegation_kind) || node.delegation_kind || "直接运行"}</dd>
      {node.allocated_token_budget > 0 && <><dt>Token 预算</dt><dd>{numbers.format(node.allocated_token_budget)}</dd></>}
      {node.bot_hop_count > 0 && <><dt>转发跳数</dt><dd>{node.bot_hop_count}</dd></>}
      <dt>转存文件</dt><dd>{numbers.format(node.offloaded_artifact_bytes)} 字节</dd>
      <dt>返回摘要</dt><dd>{numbers.format(node.returned_summary_chars)} 字符</dd>
      {node.barrier_wait_ms != null && <><dt>汇合等待</dt><dd>{numbers.format(node.barrier_wait_ms)} 毫秒</dd></>}
      {node.fastest_member_ms != null && <><dt>最快成员</dt><dd>{numbers.format(node.fastest_member_ms)} 毫秒</dd></>}
      {node.slowest_straggler_ms != null && <><dt>最慢成员</dt><dd>{node.straggler_agent_id} · {numbers.format(node.slowest_straggler_ms)} 毫秒</dd></>}
    </dl>
  </div>;
}

function NodeRow({ row, total }: { row: TraceRow; total: number }) {
  const [expanded, setExpanded] = useState(false);
  const { node, depth, offset } = row;
  const own = node.self_usage.cost_micros, subtree = node.subtree_usage.cost_micros;
  const percent = (value: number) => (total ? 100 * value / total : 0) + "%";
  return <details className="trace-node" onToggle={event => setExpanded(event.currentTarget.open)}>
    <summary className="trace-grid">
      <span className="trace-name" style={{ paddingInlineStart: Math.min(depth, 5) * 12 }}>
        {depth > 0 && <span className="trace-branch" aria-hidden="true"/>}
        <Icon name="chevron" size={15}/>
        <span><bdi>{node.agent_id}</bdi> <small>v{node.agent_version}</small>
          <span className="trace-state" data-status={node.status}>
            {depth > 0 && "第 " + (depth + 1) + " 层 · "}{Object.hasOwn(statuses, node.status) ? statuses[node.status] : node.status}
            {node.subtree_usage.unpriced_calls > 0 && " · 含未定价调用"}
          </span>
        </span>
      </span>
      <span className="trace-bar" aria-hidden="true">
        {subtree > 0 && <span style={{ left: percent(offset), width: percent(subtree) }}/>}
        {own > 0 && <span className="trace-own" style={{ left: percent(offset), width: percent(own) }}/>}
      </span>
      <span className="trace-amount"><small>自身</small>{cost(own)}</span>
      <strong className="trace-amount"><small>含子任务</small>{cost(subtree)}</strong>
    </summary>
    {expanded && <Breakdown node={node}/>}
  </details>;
}

function Waterfall({ trace }: { trace: ReturnType<typeof layoutTrace> }) {
  const { rows, total } = trace;
  return <div className="trace-body">
    <dl className="trace-totals">
      <div><dt>{total.unpriced_calls ? "已知成本" : "总成本"} · USD</dt><dd>{cost(total.cost_micros)}</dd></div>
      <div><dt>输入和输出 Token</dt><dd>{numbers.format(total.input_tokens + total.output_tokens)}</dd></div>
      <div><dt>工具调用</dt><dd>{numbers.format(total.tool_calls)}</dd></div>
      <div><dt>验证调用</dt><dd>{numbers.format(total.verifier_calls)}</dd></div>
    </dl>
    {total.unpriced_calls > 0 && <p className="trace-note">还有 {numbers.format(total.unpriced_calls)} 次调用未定价，未计入图中金额。</p>}
    <div className="trace-legend"><h3>成本瀑布图</h3><span>自身</span><span>子任务</span></div>
    <div className="trace-grid trace-columns" aria-hidden="true">
      <span>执行节点 · {rows.length}</span><span>占已知总成本的比例</span><span>自身</span><span>含子任务</span>
    </div>
    {rows.map(row => <NodeRow key={row.node.run_id} row={row} total={total.cost_micros}/>)}
  </div>;
}

export function TraceDialog({ target, close }: { target: TraceTarget; close: () => void }) {
  const title = useId();
  const dialog = useRef<HTMLDialogElement>(null);
  const [trace, setTrace] = useState<ReturnType<typeof layoutTrace>>();
  const [error, setError] = useState("");
  const [busy, setBusy] = useState(false);
  const [revision, refresh] = useState(0);
  const { run_id, session_id, agent_id } = target;
  useEffect(() => {
    const modal = dialog.current!;
    modal.showModal();
    return () => modal.close();
  }, []);
  useEffect(() => {
    const controller = new AbortController();
    let timer: ReturnType<typeof setTimeout>, pending = false, live = true;
    async function load() {
      clearTimeout(timer);
      if (!live || pending || document.hidden) return;
      pending = true;
      setBusy(true);
      setError("");
      try {
        const data = await api<TraceTree>("/runs/" + encodeURIComponent(run_id) + "/trace-tree", {
          signal: AbortSignal.any([controller.signal, AbortSignal.timeout(15000)]), redirect: "error",
        });
        if (controller.signal.aborted) return;
        const next = layoutTrace(data, { run_id, session_id, agent_id });
        setTrace(next);
        live = next.live;
        if (live && !document.hidden) timer = setTimeout(load, 4000);
      } catch (e) {
        if (controller.signal.aborted) return;
        live = false;
        setTrace(undefined);
        setError(e instanceof GatewayError && [401, 403, 404].includes(e.status)
          ? "此任务不存在或你已无权查看。" : "无法加载执行树，请稍后刷新。");
      } finally {
        pending = false;
        if (!controller.signal.aborted) setBusy(false);
      }
    }
    document.addEventListener("visibilitychange", load);
    void load();
    return () => {
      controller.abort();
      clearTimeout(timer);
      document.removeEventListener("visibilitychange", load);
    };
  }, [run_id, session_id, agent_id, revision]);

  return createPortal(<dialog ref={dialog} className="trace-dialog" lang="zh-CN" aria-labelledby={title}
    onClose={e => { if (!e.currentTarget.open) close(); }}>
    <header>
      <div><h2 id={title}>多智能体执行树</h2>
        <small>{trace && (trace.live ? "每 4 秒自动刷新" : "全部运行已结束")}</small></div>
      <button type="button" className="secondary" disabled={busy} onClick={() => refresh(n => n + 1)}>刷新</button>
      <button type="button" className="icon-btn" aria-label="关闭执行树" onClick={() => dialog.current?.close()}><Icon name="close"/></button>
    </header>
    {error && <p role="alert">{error}</p>}
    {trace ? <Waterfall trace={trace}/> : !error && <p role="status">正在加载执行树…</p>}
  </dialog>, document.body);
}

export function TraceButton({ open }: { open: () => void }) {
  return <button type="button" className="text-btn" aria-haspopup="dialog" onClick={open}>
    <Icon name="stack" size={15}/>执行树与成本</button>;
}
