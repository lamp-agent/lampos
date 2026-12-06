import { isTerminal, type Run } from "./gateway";

interface Usage {
  input_tokens: number; cached_tokens: number; output_tokens: number;
  tool_calls: number; verifier_calls: number; unpriced_calls: number;
  child_runs: number; cost_micros: number;
}

export interface TraceNode {
  run_id: string; parent_run_id?: string; session_id: string; agent_id: string;
  agent_version: number; status: Run["status"]; delegation_kind: string;
  allocated_token_budget: number; offloaded_artifact_bytes: number;
  returned_summary_chars: number; bot_hop_count: number;
  barrier_wait_ms?: number; fastest_member_ms?: number; slowest_straggler_ms?: number;
  straggler_agent_id?: string; self_usage: Usage; subtree_usage: Usage;
}
export interface TraceTree { root_run_id: string; nodes: TraceNode[] }
export interface TraceTarget { run_id: string; session_id: string; agent_id?: string }
export interface TraceRow { node: TraceNode; depth: number; offset: number }

function count(n: number) { return Number.isSafeInteger(n) && n >= 0; }
function id(value: unknown) { return typeof value === "string" && value.length > 0; }

function valid(u: Usage) {
  return u && [u.input_tokens, u.cached_tokens, u.output_tokens, u.input_tokens + u.output_tokens,
    u.tool_calls, u.verifier_calls, u.unpriced_calls, u.child_runs, u.cost_micros].every(count) &&
    u.cached_tokens <= u.input_tokens;
}

// A subtree occupies a contiguous range in preorder. Each self cost advances
// the offset exactly once, including when an ancestor has a zero self cost.
export function layoutTrace(tree: TraceTree, target: TraceTarget) {
  if (tree.root_run_id !== target.run_id || !Array.isArray(tree.nodes) || !tree.nodes.length || tree.nodes.length > 1024)
    throw new Error("Invalid trace root");
  const nodes = new Map<string, TraceNode>();
  const children = new Map<string, TraceNode[]>();
  for (const node of tree.nodes) {
    if (!id(node.run_id) || !id(node.session_id) || !id(node.agent_id) || !id(node.status) ||
        (node.parent_run_id != null && !id(node.parent_run_id)) ||
        typeof node.delegation_kind !== "string" || (node.straggler_agent_id != null && !id(node.straggler_agent_id)) ||
        ![node.agent_version, node.allocated_token_budget, node.offloaded_artifact_bytes,
          node.returned_summary_chars, node.bot_hop_count, node.barrier_wait_ms ?? 0,
          node.fastest_member_ms ?? 0, node.slowest_straggler_ms ?? 0].every(count) ||
        !valid(node.self_usage) || !valid(node.subtree_usage) || nodes.has(node.run_id)) throw new Error("Invalid trace node");
    nodes.set(node.run_id, node);
    if (node.run_id === target.run_id) continue; // The selected root may itself have a parent outside this result.
    if (!node.parent_run_id) throw new Error("Missing trace parent");
    const siblings = children.get(node.parent_run_id) || [];
    siblings.push(node);
    children.set(node.parent_run_id, siblings);
  }
  const root = nodes.get(target.run_id);
  if (!root || root.session_id !== target.session_id || (target.agent_id && root.agent_id !== target.agent_id) ||
      (root.parent_run_id && nodes.has(root.parent_run_id))) throw new Error("Mismatched trace scope");
  const rows: TraceRow[] = [];
  const stack = [{ node: root, depth: 0 }];
  let offset = 0;
  while (stack.length) {
    const { node, depth } = stack.pop()!;
    const descendants = children.get(node.run_id) || [];
    const subtotal = descendants.reduce((n, child) => n + child.subtree_usage.cost_micros, node.self_usage.cost_micros);
    if (subtotal !== node.subtree_usage.cost_micros) throw new Error("Inconsistent trace cost");
    rows.push({ node, depth, offset });
    offset += node.self_usage.cost_micros;
    for (let i = descendants.length - 1; i >= 0; i--) stack.push({ node: descendants[i], depth: depth + 1 });
  }
  if (rows.length !== nodes.size) throw new Error("Disconnected trace");
  return { rows, total: root.subtree_usage, live: rows.some(({ node }) => !isTerminal(node.status)) };
}
