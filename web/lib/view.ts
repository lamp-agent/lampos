import { recoveryMode, type Plan, type PortPreview, type StreamEvent, type Swarm } from "./gateway";
import { canvasID } from "./canvas";

export type Block =
  | { type: "text" | "summary"; text: string }
  | { type: "tool"; id: string; name: string; status: string }
  | { type: "slot"; id: string; kind: string; component?: string; props?: Record<string, unknown> };

export interface ResponseStep { step: number; blocks: Block[] }
export interface AssistantTurn {
  id: string;
  recovery?: { interaction: string; call: string; decision?: "REJECT" | "APPROVE" | "MODIFY_AND_APPROVE" };
  eventId?: string;
  steps: ResponseStep[];
  finished?: boolean;
  expiredSteers?: { id: string; text: string }[];
  checkpoints?: { id: string; files: number; added: number; deleted: number }[];
  plan?: Plan;
  swarms?: Swarm[];
  previews?: PortPreview[];
}

export type Transcript = Map<string, AssistantTurn>;

export function applyView(previous: Transcript, e: StreamEvent): Transcript {
  if (!e.run_id) return previous;
  const data = e.data;
  const turn = previous.get(e.run_id) || { id: e.run_id, steps: [] };
  const number = data.step ?? turn.steps.at(-1)?.step ?? 1;
  const steps = [...turn.steps];
  const index = steps.findIndex(s => s.step === number);
  const blocks = [...(steps[index]?.blocks || [])];
  let next: AssistantTurn = { ...turn };
  switch (e.type) {
    case "ui.interaction.hitl_required":
      if (!recoveryMode(data.risk_reason) || !data.interaction_id || !data.call_id) return previous;
      return new Map(previous).set(e.run_id, { ...turn, recovery: { interaction: data.interaction_id, call: data.call_id } });
    case "ui.interaction.resolved": {
      // An approval records permission to try again. Only a run update can end the run.
      const review = turn.recovery;
      if (!review || review.decision || data.interaction_id !== review.interaction || data.call_id !== review.call ||
          (data.decision !== "APPROVE" && data.decision !== "MODIFY_AND_APPROVE" && data.decision !== "REJECT")) return previous;
      return new Map(previous).set(e.run_id, { ...turn, recovery: { ...review, decision: data.decision } });
    }
    case "ui.canvas.created": {
      const id=data.canvas_id,revision=data.current_revision;
      if(!id || !canvasID.test(id) || typeof revision!=="number" || !Number.isSafeInteger(revision) || revision<1)return previous;
      if(steps.some(s=>s.blocks.some(b=>b.type==="slot" && b.props?.canvas_id===id)))return previous;
      blocks.push({type:"slot",id:"canvas-"+id,kind:"canvas",component:"canvas",props:{canvas_id:id,revision,session_id:e.session_id,title:data.title,kind:data.kind}});
      break;
    }
    case "ui.workspace.checkpoint": {
      if (!data.checkpoint_id || turn.checkpoints?.some(v=>v.id===data.checkpoint_id)) return previous;
      const counts = [data.files_changed_count,data.lines_added,data.lines_deleted];
      if (counts.some(n => typeof n !== "number" || !Number.isSafeInteger(n) || n < 0)) return previous;
      const checkpoints = [...turn.checkpoints || [], {id:data.checkpoint_id,files:data.files_changed_count!,added:data.lines_added!,deleted:data.lines_deleted!}];
      return new Map(previous).set(e.run_id, {...turn,checkpoints});
    }
    case "ui.plan.updated": {
      if (!Number.isSafeInteger(data.revision) || (data.revision ?? 0) <= (turn.plan?.revision || 0) || !data.goal || !Array.isArray(data.items)) return previous;
      const plan = { revision: data.revision!, goal: data.goal, items: [...data.items].sort((a, b) => a.position - b.position) };
      return new Map(previous).set(e.run_id, { ...turn, plan });
    }
    case "ui.swarm.updated": {
      if (!data.swarm_group_id || !data.status || !data.join_policy || !Array.isArray(data.members)) return previous;
      const swarm: Swarm = { swarm_group_id: data.swarm_group_id, status: data.status, join_policy: data.join_policy,
        quorum_count: data.quorum_count, timeout_at: data.timeout_at, members: data.members };
      const swarms = [...(turn.swarms || [])];
      const index = swarms.findIndex(s => s.swarm_group_id === swarm.swarm_group_id);
      if (index < 0) swarms.push(swarm); else swarms[index] = swarm;
      return new Map(previous).set(e.run_id, { ...turn, swarms });
    }
    case "ui.preview.ready": {
      if (!data.preview_id || !/^[1-9][0-9]{0,19}$/.test(data.preview_id) || !Number.isInteger(data.port) || data.port! < 1 || data.port! > 65535) return previous;
      if (turn.previews?.some(p => p.preview_id === data.preview_id)) return previous;
      const preview = { preview_id: data.preview_id, port: data.port!, label: data.label, visibility: data.visibility };
      return new Map(previous).set(e.run_id, { ...turn, previews: [...(turn.previews || []), preview] });
    }
    case "ui.text.delta":
    case "ui.thinking.delta": {
      if (!data.text) return previous;
      const type = e.type === "ui.text.delta" ? "text" : "summary";
      const last = blocks.at(-1);
      if (last?.type === type) blocks[blocks.length - 1] = { type, text: last.text + data.text };
      else blocks.push({ type, text: data.text });
      break;
    }
    case "ui.slot.skeleton":
      if (!data.slot_id || blocks.some(b => b.type === "slot" && b.id === data.slot_id)) return previous;
      blocks.push({ type: "slot", id: data.slot_id, kind: data.kind || "card" });
      break;
    case "ui.slot.degraded":
    case "ui.slot.ready": {
      const step = steps.findIndex(s => s.blocks.some(b => b.type === "slot" && b.id === data.slot_id));
      if (step < 0) return previous;
      steps[step] = { ...steps[step], blocks: steps[step].blocks.map(b =>
        b.type === "slot" && b.id === data.slot_id ? { ...b, component: data.component_type, props: data.props } : b) };
      if(data.component_type==="canvas" && typeof data.props?.canvas_id==="string") {
        const generated="canvas-"+data.props.canvas_id;
        return new Map(previous).set(e.run_id,{...next,steps:steps.map(s=>({...s,blocks:s.blocks.filter(b=>b.type!=="slot" || b.id!==generated || b.id===data.slot_id)}))});
      }
      return new Map(previous).set(e.run_id, { ...next, steps });
    }
    case "ui.tool.proposed":
    case "ui.tool.started":
    case "ui.tool.completed": {
      if (!data.call_id) return previous;
      const existing = blocks.findIndex(b => b.type === "tool" && b.id === data.call_id);
      const prior = blocks[existing];
      const outcomes: Record<string, string> = { REJECTED: "Rejected", ANSWERED: "Answered", ERROR: "Failed", DEFERRED_FOR_SKILL_GUIDANCE: "Deferred" };
      const tool: Block = { type: "tool", id: data.call_id, name: data.tool_name || (prior?.type === "tool" ? prior.name : "Tool"),
        status: e.type === "ui.tool.completed" ? outcomes[data.result?.status || ""] || "Finished" : e.type === "ui.tool.started" ? "Running" : "Requested" };
      if (existing === -1) blocks.push(tool); else blocks[existing] = tool;
      break;
    }
    case "ui.run.completed":
      next = { ...next, finished: true, eventId: data.event_id };
      break;
    case "ui.steer.expired":
      if (!data.id || turn.expiredSteers?.some(s => s.id === data.id)) return previous;
      return new Map(previous).set(e.run_id, { ...next, expiredSteers: [...(turn.expiredSteers || []), { id: data.id, text: data.text || "Attachment" }] });
    case "ui.run.status":
      if (!["FAILED", "CANCELED", "QUARANTINED_POISON_PILL"].includes(data.status || "")) return previous;
      // Fall through to discard only the uncommitted generation.
    case "ui.run.resuming":
    case "ui.run.canceled":
    case "ui.run.failed":
    case "ui.run.quarantined": {
      const committed = turn.finished && turn.eventId ? steps : steps.filter(s => s.blocks.some(b => b.type === "tool"));
      return new Map(previous).set(e.run_id, { ...next, steps: committed, finished: e.type !== "ui.run.resuming" });
    }
    case "ui.model.started":
      // A second generation of the same step replaces its interrupted draft.
      if (index >= 0) steps[index] = { step: number, blocks: [] };
      return new Map(previous).set(e.run_id, { ...next, steps });
    default: return previous;
  }
  if (blocks.length) {
    const step = { step: number, blocks };
    if (index < 0) steps.push(step); else steps[index] = step;
  }
  return new Map(previous).set(e.run_id, { ...next, steps });
}

