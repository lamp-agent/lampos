import { api, jsonBody, type HistoryEvent, type Me, type Session } from "../../lib/gateway";
import { matchesAnswer, matchesSource, matchesTarget, readOnlyMount, sameTask, validReceipt, verifiedRoom,
  type CallReceipt, type CallReview, type CallTask, type ViewedRoom } from "../../lib/call-handoff";
import type { EdgeDevice, EdgeTarget } from "../../lib/edge";

export type Source = { me: Me; source: Session; event: HistoryEvent };
export type Mount = NonNullable<ReturnType<typeof readOnlyMount>>;

export async function verifyRoom(me: Me, target: Pick<Session, "id" | "agent_id">, signal: AbortSignal) {
  const room = await api<ViewedRoom>("/sessions/" + encodeURIComponent(target.id), { signal, redirect: "error" });
  if (!verifiedRoom(me, room, target.id) || room.agent_id !== target.agent_id) throw Error("Session changed.");
  return room;
}

export async function currentMount(id: string, signal: AbortSignal) {
  const options = { signal, redirect: "error" } as const;
  const target = await api<EdgeTarget>("/sessions/" + encodeURIComponent(id) + "/edge-mount", options);
  if (!target.target_edge_device_id || !target.target_mount_id) return;
  const { items } = await api<{ items: EdgeDevice[] | null }>("/edge/devices", options);
  return readOnlyMount(target, items || []);
}

async function checkRead(draft: CallTask, signal: AbortSignal) {
  if (!draft.edge_read) return;
  const bound = await currentMount(draft.session_id, signal);
  if (!bound || bound.device_id !== draft.edge_read.device_id || bound.mount_id !== draft.edge_read.mount_id) {
    throw Error("Workspace changed.");
  }
}

export async function previewTask({ source, event }: Source, room: Session, draft: CallTask, signal: AbortSignal) {
  await checkRead(draft, signal);
  const proof = await api<CallReview>("/call-handoffs/preview", { ...jsonBody(draft), signal, redirect: "error" });
  if (!matchesSource(proof, source, event) || !matchesTarget(proof, room) || !sameTask(proof, draft) ||
      proof.agent_version !== room.agent_version || "run_id" in proof || "confirmed_at" in proof) {
    throw Error("Review changed.");
  }
  return proof;
}

export async function confirmTask({ source, event }: Source, room: Session, draft: CallTask,
  proof: CallReview, signal: AbortSignal) {
  if (!sameTask(proof, draft) || !matchesSource(proof, source, event) || !matchesTarget(proof, room)) {
    throw Error("Review changed.");
  }
  await checkRead(draft, signal);
  const row = await api<CallReceipt>("/call-handoffs/confirm", {
    ...jsonBody({ ...draft, expected_action_hash: proof.action_hash }), signal, redirect: "error",
  });
  if (!validReceipt(row) || !sameTask(row, draft) || !matchesSource(row, source, event) ||
      !matchesTarget(row, room) || row.agent_version !== proof.agent_version || row.action_hash !== proof.action_hash) {
    throw Error("Confirmation unavailable.");
  }
  return row;
}

export async function readTask({ source, event, me }: Source, id: string, current: CallReceipt | undefined,
  locate: boolean, signal: AbortSignal) {
  const options = { signal, redirect: "error" } as const;
  const row = await api<CallReceipt>("/runs/" + encodeURIComponent(id) + "/call-handoff", options);
  if (row.run_id !== id || !validReceipt(row) || !matchesSource(row, source, event) ||
      (current && (current.action_hash !== row.action_hash || !sameTask(current, row) ||
        current.agent_id !== row.agent_id || current.agent_version !== row.agent_version))) {
    throw Error("Receipt changed.");
  }
  const room = await verifyRoom(me, { id: row.session_id, agent_id: row.agent_id }, signal);
  if (!matchesTarget(row, room)) throw Error("Target changed.");
  if (locate && row.status === "COMPLETED") {
    const path = "/sessions/" + encodeURIComponent(room.id) + "/events?after_seq=" + (row.result_seq_no! - 1) + "&limit=1";
    const events = await api<HistoryEvent[]>(path, options);
    if (events.length !== 1 || !matchesAnswer(row, events[0])) throw Error("Answer unavailable.");
  }
  return { row, room };
}
