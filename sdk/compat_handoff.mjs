// Two TypeScript SDK builds take turns admitting and completing an approved edit.
import assert from "node:assert/strict";
import { pathToFileURL } from "node:url";

const [oldEntry, newEntry, baseUrl] = process.argv.slice(2);
const released = await import(pathToFileURL(oldEntry));
const current = await import(pathToFileURL(newEntry));
assert.notEqual(released.LamposClient, current.LamposClient);

async function handoff(first, second, direction) {
  const signal = AbortSignal.timeout(20_000);
  const handle = "sdk-ts-" + direction;
  const source = new first.LamposClient({ baseUrl });
  await source.loginPasswordless({ handle });
  const owner = await source.me();
  assert.ok(owner.user.id && owner.user.tenant_id);
  const sid = owner.primary_session.id;
  const receipt = await source.sendMessage(sid, "approval", { idempotencyKey: handle });
  const run = receipt.run_id;
  let paused;
  for await (const event of source.streamRun(receipt, { signal })) {
    if (event.event === "agent.interaction.hitl_required") {
      paused = event;
      break;
    }
  }
  assert.ok(paused?.id);

  const target = new second.LamposClient({ baseUrl });
  await target.loginPasswordless({ handle });
  const viewer = await target.me();
  assert.equal(viewer.user.id, owner.user.id);
  assert.equal(viewer.user.tenant_id, owner.user.tenant_id);
  assert.equal(viewer.primary_session.id, sid);
  const replay = await target.sendMessage(sid, "approval", { idempotencyKey: handle });
  assert.equal(replay.run_id, run);
  assert.equal(replay.session_id, sid);
  await assert.rejects(target.sendMessage(sid, "different", { idempotencyKey: handle }), { status: 409 });

  const waiting = await target.getRun(run);
  assert.equal(waiting.status, "WAITING_APPROVAL");
  const prompt = waiting.interaction;
  for (const field of ["interaction_id", "call_id"]) {
    assert.ok(prompt[field]);
    assert.equal(prompt[field], paused.data[field]);
  }
  assert.ok(prompt.allowed_decisions.includes("MODIFY_AND_APPROVE"));
  const args = { title: "Reviewed", kind: "markdown", content: "Approved " + handle };
  const approve = client => client.approveHitl(run, prompt.interaction_id, "MODIFY_AND_APPROVE", {
    callId: prompt.call_id, modifiedArgs: args,
  });
  const other = new second.LamposClient({ baseUrl });
  await other.loginPasswordless({ handle: handle + "-other" });
  await assert.rejects(approve(other), { status: 404 });
  await approve(target);
  const resumed = [];
  let previous = paused.seq_no;
  for await (const event of target.streamRun(receipt, { lastEventId: paused.id, signal })) {
    assert.equal(event.run_id, run);
    assert.ok(event.seq_no > previous);
    previous = event.seq_no;
    resumed.push(event);
  }
  assert.equal(resumed.at(-1).event, "agent.run.completed");
  assert.equal(resumed.at(-1).data.text, "Done");
  const resolved = resumed.filter(event => event.event === "agent.interaction.resolved");
  assert.equal(resolved.length, 1);
  const decision = resolved[0].data;
  assert.equal(decision.interaction_id, prompt.interaction_id);
  assert.equal(decision.call_id, prompt.call_id);
  assert.equal(decision.decision, "MODIFY_AND_APPROVE");
  const created = resumed.filter(event => event.event === "agent.canvas.created");
  assert.equal(created.length, 1);
  const canvas = created[0].data;
  assert.equal(canvas.session_id, sid);
  assert.equal(canvas.title, args.title);
  assert.equal(canvas.current_revision, 1);

  // Replaying the same decision succeeds. Replacing it would change the outcome.
  await approve(source);
  await assert.rejects(source.approveHitl(run, prompt.interaction_id, "REJECT", { callId: prompt.call_id }), { status: 409 });
  assert.equal((await source.getRun(run)).status, "COMPLETED");
  const history = await source.getSessionEvents(sid);
  assert.deepEqual(history.filter(e => e.modality === "TEXT").map(e => [e.role, e.text]),
    [["user", "approval"], ["assistant", "Done"]]);
  assert.equal(history.filter(e => e.role === "tool").length, 1);

  // Validate the content independently of the creation event.
  const select = text => source.sendMessage(sid, "check", { canvasSelection: {
    canvas_id: canvas.canvas_id, base_revision: 1, start_line: 1, end_line: 1, selected_text: text,
  } });
  await assert.rejects(select("Before editing"), { status: 400 });
  const follow = await select(args.content);
  let last;
  for await (const event of source.streamRun(follow, { signal })) last = event;
  assert.equal(last?.event, "agent.run.completed");
  console.log("handoff", direction);
}

await handoff(released, current, "upgrade");
await handoff(current, released, "rollback");
