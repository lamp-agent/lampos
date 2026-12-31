"""Two Python SDK builds take turns admitting and completing an approved edit."""
import importlib.util
import sys
from contextlib import closing
from pathlib import Path
from unittest import TestCase


def load_sdk(name, package):
    # Separate package names keep all relative imports on the intended source.
    spec = importlib.util.spec_from_file_location(name, Path(package) / "lampos_sdk" / "__init__.py")
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    if not mod.LamposClient.__module__.startswith(name + "."):
        raise AssertionError(f"{name} loaded a different client")
    return mod


def handoff(first, second, url, direction):
    check = TestCase()
    handle = "sdk-python-" + direction
    source = first.LamposClient(url, timeout=10)
    source.login_passwordless(handle=handle)
    owner = source.me()
    check.assertTrue(owner["user"]["id"] and owner["user"]["tenant_id"])
    sid = owner["primary_session"]["id"]
    receipt = source.send_message(sid, "approval", idempotency_key=handle)
    run = receipt["run_id"]
    with closing(source.stream_run(receipt)) as events:
        paused = next(e for e in events if e.event == "agent.interaction.hitl_required")
    check.assertTrue(paused.id)

    target = second.LamposClient(url, timeout=10)
    target.login_passwordless(handle=handle)
    viewer = target.me()
    check.assertEqual(viewer["user"]["id"], owner["user"]["id"])
    check.assertEqual(viewer["user"]["tenant_id"], owner["user"]["tenant_id"])
    check.assertEqual(viewer["primary_session"]["id"], sid)
    replay = target.send_message(sid, "approval", idempotency_key=handle)
    check.assertEqual((replay["run_id"], replay["session_id"]), (run, sid))
    with check.assertRaises(second.LamposError) as conflict:
        target.send_message(sid, "different", idempotency_key=handle)
    check.assertEqual(conflict.exception.status, 409)

    waiting = target.get_run(run)
    check.assertEqual(waiting["status"], "WAITING_APPROVAL")
    prompt = waiting["interaction"]
    for field in ("interaction_id", "call_id"):
        check.assertTrue(prompt[field])
        check.assertEqual(prompt[field], paused.data[field])
    check.assertIn("MODIFY_AND_APPROVE", prompt["allowed_decisions"])
    args = {"title": "Reviewed", "kind": "markdown", "content": "Approved " + handle}

    def approve(client):
        return client.approve_hitl(run, prompt["interaction_id"], "MODIFY_AND_APPROVE",
                                   call_id=prompt["call_id"], modified_args=args)

    other = second.LamposClient(url, timeout=10)
    other.login_passwordless(handle=handle + "-other")
    with check.assertRaises(second.LamposError) as denied:
        approve(other)
    check.assertEqual(denied.exception.status, 404)
    approve(target)
    resumed = list(target.stream_run(receipt, last_event_id=paused.id))
    previous = paused.seq_no
    for event in resumed:
        check.assertEqual(event.run_id, run)
        check.assertGreater(event.seq_no, previous)
        previous = event.seq_no
    check.assertEqual(resumed[-1].event, "agent.run.completed")
    check.assertEqual(resumed[-1].data["text"], "Done")
    resolved, = [event.data for event in resumed if event.event == "agent.interaction.resolved"]
    check.assertEqual((resolved["interaction_id"], resolved["call_id"], resolved["decision"]),
                      (prompt["interaction_id"], prompt["call_id"], "MODIFY_AND_APPROVE"))
    canvas, = [event.data for event in resumed if event.event == "agent.canvas.created"]
    check.assertEqual((canvas["session_id"], canvas["title"], canvas["current_revision"]), (sid, args["title"], 1))

    # An identical late decision is safe. A different one must not replace it.
    approve(source)
    with check.assertRaises(first.LamposError) as stale:
        source.approve_hitl(run, prompt["interaction_id"], "REJECT", call_id=prompt["call_id"])
    check.assertEqual(stale.exception.status, 409)
    check.assertEqual(source.get_run(run)["status"], "COMPLETED")
    history = source.get_session_events(sid)
    check.assertEqual([(e["role"], e["text"]) for e in history if e["modality"] == "TEXT"],
                      [("user", "approval"), ("assistant", "Done")])
    check.assertEqual(sum(e["role"] == "tool" for e in history), 1)

    # Admission validates the selected line against the committed revision.
    selection = {"canvas_id": canvas["canvas_id"], "base_revision": 1, "start_line": 1, "end_line": 1}
    with check.assertRaises(first.LamposError) as original:
        source.send_message(sid, "check", canvas_selection={**selection, "selected_text": "Before editing"})
    check.assertEqual(original.exception.status, 400)
    follow = source.send_message(sid, "check", canvas_selection={**selection, "selected_text": args["content"]})
    check.assertEqual(list(source.stream_run(follow))[-1].event, "agent.run.completed")
    print("handoff", direction)


if __name__ == "__main__":
    released = load_sdk("released", sys.argv[1])
    current = load_sdk("current", sys.argv[2])
    handoff(released, current, sys.argv[3], "upgrade")
    handoff(current, released, sys.argv[3], "rollback")
