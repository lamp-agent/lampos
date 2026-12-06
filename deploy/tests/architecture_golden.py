"""One business turn through four actual lamp processes, PostgreSQL, Valkey and S3."""
import contextlib
from collections import Counter
import json
import os
from pathlib import Path
import queue
import re
import secrets
import subprocess
import tempfile
import threading
import urllib.parse
import urllib.request
import uuid

from phase4_recovery import (HTTP, ROOT, Model, QuietHTTP, base, call, check, cluster,
                             database, free_ports, listen, request, start, status, until)
from phase11_interaction import EntityRPC, start_app
from phase12_paas import BusinessReceiver, Orders, table_count
from phase17_canvas_media import ASSETS, GenerationAPI, observe, tool_payload


SKILL = "lamp-research-report"
TOOLS = ["plan_write", "plan_update", "load_skills", "search_tools", "web_search",
         "order_lookup", "canvas_create", "generate_media"]
BLOCKED = "search-in-skill-load-batch"
ITEM_TAIL = " Item verified."


class TracedReceiver(BusinessReceiver):
    def record_delivery(self, valid, event_id, body):
        self.server.deliveries.put((valid, event_id, body, self.headers.get("traceparent", ""),
                                    self.headers.get("tracestate"), self.headers.get("baggage")))


class SearchIndex(QuietHTTP):
    def do_GET(self):
        address = urllib.parse.urlsplit(self.path)
        args = urllib.parse.parse_qs(address.query)
        if address.path != "/search" or args.get("format") != ["json"] or len(args.get("q", [])) != 1:
            self.send_error(400)
            return
        self.server.queries.append(args["q"][0])
        data = json.dumps({"results": [{"title": "Fixture evidence", "url": "https://example.org/evidence",
                                        "content": self.server.evidence}]}).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)


class WorkflowModel(Model):
    def do_POST(self):
        turn = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream")
        self.end_headers()
        try:
            self.respond(turn)
        except Exception as error:
            self.server.errors.put(error)
            self.frame({"content": "Fixture stopped."}, "stop")
        self.wfile.write(b"data: [DONE]\n\n")

    def respond(self, turn):
        state = self.server
        state.step += 1
        step = state.step
        names = {item["function"]["name"] for item in turn.get("tools", [])}
        replies = {m["tool_call_id"]: m["content"] for m in turn["messages"] if m["role"] == "tool"}
        history = "\n".join(str(m["content"]) for m in turn["messages"] if "content" in m)

        def invoke(*items):
            check(all(name in names for name, _ in items), f"missing tool schema at step {step}: " +
                  ", ".join(name for name, _ in items if name not in names))
            self.frame({"tool_calls": [{"index": i, "type": "function", "id": f"turn-{step}-{i}",
                       "function": {"name": name, "arguments": json.dumps(args)}}
                       for i, (name, args) in enumerate(items)]}, "tool_calls")

        if step == 1:
            check("order_lookup" not in names and state.marker in history, "initial discovery or room history incorrect")
            invoke(("plan_write", {"expected_revision": 0, "goal": "Publish verified evidence",
                                   "items": [{"item_id": "report", "title": "Publish evidence"}]}))
        elif step == 2:
            check('<active_plan revision="1">' in history, "committed plan absent on next model step")
            invoke(("load_skills", {"skills": [{"skill_name": SKILL}]}), ("web_search", {"query": BLOCKED}))
        elif step == 3:
            check("DEFERRED_FOR_SKILL_GUIDANCE" in str(replies.get("turn-2-1")), "skill barrier did not defer search")
            check("Gather the findings" in history, "verified skill guidance absent in provider input")
            invoke(("search_tools", {"query": "order_lookup"}))
        elif step == 4:
            check("order_lookup" in str(replies.get("turn-3-0")), "deferred discovery response missing")
            invoke(("web_search", {"query": state.marker}), ("order_lookup", {"id": "42"}))
        elif step == 5:
            search = str(replies.get("turn-4-0"))
            check(state.evidence in search and '<lamp_untrusted_data_' in search and 'source="web_search"' in search,
                  "spotlighted search provider evidence missing")
            check("warehouse-confirmed" in str(replies.get("turn-4-1")), "business lookup reply missing")
            invoke(("canvas_create", {"title": "Evidence", "kind": "markdown", "content": state.evidence}),
                   ("generate_media", {"modality": "image", "prompt": "Illustrate the report.",
                                       "size": "1024x1024", "quality": "high"}))
        elif step == 6:
            state.canvas = tool_payload(replies["turn-5-0"], "canvas_id")
            state.asset = tool_payload(replies["turn-5-1"], "artifact_id")
            check(state.canvas and state.asset, "expected Canvas and artifact receipts for this run")
            invoke(("plan_update", {"expected_revision": 1, "changes": [
                {"item_id": "report", "status": "completed", "outcome_note": "Sources verified and report saved."}]}))
        elif step == 7:
            check('<active_plan revision="2">' in history, "updated plan absent on final model step")
            fragments = ["Published evidence. ", '<lamp-it', 'em-card id="42"/>', ITEM_TAIL,
                         " " + state.canvas["markdown_tag"] + " " + state.asset["markdown_tag"]]
            state.final_text = "".join(fragments)
            for chunk in fragments[:-1]:
                self.frame({"content": chunk})
            check(state.release.wait(15), "browser never saw text following the blocked business card")
            self.frame({"content": fragments[-1]}, "stop")
        else:
            raise AssertionError("unexpected model turn " + str(step))


def scenario(work, dsn):
    with contextlib.ExitStack() as stack:
        suffix = uuid.uuid4().hex[:12]
        agent, app = "audit-agent-" + suffix, "audit-app-" + suffix
        marker, evidence = "audit request " + suffix, "indexed-" + secrets.token_hex(12)
        key, hmac_key, webhook_key = (secrets.token_hex(32) for _ in range(3))
        index = stack.enter_context(listen(SearchIndex, queries=[], evidence=evidence))
        model = stack.enter_context(listen(WorkflowModel, step=0, errors=queue.Queue(), marker=marker,
                                           evidence=evidence, release=threading.Event()))
        rpc = stack.enter_context(listen(EntityRPC, calls=[], started=threading.Event(), release=threading.Event()))
        stack.callback(model.release.set)
        stack.callback(rpc.release.set)
        media = stack.enter_context(listen(GenerationAPI, lock=threading.Lock(), counts=Counter(), release=threading.Event()))
        orders = stack.enter_context(listen(Orders, calls=queue.Queue(), key=hmac_key.encode()))
        receiver = stack.enter_context(listen(TracedReceiver, key=webhook_key.encode(), deliveries=queue.Queue(),
                                              lock=threading.Lock(), received={}))
        sched_port, bff_port = free_ports(2)
        orders_url = base(orders.server_port) + "/orders"

        def configure(role, cfg, env):
            env["LAMP_TELEMETRY_EXPORTER"] = "memory"
            cfg["runtime_url"] = base(runtime)
            cfg["scheduler_url"] = base(sched_port)
            cfg["durable"].update(lease_ttl="90s", heartbeat_interval="3s")
            cfg["context_policy"] = {"active_tool_threshold": 3}
            cfg["profiles"] = {p: {"tool_names": TOOLS, "skill_names": [SKILL], "max_steps": 12}
                               for p in ("primary", "worker")}
            cfg["web_tools"] = {"providers": [{"protocol": "searxng", "url": base(index.server_port) + "/search"}]}
            cfg["providers"]["endpoints"]["image"] = {"protocol": "openai-images", "base_url": base(media.server_port) + "/v1",
                "model": "image-fixture", "timeout": "15s", "max_concurrency": 1}
            cfg["providers"]["routes"]["media.image"] = ["image"]
            cfg["object_storage"] = {"access_key_env": "LAMP_TEST_S3_ACCESS_KEY", "secret_key_env": "LAMP_TEST_S3_SECRET_KEY",
                **{field: os.environ["LAMP_TEST_S3_" + field.upper()] for field in ("endpoint", "bucket", "region")}}
            env.update({name: os.environ[name] for name in ("LAMP_TEST_S3_ACCESS_KEY", "LAMP_TEST_S3_SECRET_KEY")})
            if role == "runtime":
                env.update(LAMP_AUDIT_KEY=key, LAMP_AUDIT_ORDERS=hmac_key, LAMP_AUDIT_WEBHOOK=webhook_key)
                cfg["tenant_apps"] = [{"id": app, "name": "Audit", "api_key_env": "LAMP_AUDIT_KEY",
                    "allowed_agent_ids": [agent], "status": "ACTIVE", "daily_token_quota": 100000,
                    "webhook_url": base(receiver.server_port) + "/consume", "webhook_signing_secret_env": "LAMP_AUDIT_WEBHOOK"}]
                cfg["remote_tools"] = {"endpoints": [{"url": orders_url, "allowed_app_ids": [app],
                    "allowed_agent_ids": [agent], "side_effect_class": "READ_ONLY", "secrets": {"AUDIT_ORDERS": "LAMP_AUDIT_ORDERS"}}]}

        runtime, _, gateway, _, tickets, launch = cluster(stack, work, dsn, "audit-" + suffix, model, configure)
        scheduler_env = {**os.environ, **dict(s.split("=", 1) for s in (work / "keys/scheduler.env").read_text().splitlines()),
            "LAMP_POSTGRES_DSN": dsn, "LAMP_VALKEY_URL": "redis://" + os.environ["LAMP_TEST_VALKEY_ADDR"] + "/0",
            "LAMP_IDENTITY_JWKS_FILE": str(work / "keys/jwks.json"), "LAMP_TELEMETRY_EXPORTER": "memory"}
        start(stack, work, "scheduler", "scheduler", {"scheduler": {"listen": f"127.0.0.1:{sched_port}",
              "poll_interval": "100ms", "media_runtime_url": base(runtime)}}, scheduler_env)
        launch("runtime", "runtime", runtime)
        launch("gateway", "gateway", gateway)
        bff, _ = start_app(stack, work, base(gateway), bff_port, rpc, telemetry_exporter="memory")
        personal = call(bff + "/auth/passwordless", data={"handle": "owner", "bootstrap_token": tickets["owner"]})["access_token"]
        call(bff + "/me", token=personal)
        front = base(gateway) + "/v1/agent-api"
        seed = call(front + "/agents/deep-researcher", token=personal)
        mount = next(m for m in seed["version"]["mounted_skills"] if m["skill_name"] == SKILL)
        auth = {"X-Lamp-App-Key": key, "X-Lamp-User-ID": "room-owner", "X-Lamp-Actor-ID": "editor",
                "X-Lamp-Actor-Type": "HUMAN"}
        with HTTP.open(urllib.request.Request(bff + "/auth/token", data=b"", headers=auth), timeout=10) as response:
            bearer = json.load(response)["access_token"]
        remote = {"type": "HTTP_WEBHOOK", "name": "order_lookup", "description": "Read an order by ID.",
                  "parameters_schema": {"type": "object", "properties": {"id": {"type": "string"}}, "required": ["id"]},
                  "endpoint_url": orders_url, "signing_secret": "AUDIT_ORDERS", "side_effect_class": "READ_ONLY"}
        call(front + "/agents", headers=auth, data={"agent_id": agent, "archetype": "COMPANION", "visibility": "PUBLIC",
            "version": {"system_prompt": "Research and publish the requested evidence.", "harness_defaults": {"max_steps": 12},
            "mounted_skills": [mount], "remote_tools": [remote], "sandbox_policy": "NONE",
            "tool_policy": {"allowed_tools": TOOLS, "always_loaded_tools": [n for n in TOOLS if n != "order_lookup"]}}})
        endpoint = bff + "/agents/" + agent + "/messages"
        room = {"external_session_key": "audit-room", "upsert_session": True, "topology": "GROUP",
                "participant": {"actor_id": "editor", "display_name": "Editor", "actor_type": "HUMAN"}}
        joined = call(endpoint, token=bearer, data={**room, "external_message_id": "join", "delivery_mode": "INGEST_ONLY",
                                                   "text": "Editor joined the audit room."})
        check(not joined.get("run_id"), "passive membership started a run")
        sid = str(uuid.UUID(joined["session_id"]))
        session = bff + "/sessions/" + sid
        events, stop = queue.Queue(), threading.Event()
        stack.callback(stop.set)
        observe(session + "/stream", events, stop, headers=auth)
        trigger = {**room, "external_message_id": "publish", "delivery_mode": "TRIGGER_RUN", "text": marker}
        trace_id = uuid.uuid4().hex
        trace_state = "fixture=business"
        headers = {"traceparent": f"00-{trace_id}-{secrets.token_hex(8)}-01", "tracestate": trace_state, "baggage": "fixture=browser"}
        rid = str(uuid.UUID(call(endpoint, token=bearer, data=trigger, headers=headers)["run_id"]))

        approvals = []
        cards, narrative, item_slots = {}, [], []

        def observe_event(event):
            if isinstance(event, Exception):
                raise event
            data = event["data"]
            check("<lamp-" not in json.dumps(data), "model presentation markup leaked in a BFF stream event")
            if event["type"] == "ui.text.delta":
                narrative.append(data["text"])
            elif event["type"] == "ui.slot.skeleton" and data["kind"] == "card":
                item_slots.append(data["slot_id"])
            elif event["type"] == "ui.slot.ready":
                props = data["props"]
                if data["component_type"] == "business":
                    check(item_slots == [data["slot_id"]] and props["title"] == "Verified entity",
                          "item enrichment did not resolve its original skeleton")
                    cards["item"] = props
                elif props.get("canvas_id") == model.canvas["canvas_id"]:
                    cards["canvas"] = props
                elif props.get("artifact_id") == model.asset["artifact_id"]:
                    cards["asset"] = props

        def completed():
            while not events.empty():
                observe_event(events.get_nowait())
            if not model.release.is_set() and ITEM_TAIL in "".join(narrative) and rpc.started.is_set():
                check(len(item_slots) == 1 and "item" not in cards and not rpc.release.is_set(),
                      "expected the unresolved item skeleton before the provider finished")
                rpc.release.set()
                model.release.set()
            if not model.errors.empty():
                raise model.errors.get_nowait()
            # Business backends can poll with the same authenticated app and actor
            # without depending on the age of the browser's admission credential.
            result = call(bff + "/runs/" + rid, headers=auth)
            if result["status"] == "WAITING_APPROVAL":
                interaction = result["interaction"]
                check(not approvals and interaction["tool_name"] == "generate_media"
                      and interaction["call_id"] == "turn-5-1" and interaction["severity"] == "HIGH"
                      and interaction["risk_reason"] == "UNALIGNED_INJECTION_SUSPECTED"
                      and interaction["security_warning"].startswith("[SECURITY WARNING:")
                      and not media.counts["/v1/images/generations"],
                      "missing security review before generation")
                approvals.append(interaction["interaction_id"])
                call(bff + "/runs/" + rid + "/hitl", headers=auth, data={
                    "interaction_id": approvals[0], "call_id": interaction["call_id"], "decision": "APPROVE"})
                return False
            if result["status"] in ("FAILED", "CANCELED", "QUARANTINED_POISON_PILL"):
                # A model assertion can arrive while the HTTP status request is in flight.
                try:
                    error = model.errors.get_nowait()
                except queue.Empty:
                    error = None
                if error is not None:
                    raise error
                reason = result.get("last_error") or "unspecified"
                raise AssertionError(f"run entered {result['status']} ({reason}) at model step {model.step}, "
                                     f"checkpoint {result.get('checkpoint_step')}, after {len(approvals)} approvals")
            return result["status"] == "COMPLETED"
        until(completed, "business turn to finish", 90)
        check(model.release.is_set() and len(rpc.calls) == 1 and not rpc.calls[0]["has_caller_credential"],
              "item enrichment was duplicated or forwarded the client token")
        query = rpc.calls[0]["body"]
        check(query["type"] == "entity-detail" and query["ref"] == "42" and query["session_id"] == sid
              and query["run_id"] == rid and query["agent_id"] == agent and query["app_id"] == app
              and query["actor_id"] == "editor" and query["actor_type"] == "HUMAN", "unscoped item lookup")
        check(len(approvals) == 1, "expected a single review for the generated image")
        tree_url = bff + "/runs/" + rid + "/trace-tree"
        tree = call(tree_url, headers=auth)
        check(tree["root_run_id"] == rid and len(tree["nodes"]) == 1 and marker not in json.dumps(tree),
              "BFF returned an unrelated tree or private business content")
        root = tree["nodes"][0]
        check(root["run_id"] == rid and root["session_id"] == sid and root["agent_id"] == agent
              and root["status"] == "COMPLETED" and "parent_run_id" not in root
              and root["self_usage"] == root["subtree_usage"] and root["self_usage"]["tool_calls"] > 0
              and root["self_usage"]["unpriced_calls"] >= model.step,
              "incomplete execution receipts through the business BFF")
        check(call(endpoint, headers=auth, data=trigger)["run_id"] == rid, "external message retry admitted another run")
        check(index.queries == [marker] and orders.calls.qsize() == 1 and media.counts["/v1/images/generations"] == 1,
              "unexpected search, deferred tool or media invocation count")
        check(orders.calls.get_nowait()[3] == {"id": "42"}, "incorrect business lookup arguments")
        # The scheduler may deliver the completion before retrying the review.
        # Compare both signed attempts independently for each event.
        notices, attempts, attempt_spans = {}, Counter(), set()
        for _ in range(4):
            signed, event_id, body, parent, state, baggage = receiver.deliveries.get(timeout=30)
            check(re.fullmatch("00-" + trace_id + "-(?!0{16}-)[0-9a-f]{16}-01", parent)
                  and parent != headers["traceparent"] and parent not in attempt_spans and state == trace_state and baggage is None,
                  "webhook lacks its delivery span, lost trace context, or exposed baggage")
            attempt_spans.add(parent)
            check(signed and notices.setdefault(event_id, body) == body, "webhook retry changed signed event")
            attempts[event_id] += 1
            callback = json.loads(body)
            check({"traceparent", "trace_parent", "tracestate", "trace_state", "trace_id", "baggage"}.isdisjoint(callback)
                  and all(marker.encode() not in body for marker in (trace_id, trace_state, headers["baggage"])),
                  "trace metadata leaked into the signed business envelope")
            check(callback["event_id"] == event_id and callback["run_id"] == rid and callback["session_id"] == sid
                  and callback["app_id"] == app and callback["trigger_external_message_id"] == "publish",
                  "webhook did not correspond to the business turn")
        messages = {json.loads(raw)["event_type"]: json.loads(raw)["payload"] for raw in notices.values()}
        check(sorted(attempts.values()) == [2, 2]
              and messages["interaction.hitl_required"]["status"] == "WAITING_APPROVAL"
              and messages["run.completed"]["text"] == model.final_text,
              "expected retried security review and completion callbacks")
        while len(cards) < 3:
            observe_event(events.get(timeout=20))
        canvas_url = bff + "/canvases/" + model.canvas["canvas_id"] + "?session_id=" + sid
        check(call(canvas_url, headers=auth)["content"] == evidence, "canvas did not preserve search evidence")
        access = base(bff_port) + cards["asset"]["access_path"]
        stranger = call(bff + "/auth/passwordless", data={"handle": "other", "bootstrap_token": tickets["other"]})["access_token"]
        call(bff + "/me", token=stranger)
        check(status(tree_url, token=stranger) in (403, 404), "unrelated native principal accessed the business tree")
        check(status(access, token=stranger) in (403, 404) and status(canvas_url, token=stranger) in (403, 404),
              "unrelated native principal accessed a business document")
        ticket = call(access, headers=auth)
        address = urllib.parse.urlsplit(ticket["url"])
        expected_path = f"/bff/v1/sessions/{sid}/artifacts/{model.asset['artifact_id']}/content"
        check(not address.scheme and not address.netloc and address.path == expected_path
              and set(urllib.parse.parse_qs(address.query)) == {"ticket"}, "artifact lacks an actor-scoped BFF content ticket")
        with request(base(bff_port) + ticket["url"]) as stream:
            check(stream.read() == ASSETS["image"], "artifact bytes differ from provider result")
        outsider = {**auth, "X-Lamp-Actor-ID": "not-in-room"}
        check(status(session + "/view", headers=outsider) in (403, 404), "nonmember actor accessed the editor's view")
        for route in ("/view", "/snapshot"):
            projection = call(session + route, headers=auth)
            visible = "".join(e["data"]["text"] for e in projection["events"] if e["type"] == "ui.text.delta")
            check(visible.strip() == ("Published evidence. " + ITEM_TAIL).strip(), "unexpected raw tag in BFF text")
            page = json.dumps(projection)
            check("<lamp-" not in page and model.asset["artifact_id"] in page and model.canvas["canvas_id"] in page and
                  "?ticket=" not in page and "X-Amz-Signature" not in page and bearer not in page,
                  "inconsistent hydrated BFF response at " + route)
        check(table_count(dsn, "SELECT count(*) FROM agent_runs") == 1 and table_count(dsn,
              f"SELECT count(*) FROM session_plans WHERE run_id='{rid}' AND session_id='{sid}'") == 2
              and table_count(dsn, f"""SELECT count(*) FROM outbox_events AS e JOIN agent_runs AS r ON r.id=e.run_id
                  WHERE r.id='{rid}' AND split_part(r.trace_parent,'-',2)='{trace_id}'
                  AND split_part(r.run_trace_parent,'-',2)='{trace_id}' AND split_part(e.trace_parent,'-',2)='{trace_id}'""") == 2,
              "durable plan, run or outgoing notification count incorrect")
        print(json.dumps({"architecture_golden": "passed", "processes": 4, "runs": 1, "model_steps": model.step,
                          "verified_searches": 1, "security_reviews": len(approvals), "plan_revisions": 2, "hydrated_slots": len(cards),
                          "signed_webhook_attempts": sum(attempts.values()), "business_tree_nodes": len(tree["nodes"]),
                          "item_id": query["ref"], "nonblocking_enrichment": True, "producer_trace_verified": True}), flush=True)


if __name__ == "__main__":
    with tempfile.TemporaryDirectory(prefix="lamp-architecture-") as directory, database() as dsn:
        work = Path(directory)
        if bin_dir := os.environ.get("LAMP_GOLDEN_BIN_DIR"):
            for binary in ("lamp-gateway", "lamp-runtime", "lamp-scheduler", "lamp-app"):
                (work / binary).symlink_to(Path(bin_dir).resolve() / binary)
        else:
            subprocess.run(["go", "build", "-o", directory + "/", "./cmd/lamp-gateway", "./cmd/lamp-runtime",
                            "./cmd/lamp-scheduler", "./cmd/lamp-app"], cwd=ROOT, check=True)
        subprocess.run(["go", "run", "./deploy/identity", "-out", str(work / "keys")], cwd=ROOT, check=True)
        scenario(work, dsn)
