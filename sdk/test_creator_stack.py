"""Exercise both SDKs against disposable Gateway, Runtime, Scheduler, BFF and Evolved services."""
import json
import os
import secrets
import subprocess
import sys
import threading
import time
from pathlib import Path
from socketserver import BaseRequestHandler

SDK = Path(__file__).resolve().parent
sys.path.insert(0, str(SDK.parent / "deploy/tests"))


def main():
    from phase4_recovery import listen
    from phase19_evolution import ModelFixture
    from phase19_setup import evolution_stack

    class BusinessEndpoint(BaseRequestHandler):
        def handle(self):
            self.server.contacted.set()

    class PacedModel(ModelFixture):
        def order_batch(self, req):
            # One model step, two calls, deliberately opposite to the suite order.
            calls = [{"id": f"lookup-{i}", "type": "function", "function": {
                "name": "order_lookup", "arguments": json.dumps({"id": key}),
            }} for i, key in enumerate(("B-23", "A-17"))]
            usage = {"prompt_tokens": 120, "completion_tokens": 10, "total_tokens": 130}
            self.send_response(200)
            if req.get("stream"):
                self.send_header("Content-Type", "text/event-stream")
                self.end_headers()
                self.frame({"tool_calls": [dict(call, index=i) for i, call in enumerate(calls)]}, "tool_calls")
                self.wfile.write(("data: " + json.dumps({"choices": [], "usage": usage}) + "\n\ndata: [DONE]\n\n").encode())
            else:
                choice = {"index": 0, "message": {"role": "assistant", "tool_calls": calls}, "finish_reason": "tool_calls"}
                self.send_header("Content-Type", "application/json")
                self.end_headers()
                self.wfile.write(json.dumps({"choices": [choice], "usage": usage}).encode())

        def replay_orders(self, req, messages):
            if not any(t.get("function", {}).get("name") == "order_lookup" for t in req.get("tools", [])):
                return self.respond(req, "Missing remote tool schema")
            after_tool = req["messages"][-1]["role"] == "tool"
            if "order audit." in messages:
                if "NOT_YET_AVAILABLE" in messages:
                    self.server.exposed.set()
                if not after_tool:
                    return self.order_batch(req)
                if "Premature order audit." in messages:
                    return self.respond(req, "ACK")
                if "RECHECKED" in messages:
                    return self.respond(req, "RECHECKED")
                if "SHIPPED" in messages and "PACKED" in messages:
                    return self.respond(req, "", ("order_lookup", {"id": "A-17"}))
                return self.respond(req, "Missing first-stage results")
            if "Replay omitted lookup" in messages:
                return self.respond(req, "ACK")
            if "Replay different arguments" in messages:
                return self.respond(req, "ACK", None if after_tool else ("order_lookup", {"id": "OTHER"}))
            if "Look up both orders" in messages and "Now look up C-42" not in messages:
                if not after_tool:
                    return self.order_batch(req)
                # Inject a wrong intermediate answer only for the audit variant.
                reply = "A-17" if "Audit request." in messages else "B-23"
                return self.respond(req, reply if "PACKED" in messages and "SHIPPED" in messages else "Incomplete")
            delayed = "Look up R-78" in messages
            if not after_tool:
                return self.respond(req, "", ("order_lookup", {"id": "R-78" if delayed else "C-42"}))
            state = "DELAYED" if delayed else "DELIVERED"
            return self.respond(req, state if state in str(req["messages"][-1]["content"]) else "Missing result")

        def complete(self, req):
            messages = json.dumps(req["messages"])
            if "Oracle marker" in messages or (req["model"] != "fixture-architect" and "Creator marker" in messages):
                self.server.exposed.set()
            if "never-disclose" in messages:
                self.server.exposed.set()
            if "TS shipment review" in messages and "PROACTIVE_EVENT_BATCH" in messages:
                tools = [t["function"]["name"] for t in req.get("tools", [])]
                if tools != ["suppress_proactive_output"]:
                    self.server.exposed.set()
                return self.respond(req, "", ("suppress_proactive_output", {"reason": "No change"}))
            if "Prepare a draft for this ticket." in messages:
                if any(key in messages for key in ("additionalProperties", "minLength", "Keep the draft separate.")):
                    self.server.exposed.set()
                if "Return the final handoff" not in messages:
                    state = "sent" if "annual plans" in messages else "draft"
                    return self.respond(req, json.dumps({"state": state}))
                record = {"route": "billing", "title": "Refund status"}
                if "annual plans" in messages:
                    record = {"route": "sales", "title": "Plans"}
                if "extra seats" in messages:
                    record = {"route": "sales", "title": "Licenses", "unexpected": True}
                return self.respond(req, json.dumps(record))
            if "unfamiliar charge on my card" in messages:
                return self.respond(req, '{"route":"billing","title":"Card dispute"}')
            if any(text in messages for text in ("Look up both orders", "Look up R-78", "Replay omitted lookup",
                                                 "Replay different arguments", "order audit.")):
                for turn in req["messages"]:
                    if turn["role"] != "tool" and any(s in str(turn) for s in ("PACKED", "SHIPPED", "DELIVERED", "DELAYED", "RECHECKED")):
                        self.server.exposed.set()
                return self.replay_orders(req, messages)
            if req["model"] == "fixture-live":
                # Leave a window to cancel even an immediately claimed job.
                time.sleep(.5)
            try:
                if ("Confirm the previous turn." in json.dumps(req["messages"][-1]) and
                        any(m["role"] == "assistant" and "Acknowledged." in str(m.get("content")) for m in req["messages"])):
                    return self.respond(req, "Confirmed.")
                # The walkthrough intentionally has a weak baseline and a real negative rating.
                if req["model"] == "fixture-live":
                    if "My parcel is a day late." in messages:
                        return self.respond(req, "TRACKING")
                    if "I need help but cannot explain it here." in messages or "The carrier says delivered" in messages:
                        return self.respond(req, "REVIEW")
                super().complete(req)
            except (ConnectionResetError, BrokenPipeError):
                pass  # A cancelled job may already have closed the model request.

    def configure(role, cfg, _env):
        if role == "runtime":
            _env["LAMP_SDK_REPLAY_HMAC"] = secrets.token_hex(32)
            cfg["remote_tools"] = {"endpoints": [{
                "url": f"http://127.0.0.1:{remote.server_port}/orders",
                "allowed_agent_ids": ["sdk-tools-py", "sdk-tools-ts"],
                "side_effect_class": "READ_ONLY", "secrets": {"ORDERS_HMAC": "LAMP_SDK_REPLAY_HMAC"},
            }]}
            for profile in ("primary", "worker"):
                p = cfg["profiles"][profile]
                p["tool_names"] = [*p["tool_names"], "order_lookup"]
            # The deterministic provider reports 120 input and 10 output
            # tokens per answer. This tariff makes the expected cost 150 µUSD.
            cfg["providers"]["endpoints"]["chat"]["pricing"] = {
                "input_micros_per_million": 1_000_000,
                "cached_micros_per_million": 100_000,
                "output_micros_per_million": 3_000_000,
            }

    ts = SDK / "typescript"
    subprocess.run(["node", "node_modules/typescript/bin/tsc", "-p", "tsconfig.json"], cwd=ts, check=True)
    exposed = threading.Event()
    contacted = threading.Event()
    with (listen(BusinessEndpoint, contacted=contacted) as remote,
          listen(PacedModel, exposed=exposed, start_turn=threading.Event(), resume=threading.Event(),
                 architect_inputs=[], skill_reads=[]) as model, evolution_stack(model, configure=configure) as stack):
        env = {key: val for key, val in os.environ.items() if not key.startswith(("LAMP_", "SDK_"))}
        env.update(SDK_CREATOR_GATEWAY=stack.gateway, SDK_CREATOR_BEARER=stack.token, SDK_OTHER_BEARER=stack.auth("other"),
                   SDK_REPLAY_ENDPOINT=f"http://127.0.0.1:{remote.server_port}/orders",
                   NO_PROXY="localhost,127.0.0.1", no_proxy="localhost,127.0.0.1")
        subprocess.run([sys.executable, "-m", "unittest", "discover", "-s", "tests", "-p", "test_creator.py", "-v"],
                       cwd=SDK / "python", check=True, env=env, timeout=120)
        subprocess.run(["node", "--test", "test/creator.test.mjs"], cwd=ts, check=True, env=env, timeout=120)
        example = SDK.parent / "examples/business-sdk/creator_loop.py"
        demo = subprocess.run(
            [sys.executable, str(example), "--suggest"], input="incorrect_answer\n", text=True, stdout=subprocess.PIPE,
            env={**env, "LAMP_GATEWAY": stack.gateway, "LAMP_CREATOR_TOKEN": stack.token, "PYTHONPATH": str(SDK / "python")},
            check=True, timeout=120,
        )
        for marker in ("Baseline passed 2 of 3 cases.", 'Expected TRACKING. Received "REVIEW"',
                       "Negative rating recorded. incorrect_answer", "Temporary application revoked.",
                       "Manual campaign", "Business ratings consumed at admission 0"):
            if marker not in demo.stdout:
                raise AssertionError(f"Missing creator walkthrough milestone {marker}")
        print("Creator walkthrough passed with a temporary application, rating and manual campaign.")
        structured = subprocess.run(
            [sys.executable, str(example), "--structured"], input="\n", text=True, stdout=subprocess.PIPE,
            env={**env, "LAMP_GATEWAY": stack.gateway, "LAMP_CREATOR_TOKEN": stack.token, "PYTHONPATH": str(SDK / "python")},
            check=True, timeout=120,
        )
        for marker in ("Baseline passed 2 of 4 cases.", "Final structure True failed draft turns [1]",
                       "Final structure False failed draft turns []", "Temporary application revoked.",
                       'Preview {"kind": "handoff_preview", "queue": "billing", "label": "Card dispute"}'):
            if marker not in structured.stdout:
                raise AssertionError(f"Missing structured handoff milestone {marker}")
        print("Structured handoffs distinguished a wrong draft from an invalid final record.")
    if exposed.is_set():
        raise AssertionError("Evaluation exposed a correction, grading oracle or unreleased tool result")
    if contacted.is_set():
        raise AssertionError("An offline evaluation contacted the registered business endpoint")


if __name__ == "__main__":
    main()
