"""Public PaaS contract across Gateway, Runtime, Scheduler and PostgreSQL.

Uses the disposable-database environment described in phase4_recovery.py.
The chat endpoint and webhook receiver run on loopback. No external service
credentials are needed.
"""

import base64
import concurrent.futures
import contextlib
import hashlib
import hmac
import json
import re
import os
import queue
import secrets
import subprocess
import tempfile
import threading
import time
import urllib.parse
import urllib.request
from pathlib import Path

from phase4_recovery import (
    HTTP, ROOT, Model, QuietHTTP, base, call, check, cluster, database, free_ports, listen, request, start, status, until,
)


class GroupModel(Model):
    def do_POST(self):
        body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        self.server.requests.put(body)
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream")
        self.end_headers()
        if any(t["function"]["name"] == "order_lookup" for t in body.get("tools", [])):
            if any(m["role"] == "tool" for m in body["messages"]):
                self.frame({"content": "Order 42 is ready."}, "stop")
            else:
                self.frame({"tool_calls": [{"type": "function", "index": 0, "id": "order-call",
                           "function": {"name": "order_lookup", "arguments": '{"id":"42"}'}}]}, "tool_calls")
        else:
            self.frame({"content": "The room report is ready."}, "stop")
        self.wfile.write(b'data: {"choices":[],"usage":{"prompt_tokens":120,"completion_tokens":8,'
                         b'"total_tokens":128,"prompt_tokens_details":{"cached_tokens":64}}}\n\n')
        self.wfile.write(b"data: [DONE]\n\n")


class BusinessReceiver(QuietHTTP):
    def record_delivery(self, valid, event_id, body):
        self.server.deliveries.put((valid, event_id, body))

    def do_POST(self):
        body = self.rfile.read(int(self.headers["Content-Length"]))
        signature = "sha256=" + hmac.new(self.server.key, body, hashlib.sha256).hexdigest()
        valid = hmac.compare_digest(self.headers.get("X-Lamp-Signature-256", ""), signature)
        event_id = self.headers.get("X-Lamp-Event-ID")
        with self.server.lock:
            attempt = self.server.received.get(event_id, 0) + 1
            self.server.received[event_id] = attempt
        self.record_delivery(valid, event_id, body)
        # The first transport attempt fails *after* the destination has seen it.
        self.send_response(503 if attempt == 1 else 204)
        self.end_headers()


class Orders(QuietHTTP):
    def do_POST(self):
        body = self.rfile.read(int(self.headers["Content-Length"]))
        signature = "sha256=" + hmac.new(self.server.key, body, hashlib.sha256).hexdigest()
        if self.path != "/orders" or not hmac.compare_digest(self.headers.get("X-Lamp-Signature-256", ""), signature):
            self.send_error(403)
            return
        self.server.calls.put((self.headers.get("X-Lamp-Agent-Passport"), self.headers.get("X-Lamp-Idempotency-Key"),
                               bool(self.headers.get("Authorization")), json.loads(body)))
        content = b'{"order_status":"warehouse-confirmed"}'
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(content)))
        self.end_headers()
        self.wfile.write(content)


def verified_claims(token, jwks, audience):
    def decode(value):
        return base64.urlsafe_b64decode(value + "=" * (-len(value) % 4))
    head, payload, signature = token.split(".")
    header, claims = json.loads(decode(head)), json.loads(decode(payload))
    check(header.get("typ") == "lamp-remote-passport+jwt" and header.get("alg") == "EdDSA" and
          claims.get("iss") == "spiffe://lamp/svc/runtime" and claims.get("aud") == audience,
          "remote credential issuer, type, algorithm or audience mismatch")
    key = next(k for k in jwks["keys"] if k["kid"] == header["kid"] and k["iss"] == claims["iss"])
    # Derive a SubjectPublicKeyInfo from the deployment's public Ed25519 JWK.
    with tempfile.TemporaryDirectory(prefix="lamp-verify-remote-") as directory:
        folder = Path(directory)
        (folder / "key.der").write_bytes(bytes.fromhex("302a300506032b6570032100") + decode(key["x"]))
        (folder / "sig").write_bytes(decode(signature))
        (folder / "message").write_bytes((head + "." + payload).encode())
        result = subprocess.run(["openssl", "pkeyutl", "-verify", "-rawin", "-pubin", "-keyform", "DER",
                                 "-inkey", "key.der", "-sigfile", "sig", "-in", "message"],
                                cwd=folder, capture_output=True)
        check(result.returncode == 0, "business endpoint could not verify runtime passport")
    check(0 < claims["exp"] - claims["iat"] <= 60 and claims["exp"] >= int(time.time()),
          "remote passport validity window")
    return claims


def table_count(dsn, sql):
    connection = urllib.parse.urlsplit(dsn)
    database_name = urllib.parse.unquote(connection.path[1:])
    env = dict(os.environ)
    if env.get("LAMP_TEST_PG_CONTAINER"):
        command = ["docker", "exec", "-i", env["LAMP_TEST_PG_CONTAINER"], "psql", "-U",
                   urllib.parse.unquote(connection.username), "-d", database_name]
    else:
        env.update(PGPASSWORD=urllib.parse.unquote(connection.password or ""))
        authority = urllib.parse.quote(connection.username) + "@" + connection.netloc.rsplit("@", 1)[-1]
        command = ["psql", "-d", connection._replace(netloc=authority).geturl()]
    result = subprocess.run([*command, "-XAt", "-v", "ON_ERROR_STOP=1"], input=sql,
                            text=True, env=env, capture_output=True, check=True)
    return int(result.stdout.strip())


def accepted(url, data, headers):
    with request(url, data=data, headers=headers) as response:
        check(response.status == 202, "message ingress did not return HTTP 202")
        return json.load(response)


def user_records(messages):
    records = []
    nonce = None
    for message in messages:
        if message["role"] != "user":
            continue
        content = message["content"]
        text = content if isinstance(content, str) else next(p["text"] for p in content if p["type"] == "text")
        match = re.fullmatch(r'<lamp_untrusted_data_([0-9a-f]{32}) source="group_participant">\n(.*)\n</lamp_untrusted_data_\1>', text, re.S)
        check(match is not None, "non-owner group message missing its source boundary")
        nonce = nonce or match[1]
        check(match[1] == nonce, "boundary changed within one group run")
        records.append(json.loads(match[2]))
    return records


def scenario(work, dsn):
    with contextlib.ExitStack() as stack:
        model = stack.enter_context(listen(GroupModel, requests=queue.Queue()))
        webhook_secret = secrets.token_hex(32)
        webhook = stack.enter_context(listen(BusinessReceiver, key=webhook_secret.encode(),
                                              deliveries=queue.Queue(), lock=threading.Lock(), received={}))
        # Every invocation has separate quota and projection keys, including
        # when another independent test process shares the same Valkey.
        app_ids = {name: name + "-" + secrets.token_hex(6) for name in ("shop", "other")}
        credentials = {name: secrets.token_hex(32) for name in app_ids}
        orders_key = secrets.token_hex(32)
        orders = stack.enter_context(listen(Orders, key=orders_key.encode(), calls=queue.Queue()))
        orders_url = base(orders.server_port) + "/orders"
        scheduler_port, = free_ports(1)
        scheduler_listen = f"127.0.0.1:{scheduler_port}"

        def configure(role, cfg, env):
            cfg["scheduler_url"] = base(scheduler_port)
            if role != "runtime":
                return
            cfg["durable"].update(lease_ttl="30s", heartbeat_interval="3s")
            cfg["tenant_apps"] = []
            env["LAMP_P12_WEBHOOK_SECRET"] = webhook_secret
            env["LAMP_P12_ORDERS_SECRET"] = orders_key
            cfg["remote_tools"] = {"endpoints": [{
                "url": orders_url, "allowed_app_ids": [app_ids["shop"]], "allowed_agent_ids": ["order-agent"],
                "side_effect_class": "READ_ONLY", "secrets": {"ORDERS_HMAC": "LAMP_P12_ORDERS_SECRET"},
            }]}
            for app, key in credentials.items():
                key_var = "LAMP_P12_" + app.upper()
                env[key_var] = key
                cfg["tenant_apps"].append({
                    "id": app_ids[app], "name": app, "api_key_env": key_var, "allowed_agent_ids": ["dot-default", "order-agent"],
                    "daily_token_quota": 100000 if app == "shop" else 1, "status": "ACTIVE",
                    "webhook_url": base(webhook.server_port) + "/consume",
                    "webhook_signing_secret_env": "LAMP_P12_WEBHOOK_SECRET",
                })

        runtime, _, gateway, _, _, launch = cluster(stack, work, dsn, "phase12", model, configure)
        start(stack, work, "scheduler", "scheduler", {"scheduler": {"listen": scheduler_listen}},
              {**os.environ, "LAMP_POSTGRES_DSN": dsn,
               "LAMP_VALKEY_URL": "redis://" + os.environ["LAMP_TEST_VALKEY_ADDR"] + "/0",
               "LAMP_IDENTITY_JWKS_FILE": str(work / "keys/jwks.json")})
        launch("runtime", "runtime-a", runtime)
        launch("gateway", "gateway", gateway)
        api = base(gateway) + "/v1/agent-api"
        route = api + "/agents/dot-default/messages"

        def auth(actor, app="shop"):
            return {"X-Lamp-App-Key": credentials[app], "X-Lamp-User-ID": "room-owner",
                    "X-Lamp-Actor-ID": actor}

        def message(number, actor, mode, text):
            return {"external_session_key": "room-17", "upsert_session": True, "topology": "GROUP",
                    "external_message_id": f"message-{number}", "delivery_mode": mode, "text": text,
                    "participant": {"actor_id": actor, "display_name": actor.capitalize(),
                                    "actor_type": "HUMAN"}}

        session = None
        people = ["alice", "bob", "carol", "alice"]
        for number, actor in enumerate(people):
            payload = message(number, actor, "INGEST_ONLY", f"Observation number {number}.")
            response = accepted(route, payload, auth(actor))
            session = session or response["session_id"]
            check(response["session_id"] == session and not response.get("run_id"), "passive ingress created work")
        check(model.requests.empty() and table_count(dsn, "SELECT count(*) FROM agent_runs") == 0,
              "passive conversation spent model work")
        payload = message(4, "bob", "TRIGGER_RUN", "Please summarize our observations.")
        with concurrent.futures.ThreadPoolExecutor(max_workers=3) as pool:
            replies = list(pool.map(lambda _: accepted(route, payload, auth("bob")), range(3)))
        first = replies[0]
        check(all((r["session_id"], r["event_id"], r["run_id"]) ==
                  (session, first["event_id"], first["run_id"]) for r in replies), "retry changed ingress identity")
        req = model.requests.get(timeout=15)
        expected_actors = people + ["bob"]
        records = user_records(req["messages"])
        check(len(records) == len(expected_actors), "wrong number of attributed group turns")
        for number, (record, actor) in enumerate(zip(records, expected_actors)):
            body = payload["text"] if number == 4 else f"Observation number {number}."
            check(record["speaker"] == {"actor_type": "HUMAN", "actor_id": actor, "display_name": actor.capitalize()}
                  and record["message_id"] == f"message-{number}" and record["body"] == body,
                  "incorrect speaker, external message ID or body on a model turn")
        run_url = api + "/runs/" + first["run_id"]
        exchange = urllib.request.Request(api + "/auth/token", data=b"", headers=auth("bob"), method="POST")
        with HTTP.open(exchange, timeout=10) as response:
            jwt = json.load(response)["access_token"]
        until(lambda: call(run_url, token=jwt)["status"] == "COMPLETED", "triggered group run")
        check(table_count(dsn, "SELECT sum(cached_prompt_tokens) FROM session_events") == 64 and
              table_count(dsn, "SELECT sum(cached_prompt_tokens) FROM agent_runs") == 64,
              "provider cache usage was omitted or counted more than once")
        check(model.requests.empty() and table_count(dsn, "SELECT count(*) FROM agent_runs") == 1,
              "retry triggered an extra model call or run")
        check(table_count(dsn, "SELECT count(*) FROM sessions WHERE external_session_key='room-17'") == 1,
              "external room mapped more than once")
        check(table_count(dsn, "SELECT count(*) FROM session_events WHERE external_message_id='message-4'") == 1,
              "external message was committed more than once")
        check(status(run_url, headers=auth("bob", "other")) in (403, 404), "foreign app read this run")
        events = [webhook.deliveries.get(timeout=30) for _ in range(2)]
        check(events[0] == events[1] and events[0][0], "webhook retry changed signature, event or body")
        _, event_id, raw = events[0]
        event = json.loads(raw)
        check(event_id == event["event_id"] and event["event_type"] == "run.completed" and
              event["session_id"] == session and event["external_session_key"] == "room-17" and
              event["trigger_external_message_id"] == "message-4" and
              event["payload"].get("text") == "The room report is ready.", "outbox correlation failed")

        capped = message(5, "helper", "TRIGGER_RUN", "Forwarded agent message at hop ceiling.")
        capped["bot_hop_count"] = 3
        capped["participant"].update(actor_type="AGENT", reply_to_external_message_id="message-4")
        response = accepted(route, capped, auth("helper"))
        check(response["delivery_mode"] == "INGEST_ONLY" and not response.get("run_id") and model.requests.empty(),
              "hop ceiling triggered a model call")

        # Race lazy binding on another app's *new* room, with the same external
        # room/message keys. A one-token app cannot afford even the prompt.
        with concurrent.futures.ThreadPoolExecutor(max_workers=3) as pool:
            denied = list(pool.map(lambda _: accepted(route, payload, auth("bob", "other")), range(3)))
        other = denied[0]
        check(other["session_id"] != session and all(
              (r["session_id"], r["run_id"], r["event_id"]) ==
              (other["session_id"], other["run_id"], other["event_id"]) for r in denied),
              "new external room was duplicated or shared across apps")
        denied_url = api + "/runs/" + other["run_id"]
        def quota_outcome():
            run = call(denied_url, headers=auth("bob", "other"))
            return run if run["status"] in ("FAILED", "COMPLETED") else None

        terminal = until(quota_outcome, "quota terminal state")
        check(terminal["status"] == "FAILED" and terminal.get("last_error") == "quota_exceeded",
              "missing typed quota failure")
        _, _, raw = webhook.deliveries.get(timeout=30)
        failure = json.loads(raw)
        check(failure["event_type"] == "run.failed" and failure["app_id"] == app_ids["other"] and
              failure["trigger_external_message_id"] == "message-4", "quota failure missing from webhook")
        check(model.requests.empty() and table_count(dsn, "SELECT count(*) FROM agent_runs") == 2,
              "quota or hop cap spent extra inference")

        tool = {"type": "HTTP_WEBHOOK", "name": "order_lookup", "description": "Read an order by ID.",
                "parameters_schema": {"type": "object", "properties": {"id": {"type": "string"}},
                                      "required": ["id"], "additionalProperties": False},
                "endpoint_url": orders_url, "signing_secret": "ORDERS_HMAC", "side_effect_class": "READ_ONLY"}
        version = {"system_prompt": "Use order_lookup to read the order.", "remote_tools": [tool],
                   "tool_policy": {"allowed_tools": ["order_lookup"], "always_loaded_tools": ["order_lookup"]}}
        blueprint = {"agent_id": "order-agent", "archetype": "COMPANION", "visibility": "PUBLIC", "version": version}
        call(api + "/agents", data=blueprint, headers=auth("bob"))
        agent = api + "/agents/order-agent"
        payload = message(6, "bob", "TRIGGER_RUN", "Read order 42.")
        response = accepted(agent + "/messages", payload, auth("bob"))
        run = response["run_id"]
        expected_key = hashlib.sha256((run + ":1:order-call").encode()).hexdigest()
        token, idem, bearer, args = orders.calls.get(timeout=15)
        check(args == {"id": "42"} and idem == expected_key and not bearer, "remote request context mismatch")
        claims = verified_claims(token, json.loads((work / "keys/jwks.json").read_text()), orders_url)
        check(claims.get("app_id") == app_ids["shop"] and claims.get("actor_id") == "bob" and claims.get("sub") == "room-owner"
              and claims.get("agent_id") == "order-agent" and claims.get("session_id") == response["session_id"]
              and claims.get("scopes") == ["tool:order_lookup"], "remote tool passport crossed authority scopes")
        until(lambda: call(api + "/runs/" + run, token=jwt)["status"] == "COMPLETED", "remote tool completion")
        model.requests.get(timeout=5)
        final = model.requests.get(timeout=5)
        check(any(m["role"] == "tool" and "warehouse-confirmed" in json.dumps(m["content"]) for m in final["messages"]),
              "remote result did not enter the model's next turn")
        print(json.dumps({"services": ["gateway", "runtime", "scheduler"], "passive_events": 4, "actors": 3,
                          "group_model_calls": 1, "concurrent_trigger_submissions_per_app": 3,
                          "scoped_jwt_read": "passed", "foreign_app": "denied",
                          "hop_ceiling": "ingest_only", "quota_failure": "run.failed",
                          "remote_tool": "immutable scoped Ed25519 passport, HMAC and deterministic idempotency key",
                          "completion_webhook_attempts": 2, "webhook_id_and_bytes_on_retry": "stable"}))


def main():
    with tempfile.TemporaryDirectory(prefix="lamp-phase12-paas-") as directory, database() as dsn:
        work = Path(directory)
        subprocess.run(["go", "build", "-o", directory + "/", "./cmd/lamp-gateway", "./cmd/lamp-runtime",
                        "./cmd/lamp-scheduler"],
                       cwd=ROOT, check=True)
        subprocess.run(["go", "run", "./deploy/identity", "-out", str(work / "keys")], cwd=ROOT, check=True)
        scenario(work, dsn)


if __name__ == "__main__":
    main()
