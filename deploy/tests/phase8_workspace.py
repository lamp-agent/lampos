"""Phase 8 extension of the real two-node PostgreSQL/MinIO fixture in phase7_cluster."""

import concurrent.futures
import hashlib
import json
import time
from urllib.parse import urlsplit
from xml.etree import ElementTree

from phase7_cluster import check, run, s3, sql, state, wait


def verify(pg, tenant, work, a, b, node, env, gateway_keys, client_phase, live, bucket_url, user, key):
    def phase(action, session="A", **extra):
        session_vars = {"LAMP_PHASE7_TITLE": "phase8-" + session}
        if session != "A":
            session_vars.update(LAMP_PHASE7_SESSION=env["LAMP_PHASE7_SESSION_" + session],
                                LAMP_PHASE7_RUN=env["LAMP_PHASE7_RUN_" + session])
        return client_phase("phase8-" + action, **session_vars, **extra)[0]

    def pins():
        return sql(pg, "SELECT count(*) FROM computer_sandbox_visits WHERE expires_at>clock_timestamp()")

    def instance(node_id, row):
        for path in (work / node_id).glob("*/*.json"):
            spec = json.loads(path.read_text()).get("spec", {})
            if spec.get("sandbox_id") == row["sandbox_id"] and spec.get("generation") == row["current"]["generation"]:
                return path.stem
        raise AssertionError("did not find the active personal generation in its node journal")

    def containers(instance_id):
        return run("docker", "ps", "-aq", "--filter", "label=io.lamp.instance=" + instance_id)

    def snapshots():
        listing = work / "versions.xml"
        s3("GET", bucket_url + "?prefix=sandboxes%2F&versions=", user, key, listing)
        return {(row.findtext("{*}Key"), row.findtext("{*}VersionId")) for row in ElementTree.parse(listing).getroot()
                if row.tag.split("}")[-1] in ("Version", "DeleteMarker")}

    wait(lambda: sql(pg, "SELECT count(*) FROM computer_pool_slots WHERE state='ready'") == "1", "ready worker", live)
    worker, _ = client_phase("worker")
    wait(lambda: sql(pg, "SELECT count(*) FROM computer_pool_slots WHERE lease_key<>'' AND state='released'") == "1",
         "single-use worker retirement", live)
    wait(lambda: sql(pg, f"SELECT count(*) FROM computer_nodes WHERE node_id='{a}' AND NOT draining AND "
                          "last_heartbeat BETWEEN clock_timestamp()-interval '90 seconds' AND clock_timestamp()") == "1",
         "a schedulable node A heartbeat", live)
    phase("acquire")
    phase("acquire", "B")
    with concurrent.futures.ThreadPoolExecutor(max_workers=2) as writers:
        results = [writers.submit(phase, "write-" + s.lower(), s) for s in "AB"]
        for result in results:
            result.result()
    check(pins() == "2", "two active run leases missing")
    source = state(pg, tenant, "HOT")
    check(source and source["current"]["node_id"] == a, "personal computer did not start on A")
    original = instance(a, source)
    check(containers(original), "source generation missing from real Docker host")
    phase("read", "B")
    rejected = phase("wrong", "B")
    phase("release")
    check(pins() == "1", "first run release also dropped its sibling")
    node(b)
    wait(lambda: sql(pg, "SELECT count(*) FROM computer_nodes") == "2", "second compute node", live)
    end = time.monotonic() + 13
    while time.monotonic() < end:
        check(state(pg, tenant, "HOT") and pins() == "1", "idle reaper evicted an active long task")
        time.sleep(1)
    phase("renew", "B")
    phase("release", "B")
    check(pins() == "0", "final release missing")
    warm = wait(lambda: state(pg, tenant, "WARM"), "zero-pin warm pause", live)
    snap = warm["snapshot"]
    path = urlsplit(snap["uri"]).path
    archive = work / "phase8.tar.zst"
    s3("GET", bucket_url + path, user, key, archive)
    check(archive.stat().st_size == snap["size"] and hashlib.sha256(archive.read_bytes()).hexdigest() == snap["sha256"],
          "MinIO archive did not match SQL manifest")
    sql(pg, f"UPDATE computer_nodes SET draining=true WHERE node_id='{a}'")
    cold = wait(lambda: state(pg, tenant, "COLD"), "COLD archive", live)
    check(not cold.get("retired") and not cold.get("releases"), "COLD published before resource retirement")
    check(not containers(original), "COLD source compute still exists")
    wait(lambda: sql(pg, f"SELECT count(*) FROM computer_nodes WHERE node_id='{b}' AND NOT draining AND "
                          "last_heartbeat BETWEEN clock_timestamp()-interval '90 seconds' AND clock_timestamp()") == "1",
         "a schedulable node B heartbeat", live)
    phase("read", "C")
    dest = state(pg, tenant, "HOT")
    check(dest and dest["sandbox_id"] == source["sandbox_id"] and dest["current"]["node_id"] == b and
          dest["current"]["generation"] > source["current"]["generation"], "restore did not move to node B")
    restored = instance(b, dest)
    check(restored != original and containers(restored), "restore did not create a new Docker instance")
    phase("purge", **gateway_keys)
    phase("purged", "C")
    versions = snapshots()
    check(versions and all(version and version != "null" for _, version in versions),
          "MinIO did not retain versioned snapshots for the reset")
    phase("reset", "C", **gateway_keys)
    check(not containers(restored), "factory reset retained the live compute instance")
    check(not snapshots(), "factory reset retained S3 backup versions or delete markers")
    phase("clean", "C")
    return {"status": "passed", "nodes": 2, "driver": "docker_dev", "cas_worker": worker["job_id"],
            "digest": env["LAMP_PHASE7_BUNDLE"], "snapshot_bytes": snap["size"],
            "source_generation": source["current"]["generation"], "restored_generation": dest["current"]["generation"],
            "hot_with_active_sibling": True, "cross_session_restored": True, "purge_verified": True,
            "signed_script_rejections": rejected,
            "snapshot_versions_deleted": len(versions), "reset_verified": True}
