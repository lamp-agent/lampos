"""Check the public evolution controls against the prepared Phase 19 services."""

import json
import os
from pathlib import Path
import subprocess
import urllib.parse

from phase4_recovery import ROOT, call, check, status


def management_cli(work, gateway_url, token, agent_id, action, *args, expected_error=None):
    """Return one lamp-eval response without placing the caller credential on argv."""
    binary = Path(work)
    if binary.is_dir():
        binary = binary / "lamp-eval"
    if not binary.is_file():
        subprocess.run(["go", "build", "-o", str(binary), "./cmd/lamp-eval"], cwd=ROOT, check=True)
    result = subprocess.run(
        [str(binary), "evolution", action, "--gateway", gateway_url, "--agent-id", agent_id, *args],
        env={**os.environ, "LAMP_EVAL_TOKEN": token}, capture_output=True, text=True, timeout=20,
    )
    check(token not in result.stderr and token not in result.stdout, "CLI disclosed an owner credential")
    if expected_error:
        check(result.returncode != 0 and expected_error in result.stderr,
              f"{action} did not fail with {expected_error}")
        return
    check(result.returncode == 0, f"{action} exited {result.returncode}: {result.stderr[:200]}")
    return json.loads(result.stdout)


def check_management_cli(work, gateway_url, bff_url, token, foreign_token, agent_id, campaign_id):
    """Verify the pending candidate and leave its human decision to the parent scenario."""
    path = "/bff/v1/agents/" + urllib.parse.quote(agent_id, safe="") + "/evolution"
    studio = bff_url + path
    rows = management_cli(work, gateway_url, token, agent_id, "list")
    row = next((item for item in rows if item["campaign_id"] == campaign_id), None)
    check(row and row["rollout_status"] == "PENDING_APPROVAL", "CLI did not show the pending campaign")
    workbench_rows = call(studio + "/campaigns", token=token)
    bff = next((item for item in workbench_rows if item["campaign_id"] == campaign_id), None)
    check(bff == row, "BFF and gateway have different pending campaign receipts")
    winner = next((c for c in row["candidates"] if c.get("candidate_version") == row["winning_version"]), None)
    check(winner and winner["scorecard"]["gate_verdict"] == "PASSED", "missing reviewed candidate")
    score = winner["scorecard"]
    check(score["targeted_eval_score"] > score["targeted_baseline"] and score["security_block_rate"] == 1,
          "pending approval lacks targeted gain or security evidence")
    check("blueprint" not in winner and "evidence" not in score, "private evaluator material reached Studio")
    policy = management_cli(work, gateway_url, token, agent_id, "get-policy")
    check(policy == call(studio + "/policy", token=token) and policy["mode"] == "SUGGEST_ONLY",
          "CLI and BFF did not return the same effective policy")
    check(status(studio + "/campaigns") == 401, "unauthenticated BFF request accepted")
    check(status(studio + "/campaigns", token=foreign_token) == 404, "foreign owner read campaign")
    management_cli(work, gateway_url, foreign_token, agent_id, "approve", "--campaign-id", campaign_id,
                   expected_error="HTTP 404")
    return {"winning_version": row["winning_version"], "security_block_rate": score["security_block_rate"]}
