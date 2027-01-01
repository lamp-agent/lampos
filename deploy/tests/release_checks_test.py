"""Release admission tests. All GitHub responses and identities here are synthetic."""
from copy import deepcopy
import io
from pathlib import Path
import sys
import unittest
from unittest.mock import patch

import yaml

DEPLOY = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(DEPLOY))
import release_checks as checks


class ReleaseChecksTest(unittest.TestCase):
    def setUp(self):
        self.enterContext(patch.object(checks, "print", create=True))
        self.env = {
            "GITHUB_REPOSITORY": "sample-owner/sample-fork", "GITHUB_REPOSITORY_ID": "730",
            "GITHUB_ACTIONS": "true", "GITHUB_API_URL": "https://api.github.com",
            "GITHUB_REF": "refs/tags/v1.7.1", "GITHUB_EVENT_NAME": "push",
            "GITHUB_SHA": "a" * 40, "RELEASE_COMMIT": "a" * 40,
        }
        self.target = checks.Target.from_env(self.env)
        self.workflows = {}
        self.rows = []
        self.jobs = {}
        for i, (path, required) in enumerate(checks.REQUIRED.items(), 8):
            self.workflows[path.split("/")[-1]] = {"id": i, "path": path, "state": "active"}
            for number, ref in enumerate(self.target.refs, 1):
                run_id = i * 10 + number
                repo = {"id": self.target.repository_id, "full_name": self.target.repository}
                self.rows.append({"repository": repo, "head_repository": dict(repo), "workflow_id": i,
                                  "id": run_id, "path": path, "run_number": number, "run_attempt": 1,
                                  "head_sha": self.target.sha, "head_branch": ref, "event": "push",
                                  "status": "completed", "conclusion": "success"})
                self.jobs[run_id] = [
                    {"run_id": run_id, "id": n, "name": name, "run_attempt": 1,
                     "head_sha": self.target.sha, "head_branch": ref, "status": "completed", "conclusion": "success"}
                    for n, name in enumerate(sorted(required | checks.MAIN_ONLY.get(path, set())), 1)]
                for job in self.jobs[run_id]:
                    if ref != "main" and job["name"] not in required:
                        job["conclusion"] = "skipped"
        self.tag_ci = self.rows[1]
        self.tag_jobs = self.jobs[self.tag_ci["id"]]
        self.tag_sha = self.target.sha
        self.aliases = []
        self.scans = 0
        self.job_reads = []

    def get(self, path, **params):
        if path.startswith("actions/workflows/"):
            return self.workflows[path.split("/")[-1]]
        if path.startswith("git/matching-refs/"):
            return self.aliases
        if path == "commits/refs%2Ftags%2Fv1.7.1":
            return {"sha": self.tag_sha}
        if path == "actions/runs":
            self.assertEqual(params, {"page": 1, "per_page": 100, "event": "push", "head_sha": self.target.sha})
            self.scans += 1
            return {"total_count": len(self.rows), "workflow_runs": deepcopy(self.rows)}
        self.assertRegex(path, r"^actions/runs/\d+/jobs$")
        self.assertEqual(params, {"filter": "all", "page": 1, "per_page": 100})
        run_id = int(path.split("/")[2])
        self.job_reads.append(run_id)
        jobs = self.jobs[run_id]
        return {"total_count": len(jobs), "jobs": deepcopy(jobs)}

    def test_only_write_jobs_depend_on_read_only_verification_and_recheck_before_login(self):
        source = (DEPLOY.parent / ".github/workflows/release.yml").read_text(encoding="utf8")
        jobs = yaml.safe_load(source)["jobs"]
        gate = jobs["release-checks"]
        self.assertEqual(gate["permissions"], {"actions": "read", "contents": "read"})
        self.assertEqual(gate["needs"], ["metadata"])
        self.assertNotIn("if", gate)
        self.assertFalse(gate["steps"][0]["with"]["persist-credentials"])
        self.assertIn("release-checks", jobs["stage-images"]["needs"])
        self.assertIn("stage-images", jobs["github-release"]["needs"])
        writers = {name for name, job in jobs.items() if "write" in job.get("permissions", {}).values()}
        self.assertEqual(writers, {"stage-images", "github-release"})
        for name in writers | {"release-checks"}:
            job = jobs[name]
            self.assertFalse(job.get("continue-on-error"))
            steps = job["steps"]
            step, = [s for s in steps if "release_checks.py" in s.get("run", "")]
            self.assertEqual(step["env"]["GH_TOKEN"], "${{ secrets.GITHUB_TOKEN }}")
            self.assertEqual(step["env"]["RELEASE_COMMIT"], "${{ needs.metadata.outputs.commit }}")
            self.assertNotIn("if", step)
            self.assertFalse(step.get("continue-on-error"))
            self.assertEqual(step["run"].endswith(" --wait"), name == "release-checks")
            if name in writers:
                self.assertEqual(job["if"], "github.event_name == 'push' && startsWith(github.ref, 'refs/tags/v')")
                login, = [s for s in steps if s.get("uses", "").startswith("docker/login-action@")]
                self.assertLess(steps.index(step), steps.index(login))

    def test_successful_tag_release_on_a_fork_checks_all_push_workflows_twice(self):
        checks.verify(self.target, self.get)
        self.assertEqual(set(self.job_reads), set(self.jobs))
        self.assertEqual(self.scans, 2)

    def test_required_jobs_match_push_workflow_sources(self):
        self.assertEqual(set(checks.REQUIRED), {".github/workflows/" + name for name in
                                              ("ci.yml", "resilience-native.yml", "service-smoke.yml")})
        for path, names in checks.REQUIRED.items():
            source = (DEPLOY.parent / path).read_text(encoding="utf8")
            workflow = yaml.load(source, Loader=yaml.BaseLoader)
            self.assertIn("push", workflow["on"])
            jobs = workflow["jobs"]
            if path.endswith("/ci.yml"):
                self.assertEqual(names, {"sdk", "delivery", "web", "go", "postgres-persistence"})
                self.assertEqual(checks.MAIN_ONLY, {path: {"recovery"}})
                self.assertEqual(jobs["recovery"]["if"], "github.ref_type != 'tag'")
                self.assertEqual(names | checks.MAIN_ONLY[path], {job.get("name", key) for key, job in jobs.items()})
            else:
                job, axis = (("native-race", "os") if path.endswith("/resilience-native.yml")
                             else ("acceptance", "scenario"))
                template = jobs[job]["name"]
                labels = {template.replace("${{ matrix." + axis + " }}", value)
                          for value in jobs[job]["strategy"]["matrix"][axis]}
                self.assertTrue(names and names <= labels)

    def test_recovery_must_pass_on_main_even_if_tag_job_succeeds(self):
        main, = [job for job in self.jobs[self.rows[0]["id"]] if job["name"] == "recovery"]
        tag, = [job for job in self.tag_jobs if job["name"] == "recovery"]
        self.assertEqual(tag["conclusion"], "skipped")
        checks.verify(self.target, self.get)
        tag["conclusion"] = "success"
        for change in ({"name": "another job"}, {"conclusion": "skipped"}):
            with patch.dict(main, change), self.assertRaisesRegex(checks.CheckError, "main .* job recovery"):
                checks.verify(self.target, self.get)

    def test_manual_main_rehearsal_uses_only_main_pushes(self):
        env = dict(self.env, GITHUB_EVENT_NAME="workflow_dispatch", GITHUB_REF="refs/heads/main")
        self.tag_ci["conclusion"] = "failure"
        checks.verify(checks.Target.from_env(env), self.get)
        self.assertEqual(self.job_reads, [row["id"] for row in self.rows if row["head_branch"] == "main"])
        with self.assertRaisesRegex(checks.CheckError, "v1.7.1 .*failure"):
            checks.verify(self.target, self.get)

    def test_wrong_release_context_is_rejected(self):
        for key, value in (("GITHUB_EVENT_NAME", "pull_request"), ("GITHUB_REF", "refs/heads/main"),
                           ("GITHUB_REF", "refs/heads/v1.7.1"), ("GITHUB_REF", "refs/tags/v1.7.1/other"),
                           ("GITHUB_SHA", "b" * 40), ("GITHUB_ACTIONS", "false"),
                           ("GITHUB_API_URL", "https://example.org"), ("GITHUB_REPOSITORY", "org/repo/actions")):
            with self.subTest(key=key), self.assertRaises(checks.CheckError):
                checks.Target.from_env({**self.env, key: value})

    def test_reject_other_event_scope_sha_and_same_display_name_with_wrong_workflow(self):
        for key, value in (("event", "pull_request"), ("event", "workflow_dispatch"),
                           ("head_sha", "b" * 40), ("head_branch", "release"),
                           ("head_repository", {"id": 991, "full_name": self.target.repository}),
                           ("repository", {"id": self.target.repository_id, "full_name": "another/repo"}),
                           ("path", ".github/workflows/impostor.yml"), ("workflow_id", 99999),
                           ("run_attempt", 0), ("run_number", True)):
            with self.subTest(key=key), patch.dict(self.tag_ci, {key: value, "name": "LampOS CI"}):
                with self.assertRaises(checks.CheckError):
                    checks.verify(self.target, self.get)

    def test_workflow_id_resolution_requires_exact_active_path(self):
        for change in ({"path": ".github/workflows/copy.yml"}, {"id": 9}, {"state": "disabled_manually"}):
            with patch.dict(self.workflows["ci.yml"], change), self.assertRaises(checks.CheckError):
                checks.verify(self.target, self.get)

    def test_tag_movement_and_short_name_collisions(self):
        self.tag_sha = "c" * 40
        with self.assertRaisesRegex(checks.CheckError, "tag moved"):
            checks.verify(self.target, self.get)
        self.tag_sha = self.target.sha
        for ref in ("refs/tags/main", "refs/heads/v1.7.1"):
            self.aliases = [{"ref": ref}]
            with self.assertRaisesRegex(checks.CheckError, "Ambiguous branch"):
                checks.verify(self.target, self.get)

    def test_older_success_cannot_override_latest_failed_push(self):
        self.rows.insert(0, dict(self.tag_ci, id=500, run_number=3, conclusion="failure"))
        with self.assertRaisesRegex(checks.CheckError, "run 500"):
            checks.verify(self.target, self.get, wait=True)

    def test_negative_conclusions_on_either_ref_are_terminal(self):
        for row in self.rows:
            for conclusion in ("failure", "cancelled", "skipped", "neutral", "timed_out", "stale", None):
                with patch.dict(row, conclusion=conclusion), self.assertRaises(checks.CheckError):
                    checks.verify(self.target, self.get, wait=True)

    def test_missing_or_skipped_required_job_even_if_run_succeeded(self):
        for change in ({"name": "lookalike"}, {"conclusion": "skipped"}, {"head_sha": "d" * 40},
                       {"head_branch": "main"}, {"run_id": 999}, {"run_attempt": 2}, {"status": "queued"}):
            with patch.dict(self.tag_jobs[0], change), self.assertRaises(checks.CheckError):
                checks.verify(self.target, self.get)
        self.tag_jobs.append(dict(self.tag_jobs[0], id=500))
        with self.assertRaisesRegex(checks.CheckError, "Ambiguous job"):
            checks.verify(self.target, self.get)

    def test_partial_rerun_keeps_untouched_siblings_and_rejects_stale_success(self):
        self.tag_ci["run_attempt"] = 2
        with self.assertRaisesRegex(checks.CheckError, "Missing attempt"):
            checks.verify(self.target, self.get)
        prior = self.tag_jobs[0]
        retry = dict(prior, run_attempt=2, id=500, conclusion="failure")
        self.tag_jobs.insert(0, retry)
        with self.assertRaisesRegex(checks.CheckError, "requires successful job"):
            checks.verify(self.target, self.get)
        prior["conclusion"] = "failure"
        retry["conclusion"] = "success"
        self.tag_jobs.append(dict(prior, name="optional recovery on main", id=501, conclusion="skipped"))
        checks.verify(self.target, self.get)

    def test_rerun_during_job_inspection_invalidates_initial_result(self):
        def race(path, **params):
            data = self.get(path, **params)
            if path.endswith("/jobs"):
                self.tag_ci.update(run_attempt=2, status="in_progress", conclusion=None)
            return data
        with self.assertRaisesRegex(checks.CheckError, "attempt 2 in_progress"):
            checks.verify(self.target, race)

    def test_wait_for_missing_tag_push_then_queued_then_success(self):
        missing = self.rows.pop()
        sleeps = []

        def wake(seconds):
            sleeps.append(seconds)
            if len(sleeps) == 1:
                self.rows.append(dict(missing, status="queued", conclusion=None))
            else:
                self.rows[-1] = missing
        checks.verify(self.target, self.get, wait=True, sleep=wake)
        self.assertEqual(sleeps, [30, 30])

    def test_timeout_and_immediate_recheck_do_not_accept_missing_workflows(self):
        self.rows.pop()
        with self.assertRaisesRegex(checks.CheckError, "missing"):
            checks.verify(self.target, self.get)
        ticks = iter((0, 4201))
        with self.assertRaisesRegex(checks.CheckError, "Timed out"):
            checks.verify(self.target, self.get, wait=True, monotonic=lambda: next(ticks))

    def test_incomplete_or_duplicated_api_pages_fail_closed(self):
        def page(_path, page, **params):
            return {"total_count": 101, "jobs": [{"id": i + 1} for i in range(100)] if page == 1 else tail}
        tail = [{"id": 101}]
        self.assertEqual(len(checks.inventory(page, "jobs", "jobs")), 101)
        for tail in ([], [{"id": 1}]):
            with self.assertRaises(checks.CheckError):
                checks.inventory(page, "jobs", "jobs")
        with self.assertRaises(checks.CheckError):
            checks.inventory(lambda *a, **k: {"total_count": 1000, "jobs": []}, "jobs", "jobs")

    def test_authenticated_api_only_uses_get_and_never_follows_redirects(self):
        with patch.object(checks.http.client, "HTTPSConnection") as https:
            conn = https.return_value
            conn.getresponse.return_value = io.BytesIO(b'{"message":"do not print"}')
            conn.getresponse.return_value.status = 302
            with self.assertRaisesRegex(checks.CheckError, "^GitHub returned HTTP 302 for actions/runs$"):
                checks.github(self.target, "fixture")("actions/runs", event="push")
            https.assert_called_once_with("api.github.com", timeout=20)
            self.assertEqual(conn.request.call_args.args, ("GET", "/repos/sample-owner/sample-fork/actions/runs?event=push"))
            conn.close.assert_called_once()

    def test_unavailable_api_and_missing_credentials_cannot_approve(self):
        def offline(*_args, **_kwargs):
            raise TimeoutError()

        with patch.object(checks.os, "environ", self.env), patch.object(checks.sys, "argv", ["release_checks"]):
            with patch.object(checks, "github") as github:
                self.assertEqual(checks.main(), 1)
                github.assert_not_called()
                github.return_value = offline
                self.env["GH_TOKEN"] = "synthetic"
                self.assertEqual(checks.main(), 1)
                github.return_value = self.get
                self.assertEqual(checks.main(), 0)


if __name__ == "__main__":
    unittest.main()
