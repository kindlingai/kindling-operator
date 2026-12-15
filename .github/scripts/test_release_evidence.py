"""Run with: python3 -m unittest discover -s .github/scripts"""
import copy
import hashlib
import io
import json
import os
import tempfile
import unittest
from pathlib import Path
from unittest import mock

import release_evidence as re_

A, B, C = "sha256:" + "a" * 64, "sha256:" + "b" * 64, "sha256:" + "c" * 64
D, E = "sha256:" + "d" * 64, "sha256:" + "e" * 64

VALUES = """
    image: ghcr.io/kindlingai/model-loader:0.3.2
    image: ghcr.io/kindlingai/mentatd:0.29.0
    image: ghcr.io/kindlingai/tessera:0.7.7
"""
DOCKERFILE = "FROM ghcr.io/kindlingai/tessera:0.7.7\n"
CARGO = 'kindling = { git = "https://github.com/kindlingai/cli", tag = "v0.4.6" }\n'


def image(name, digest):
    return {"name": name, "repository": f"ghcr.io/kindlingai/{name}", "digest": digest,
            "platforms": {"linux/amd64": B, "linux/arm64": C}}


def evidence():
    return re_.build_candidate(
        "kindlingai/kindling-operator", "v0.3.15", "f" * 40, {"id": 7, "attempt": 1, "workflow": "w"},
        {"asset": "kindling-operator-0.3.15.tgz", "sha256": "1" * 64, "digest": A},
        [image("kindling-operator", D), image("kindling-node-agent", E)], {}, ">=1.29.0-0")


def facts(ev):
    names = [i["name"] for i in ev["images"]]
    return {
        "repository": ev["repository"], "tag_commit": ev["commit"], "main_status": "behind",
        "run": {"id": 7, "path": ".github/workflows/release.yml", "event": "push", "head_sha": ev["commit"],
                "head_branch": ev["tag"], "run_attempt": 1, "status": "completed", "conclusion": "success"},
        "jobs": {j: "success" for j in re_.required_jobs(names, True)},
        "images": {i["name"]: {"digest": i["digest"], "platforms": i["platforms"]} for i in ev["images"]},
        "chart_digest": A, "chart_sha256": "1" * 64, "assets": ["candidate.json", "SHA256SUMS"],
    }


def state(ev, latest=None, prev=None, at_version=None, versions=("0.3.14",), release_latest="v0.3.14", prerelease=True):
    return {
        "chart": {"at_version": at_version, "versions": list(versions)},
        "images": {i["name"]: {"latest": latest.get(i["name"]) if latest else B, "prev": prev.get(i["name"]) if prev else B}
                   for i in ev["images"]},
        "release": {"prerelease": prerelease, "latest_tag": release_latest},
    }


class Pins(unittest.TestCase):
    def test_parse(self):
        pins = re_.parse_pins(VALUES, DOCKERFILE, CARGO)
        self.assertEqual(pins, {"model-loader": "0.3.2", "mentatd": "0.29.0", "tessera": "0.7.7", "kindling-crate": "v0.4.6"})

    def test_tessera_pin_must_agree_between_chart_and_node_agent(self):
        with self.assertRaises(re_.Failure):
            re_.parse_pins(VALUES, "FROM ghcr.io/kindlingai/tessera:0.7.6\n", CARGO)

    def test_branch_pinned_crate_is_rejected(self):
        with self.assertRaises(re_.Failure):
            re_.parse_pins(VALUES, DOCKERFILE, 'kindling = { git = "https://github.com/kindlingai/cli", branch = "main" }\n')


class Dependencies(unittest.TestCase):
    pins = {"model-loader": "0.3.2", "mentatd": "0.29.0", "tessera": "0.7.7", "kindling-crate": "v0.4.6"}

    def lookup(self, prerelease=False, platforms=("linux/amd64", "linux/arm64"), release=True):
        def f(name, version):
            rel = {"draft": False, "prerelease": prerelease} if release else None
            return {"digest": A, "platforms": {p: B for p in platforms}, "release": rel}
        return f

    def test_stable_pins_pass(self):
        resolved, errors = re_.check_deps(self.pins, self.lookup(), True)
        self.assertEqual(errors, [])
        self.assertEqual(resolved["tessera"]["digest"], A)

    def test_prerelease_blocks_stable_but_not_candidate(self):
        self.assertEqual(re_.check_deps(self.pins, self.lookup(prerelease=True), False)[1], [])
        self.assertEqual(len(re_.check_deps(self.pins, self.lookup(prerelease=True), True)[1]), 4)

    def test_missing_arch_or_release(self):
        self.assertTrue(any("linux/arm64" in e for e in re_.check_deps(self.pins, self.lookup(platforms=("linux/amd64",)), False)[1]))
        self.assertTrue(any("no published release" in e for e in re_.check_deps(self.pins, self.lookup(release=False), False)[1]))


class Candidate(unittest.TestCase):
    def test_complete_candidate_passes_every_mode(self):
        ev = evidence()
        for mode in ("assets", "ready", "final"):
            self.assertEqual(re_.check_candidate(ev, facts(ev), mode), [], mode)

    def test_tag_moved_off_the_recorded_commit(self):
        ev = evidence()
        f = facts(ev)
        f["tag_commit"] = "0" * 40
        self.assertTrue(re_.check_candidate(ev, f, "ready"))

    def test_failed_or_skipped_job_blocks_ready(self):
        ev = evidence()
        for state_ in ("failure", "skipped", None):
            f = facts(ev)
            f["jobs"]["Packaged smoke / chart"] = state_
            self.assertTrue(re_.check_candidate(ev, f, "ready"), state_)
            self.assertEqual(re_.check_candidate(ev, f, "assets"), [])

    def test_canary_is_only_required_by_final(self):
        ev = evidence()
        f = facts(ev)
        f["jobs"]["Canary"] = "failure"
        self.assertEqual(re_.check_candidate(ev, f, "ready"), [])
        self.assertTrue(re_.check_candidate(ev, f, "final"))

    def test_run_must_be_completed_and_green_for_final(self):
        ev = evidence()
        f = facts(ev)
        f["run"]["status"], f["run"]["conclusion"] = "in_progress", None
        self.assertEqual(re_.check_candidate(ev, f, "ready"), [])
        self.assertTrue(re_.check_candidate(ev, f, "final"))

    def test_foreign_workflow_run_is_rejected(self):
        ev = evidence()
        f = facts(ev)
        f["run"]["path"] = ".github/workflows/other.yml"
        self.assertTrue(re_.check_candidate(ev, f, "ready"))

    def test_digest_drift_and_missing_arch(self):
        ev = evidence()
        f = facts(ev)
        f["images"]["kindling-operator"] = {"digest": C, "platforms": f["images"]["kindling-operator"]["platforms"]}
        self.assertTrue(re_.check_candidate(ev, f, "ready"))
        ev2 = copy.deepcopy(ev)
        del ev2["images"][0]["platforms"]["linux/arm64"]
        self.assertTrue(re_.check_candidate(ev2, facts(ev2), "ready"))

    def test_chart_drift_and_withdrawal(self):
        ev = evidence()
        for key, value in (("chart_digest", B), ("chart_sha256", "2" * 64)):
            f = facts(ev)
            f[key] = value
            self.assertTrue(re_.check_candidate(ev, f, "ready"), key)
        f = facts(ev)
        f["assets"].append(re_.WITHDRAWN)
        self.assertTrue(re_.check_candidate(ev, f, "ready"))

    def test_fetch_candidate_verifies_both_downloads_in_a_clean_directory(self):
        ev = evidence()
        chart = ev["chart"]["asset"]
        files = {chart: b"packaged chart", "candidate.json": json.dumps(ev).encode()}
        files["SHA256SUMS"] = b"".join(
            f"{hashlib.sha256(data).hexdigest()}  {name}\n".encode() for name, data in files.items()
        )
        release = {"assets": [{"name": name} for name in files]}

        def download(repo, asset, dest):
            dest.write_bytes(files[asset["name"]])

        with tempfile.TemporaryDirectory() as d, \
                mock.patch.object(re_, "find_release", return_value=release), \
                mock.patch.object(re_, "download_asset", download):
            fetched, _, digest = re_.fetch_candidate(ev["repository"], ev["tag"], d)
            self.assertEqual(fetched, ev)
            self.assertEqual(digest, hashlib.sha256(files[chart]).hexdigest())
            for name in tuple(files):
                with self.subTest(name=name), mock.patch.dict(files, {name: b""}):
                    with self.assertRaisesRegex(re_.Failure, "SHA256SUMS"):
                        re_.fetch_candidate(ev["repository"], ev["tag"], d)


class Promotion(unittest.TestCase):
    def test_first_promotion_moves_everything(self):
        ev = evidence()
        actions, errors = re_.plan_promotion(ev, "0.3.14", state(ev))
        self.assertEqual(errors, [])
        self.assertEqual(actions, {"chart": True, "images": ["kindling-node-agent", "kindling-operator"], "release": True})

    def test_resume_after_partial_promotion_skips_finished_destinations(self):
        ev = evidence()
        st = state(ev, latest={"kindling-operator": D, "kindling-node-agent": B}, at_version=A,
                   versions=("0.3.14", "0.3.15"))
        actions, errors = re_.plan_promotion(ev, "0.3.14", st)
        self.assertEqual((actions, errors), ({"chart": False, "images": ["kindling-node-agent"], "release": True}, []))

    def test_everything_done_is_a_noop(self):
        ev = evidence()
        st = state(ev, latest={"kindling-operator": D, "kindling-node-agent": E}, at_version=A,
                   release_latest="v0.3.15", prerelease=False)
        self.assertEqual(re_.plan_promotion(ev, "0.3.14", st), ({"chart": False, "images": [], "release": False}, []))
        self.assertEqual(re_.check_promoted(ev, st), [])

    def test_unexpected_prior_stable_fails_each_destination(self):
        ev = evidence()
        _, errors = re_.plan_promotion(ev, "0.3.13", state(ev))
        self.assertTrue(any("chart repository" in e for e in errors))
        self.assertTrue(any("latest GitHub release" in e for e in errors))
        st = state(ev, latest={"kindling-operator": C, "kindling-node-agent": B})
        self.assertTrue(any("kindling-operator:latest" in e for e in re_.plan_promotion(ev, "0.3.14", st)[1]))

    def test_conflicting_stable_chart_and_downgrade(self):
        ev = evidence()
        self.assertTrue(re_.plan_promotion(ev, "0.3.14", state(ev, at_version=C))[1])
        self.assertTrue(re_.plan_promotion(ev, "0.3.15", state(ev))[1])
        self.assertTrue(re_.plan_promotion(ev, "0.4.0", state(ev))[1])

    def test_first_ever_stable(self):
        ev = evidence()
        st = state(ev, latest={"kindling-operator": None, "kindling-node-agent": None},
                   prev={"kindling-operator": None, "kindling-node-agent": None}, versions=(), release_latest=None)
        self.assertEqual(re_.plan_promotion(ev, "none", st)[1], [])

    def test_check_promoted_reports_each_gap(self):
        ev = evidence()
        self.assertEqual(len(re_.check_promoted(ev, state(ev))), 4)

    def test_previous_stable_ignores_non_versions_and_newer(self):
        tags = ["0.3.9", "0.3.14", "0.4.0", "artifacthub.io", "latest"]
        self.assertEqual(re_.previous_stable(tags, "0.3.15"), "0.3.14")
        self.assertEqual(re_.previous_stable(tags, "0.3.9"), "none")


class Images(unittest.TestCase):
    def run_tag(self, existing, created):
        calls = []

        def facts_(repo, tag):
            return existing if not calls else created

        with tempfile.TemporaryDirectory() as d, mock.patch.object(re_, "image_facts", facts_), \
                mock.patch("sys.stderr", new_callable=io.StringIO), \
                mock.patch.object(re_, "run", lambda *a: calls.append(a)):
            args = ["image-tag", "--name", "n", "--repository", "r", "--version", "1.2.3", "--out", f"{d}/o.json",
                    "--expect", f"linux/amd64={B}", "--expect", f"linux/arm64={C}"]
            return re_.main(args), calls

    def test_creates_a_missing_tag_once(self):
        good = {"digest": A, "platforms": {"linux/amd64": B, "linux/arm64": C}}
        code, calls = self.run_tag(None, good)
        self.assertEqual((code, len(calls)), (0, 1))

    def test_existing_tag_with_other_content_is_never_overwritten(self):
        other = {"digest": A, "platforms": {"linux/amd64": D, "linux/arm64": C}}
        code, calls = self.run_tag(other, other)
        self.assertEqual((code, calls), (1, []))

    def test_existing_tag_with_same_content_is_reused(self):
        good = {"digest": A, "platforms": {"linux/amd64": B, "linux/arm64": C}}
        self.assertEqual(self.run_tag(good, good), (0, []))


class PlanCommand(unittest.TestCase):
    """Runs `plan` with every outside read replaced, checking what it writes and when it refuses."""

    pins = {"model-loader": "0.3.2", "mentatd": "0.29.0", "tessera": "0.7.7", "kindling-crate": "v0.4.6"}

    def plan(self, st, facts_edit=None, dep_prerelease=False):
        ev = evidence()
        ev["compatibility"]["dependencies"] = re_.check_deps(self.pins, self.dep(False), False)[0]
        f = facts(ev)
        if facts_edit:
            facts_edit(f)
        with tempfile.TemporaryDirectory() as d, \
                mock.patch.dict(os.environ, GITHUB_STEP_SUMMARY=f"{d}/summary.md"), \
                mock.patch("sys.stdout", new_callable=io.StringIO), \
                mock.patch("sys.stderr", new_callable=io.StringIO), \
                mock.patch.object(re_, "fetch_candidate", lambda *a: (ev, {"id": 99, "assets": []}, "1" * 64)), \
                mock.patch.object(re_, "gather_facts", lambda *a: f), \
                mock.patch.object(re_, "lookup_dependency", self.dep(dep_prerelease)), \
                mock.patch.object(re_, "read_pins", lambda *a: self.pins), \
                mock.patch.object(re_, "stable_state", lambda *a: st(ev)), \
                mock.patch.object(re_, "run", lambda *a: b"abc1234 fix: thing\n"):
            code = re_.main(["plan", "--repo", "kindlingai/kindling-operator", "--version", "0.3.15",
                             "--expected-previous", "0.3.14", "--dir", d, "--root", "."])
            if code == 0:
                summary = Path(d, "summary.md").read_text()
                self.assertEqual(summary.count("## Promote kindling-operator 0.3.14 -> 0.3.15"), 1)
                self.assertIn("abc1234 fix: thing", summary)
            plan = Path(d, "plan.json")
            return code, plan.read_text() if plan.exists() else None

    @staticmethod
    def dep(prerelease):
        return lambda name, version: {"digest": A, "platforms": {p: B for p in re_.PLATFORMS},
                                      "release": {"draft": False, "prerelease": prerelease}}

    def test_writes_the_plan_after_verification(self):
        code, plan = self.plan(state)
        self.assertEqual(code, 0)
        self.assertIn('"release_id": 99', plan)

    def test_refuses_before_writing_when_canary_did_not_pass(self):
        def edit(f):
            f["jobs"]["Canary"] = "failure"
        self.assertEqual(self.plan(state, edit), (1, None))

    def test_refuses_when_a_dependency_is_still_a_prerelease(self):
        self.assertEqual(self.plan(state, dep_prerelease=True), (1, None))

    def test_refuses_when_stable_is_not_where_the_owner_expected(self):
        self.assertEqual(self.plan(lambda ev: state(ev, release_latest="v0.3.13")), (1, None))


class Notes(unittest.TestCase):
    def test_block_is_replaced_not_duplicated(self):
        block = re_.notes_block(evidence())
        once = re_.merge_notes("## v\n\n- fix", block)
        self.assertEqual(re_.merge_notes(once, block), once)
        self.assertEqual(once.count("kindling-operator-artifacts:start"), 1)


if __name__ == "__main__":
    unittest.main()
