#!/usr/bin/env python3
"""Candidate evidence and verified promotion for kindling-operator releases.

release.yml stages a candidate (images by digest, chart in a non-default OCI repository) and
writes `candidate.json` plus `SHA256SUMS` to the draft GitHub release. promote.yml reads them back,
re-checks every fact against GitHub and the registry, and moves only the existing digests.

Subcommands: deps, image-tag, candidate, verify, plan, check-promoted, previous, notes.
Run with --help for each. The pure functions at the top are covered by test_release_evidence.py.
"""
import argparse
import hashlib
import json
import os
import re
import subprocess
import sys
from pathlib import Path

REGISTRY = "ghcr.io/kindlingai"
STABLE_CHART = f"{REGISTRY}/charts/kindling-operator"
CANARY_CHART = f"{REGISTRY}/charts-canary/kindling-operator"
PLATFORMS = ("linux/amd64", "linux/arm64")
ASSETS = ("candidate.json", "SHA256SUMS")
WITHDRAWN = "WITHDRAWN"
# image name in values.yaml / the node-agent Dockerfile -> repository that releases it
DEPENDENCIES = {
    "model-loader": "kindlingai/model-loader",
    "mentatd": "kindlingai/mentat",
    "tessera": "kindlingai/tessera",
}
SEMVER = re.compile(r"\d+\.\d+\.\d+")


class Failure(Exception):
    pass


# ---------------------------------------------------------------- pure helpers


def vkey(version):
    if not SEMVER.fullmatch(version):
        raise Failure(f"not X.Y.Z: {version}")
    return tuple(int(p) for p in version.split("."))


def sha256_bytes(data):
    return "sha256:" + hashlib.sha256(data).hexdigest()


def sha256_file(path):
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for block in iter(lambda: f.read(1 << 20), b""):
            h.update(block)
    return h.hexdigest()


def platforms_of(index):
    if "manifests" not in index:
        raise Failure("image is not a multi-platform index")
    return {
        f"{m['platform']['os']}/{m['platform']['architecture']}": m["digest"]
        for m in index["manifests"]
        if m.get("platform", {}).get("os") != "unknown"
    }


def parse_pins(values, dockerfile, cargo):
    """Dependency versions pinned in the chart and the node-agent image, and the kindling crate tag."""
    found = {}
    for text in (values, dockerfile):
        for name, version in re.findall(rf"{re.escape(REGISTRY)}/({'|'.join(DEPENDENCIES)}):(\d+\.\d+\.\d+)", text):
            found.setdefault(name, set()).add(version)
    for name in DEPENDENCIES:
        if len(found.get(name, ())) != 1:
            raise Failure(f"{name} must be pinned to exactly one version, found {sorted(found.get(name, ()))}")
    crate = re.search(r'^kindling = \{ git = "https://github.com/kindlingai/cli", tag = "(v\d[^"]*)"', cargo, re.M)
    if not crate:
        raise Failure("the kindling dependency is not pinned to a released tag")
    pins = {name: next(iter(v)) for name, v in found.items()}
    pins["kindling-crate"] = crate.group(1)
    return pins


def check_deps(pins, lookup, stable):
    """lookup(name, version) -> {digest, platforms, release: {draft, prerelease} | None}."""
    errors, resolved = [], {}
    for name, repo in DEPENDENCIES.items():
        info = lookup(name, pins[name])
        resolved[name] = {"version": pins[name], "digest": info["digest"], "platforms": info["platforms"], "release": repo}
        missing = [p for p in PLATFORMS if p not in info["platforms"]]
        if missing:
            errors.append(f"{name} {pins[name]} has no image for {', '.join(missing)}")
        rel = info["release"]
        if rel is None or rel["draft"]:
            errors.append(f"{name} {pins[name]} has no published release in {repo}")
        elif stable and rel["prerelease"]:
            errors.append(f"{name} {pins[name]} is still a prerelease in {repo}")
    crate = lookup("kindling-crate", pins["kindling-crate"])["release"]
    if crate is None or crate["draft"] or (stable and crate["prerelease"]):
        errors.append(f"kindling crate {pins['kindling-crate']} is not a stable release of kindlingai/cli")
    resolved["kindling-crate"] = {"version": pins["kindling-crate"], "release": "kindlingai/cli"}
    return resolved, errors


def required_jobs(images, final):
    jobs = ["Setup", "Test", "Dependencies", "Chart", "Candidate",
            "Packaged smoke / chart", *(f"Packaged smoke / images / {p.split('/')[1]}" for p in PLATFORMS)]
    for name in images:
        jobs.append(f"Merge / {name}")
        jobs += [f"Build / {name} / {p.split('/')[1]}" for p in PLATFORMS]
    return jobs + (["Candidate ready", "Canary"] if final else [])


def build_candidate(repo, tag, commit, run, chart, images, deps, kube):
    names = sorted(i["name"] for i in images)
    return {
        "schema": 1,
        "repository": repo,
        "tag": tag,
        "version": tag[1:],
        "commit": commit,
        "run": run,
        "chart": chart,
        "images": sorted(images, key=lambda i: i["name"]),
        "compatibility": {"kubernetes": kube, "platforms": list(PLATFORMS), "dependencies": deps},
        "required_jobs": required_jobs(names, False),
    }


def sums_text(files):
    return "".join(f"{sha256_file(p)}  {Path(p).name}\n" for p in files)


def check_sums(directory, sums):
    errors = []
    for line in sums.splitlines():
        digest, _, name = line.partition("  ")
        path = Path(directory) / name
        if not path.is_file() or sha256_file(path) != digest:
            errors.append(f"SHA256SUMS does not match {name}")
    return errors


def check_candidate(ev, facts, mode):
    """Compare the evidence with facts re-read from GitHub and the registry.

    mode: "assets" skips job conclusions (the candidate job itself is still running), "ready" requires
    every job before Candidate ready, "final" also requires Candidate ready, Canary and a green run.
    """
    e = []
    version = ev.get("version", "")
    if ev.get("schema") != 1:
        e.append("unknown evidence schema")
    if ev.get("repository") != facts["repository"]:
        e.append(f"evidence is for {ev.get('repository')}, not {facts['repository']}")
    if ev.get("tag") != f"v{version}" or not SEMVER.fullmatch(version):
        e.append("tag and version disagree")
    if ev.get("commit") != facts["tag_commit"]:
        e.append(f"tag {ev.get('tag')} is at {facts['tag_commit']}, evidence says {ev.get('commit')}")
    if facts["main_status"] not in ("identical", "behind"):
        e.append("the tagged commit is not on main")
    run, fr = ev.get("run", {}), facts["run"]
    if run.get("id") != fr["id"] or fr["path"] != ".github/workflows/release.yml" or fr["event"] != "push" \
            or fr["head_sha"] != ev.get("commit") or fr["head_branch"] != ev.get("tag"):
        e.append("the producer run is not this repository's release workflow on the tagged commit")
    if not 1 <= run.get("attempt", 0) <= fr["run_attempt"]:
        e.append("evidence names a run attempt that does not exist")
    if mode == "final" and (fr["status"] != "completed" or fr["conclusion"] != "success"):
        e.append(f"producer run is {fr['status']}/{fr['conclusion']}")
    names = [i["name"] for i in ev.get("images", [])]
    if not {"kindling-operator", "kindling-node-agent"} <= set(names):
        e.append("evidence lacks the operator or node-agent image")
    for job in required_jobs(names, mode == "final") if mode != "assets" else ():
        if facts["jobs"].get(job) != "success":
            e.append(f"job '{job}' is {facts['jobs'].get(job, 'missing')}")
    if ev.get("required_jobs") != required_jobs(names, False):
        e.append("evidence lists a different set of required jobs")
    for img in ev.get("images", []):
        live = facts["images"].get(img["name"])
        if set(img["platforms"]) != set(PLATFORMS):
            e.append(f"{img['name']} evidence does not cover {', '.join(PLATFORMS)}")
        if live != {"digest": img["digest"], "platforms": img["platforms"]}:
            e.append(f"{img['name']}:{version} no longer matches the recorded digests")
    chart = ev.get("chart", {})
    if facts["chart_digest"] != chart.get("digest"):
        e.append(f"staged chart is {facts['chart_digest']}, evidence says {chart.get('digest')}")
    if facts["chart_sha256"] != chart.get("sha256"):
        e.append("the release chart asset differs from the recorded checksum")
    if WITHDRAWN in facts["assets"]:
        e.append("the candidate is withdrawn")
    return e


def plan_promotion(ev, prev, state):
    """Decide which destinations still have to move. state is read live; prev is 'none' or X.Y.Z."""
    errors, actions = [], {"chart": False, "images": [], "release": False}
    version = ev["version"]
    if prev != "none" and vkey(version) <= vkey(prev):
        errors.append(f"{version} is not newer than the expected stable {prev}")
    chart = state["chart"]
    if chart["at_version"] == ev["chart"]["digest"]:
        pass
    elif chart["at_version"] is not None:
        errors.append(f"stable chart {version} already exists with different content")
    else:
        top = max(chart["versions"], key=vkey, default="none")
        if top != prev:
            errors.append(f"stable chart repository is at {top}, expected {prev}")
        actions["chart"] = True
    for img in ev["images"]:
        s = state["images"][img["name"]]
        if s["latest"] == img["digest"]:
            continue
        if s["latest"] != s["prev"]:
            errors.append(f"{img['name']}:latest is {s['latest']}, expected the digest of {prev}")
        actions["images"].append(img["name"])
    rel = state["release"]
    want = None if prev == "none" else f"v{prev}"
    if rel["prerelease"] or rel["latest_tag"] != ev["tag"]:
        if rel["latest_tag"] not in (want, ev["tag"]):
            errors.append(f"latest GitHub release is {rel['latest_tag']}, expected {want}")
        actions["release"] = True
    return actions, errors


def check_promoted(ev, state):
    e = []
    if state["chart"]["at_version"] != ev["chart"]["digest"]:
        e.append("stable chart does not carry the candidate digest")
    for img in ev["images"]:
        if state["images"][img["name"]]["latest"] != img["digest"]:
            e.append(f"{img['name']}:latest does not carry the candidate digest")
    if state["release"]["prerelease"] or state["release"]["latest_tag"] != ev["tag"]:
        e.append("the GitHub release is not the latest stable release")
    return e


def previous_stable(tags, version):
    older = [t for t in tags if SEMVER.fullmatch(t) and vkey(t) < vkey(version)]
    return max(older, key=vkey, default="none")


def render_diff(ev, prev, state, pins_prev, pins_new, commits):
    lines = [f"## Promote kindling-operator {prev} -> {ev['version']}", "",
             f"Commit `{ev['commit']}`, producer run {ev['run']['id']} attempt {ev['run']['attempt']}", "",
             f"Chart `{ev['chart']['digest']}`", ""]
    lines += ["| Image | Current latest | Candidate |", "|---|---|---|"]
    for img in ev["images"]:
        lines.append(f"| {img['name']} | `{state['images'][img['name']]['latest']}` | `{img['digest']}` |")
    changed = [f"- {k}: {pins_prev.get(k, 'none')} -> {v}" for k, v in sorted(pins_new.items()) if pins_prev.get(k) != v]
    lines += ["", "Pinned dependencies:", *(changed or ["- unchanged"]), "", "Commits:", *(commits or ["- none"])]
    return "\n".join(lines) + "\n"


def merge_notes(body, block):
    pattern = re.compile(r"<!-- kindling-operator-artifacts:start -->.*?<!-- kindling-operator-artifacts:end -->", re.S)
    if pattern.search(body):
        return pattern.sub(lambda _: block, body, count=1)
    return (body.rstrip() + "\n\n" if body.strip() else "") + block + "\n"


def notes_block(ev):
    lines = ["<!-- kindling-operator-artifacts:start -->", "### Artifacts", "",
             f"- Helm chart: `{STABLE_CHART} --version {ev['version']}` after promotion; candidate at "
             f"`{CANARY_CHART}@{ev['chart']['digest']}` (commit `{ev['commit']}`)"]
    lines += [f"- Container image (`linux/amd64`, `linux/arm64`): `{i['repository']}:{ev['version']}@{i['digest']}`"
              for i in ev["images"]]
    return "\n".join(lines + ["<!-- kindling-operator-artifacts:end -->"])


# ------------------------------------------------------------------- I/O layer


def run(*cmd, stdin=None):
    try:
        p = subprocess.run(cmd, input=stdin, capture_output=True)
    except FileNotFoundError:
        raise Failure(f"{cmd[0]} is not installed") from None
    if p.returncode:
        raise Failure(f"{' '.join(cmd[:4])} failed: {p.stderr.decode(errors='replace').strip()}")
    return p.stdout


def gh(path, *args):
    return json.loads(run("gh", "api", path, *args))


def gh_pages(path):
    return [x for page in gh(path, "--paginate", "--slurp") for x in (page if isinstance(page, list) else [page])]


def gh_optional(path):
    try:
        return gh(path)
    except Failure as err:
        if "404" in str(err) or "Not Found" in str(err):
            return None
        raise


def manifest(ref):
    """(digest, parsed manifest) or None when the tag does not exist."""
    try:
        raw = run("docker", "buildx", "imagetools", "inspect", "--raw", ref)
    except Failure as err:
        if re.search(r"not found|MANIFEST_UNKNOWN|404", str(err), re.I):
            return None
        raise
    return sha256_bytes(raw), json.loads(raw)


def oras_digest(ref):
    try:
        return run("oras", "resolve", ref).decode().strip()
    except Failure as err:
        if re.search(r"not found|404|MANIFEST_UNKNOWN", str(err), re.I):
            return None
        raise


def oras_tags(repo):
    try:
        return run("oras", "repo", "tags", repo).decode().split()
    except Failure as err:
        if re.search(r"not found|404|NAME_UNKNOWN", str(err), re.I):
            return []
        raise


def image_facts(repo, tag):
    m = manifest(f"{repo}:{tag}")
    return None if m is None else {"digest": m[0], "platforms": platforms_of(m[1])}


def find_release(repo, tag):
    for r in gh_pages(f"repos/{repo}/releases?per_page=100"):
        if r["tag_name"] == tag:
            return r
    raise Failure(f"no release for {tag}")


def download_asset(repo, asset, dest):
    with open(dest, "wb") as f:
        f.write(run("gh", "api", "-H", "Accept: application/octet-stream", f"repos/{repo}/releases/assets/{asset['id']}"))


def lookup_dependency(name, version):
    if name == "kindling-crate":
        repo, tag, info = "kindlingai/cli", version, None
    else:
        repo, tag, info = DEPENDENCIES[name], f"v{version}", image_facts(f"{REGISTRY}/{name}", version)
    rel = gh_optional(f"repos/{repo}/releases/tags/{tag}")
    info = info or {"digest": None, "platforms": {}}
    return {**info, "release": None if rel is None else {"draft": rel["draft"], "prerelease": rel["prerelease"]}}


def read_pins(root, at=None):
    def read(path):
        if at:
            return run("git", "-C", str(root), "show", f"{at}:{path}").decode()
        return (Path(root) / path).read_text()
    return parse_pins(read("charts/kindling-operator/values.yaml"), read("images/node-agent.Dockerfile"), read("Cargo.toml"))


def fetch_candidate(repo, tag, directory):
    rel = find_release(repo, tag)
    directory = Path(directory)
    directory.mkdir(parents=True, exist_ok=True)
    assets = {a["name"]: a for a in rel["assets"]}
    for name in ASSETS:
        if name not in assets:
            raise Failure(f"release {tag} has no {name}")
        download_asset(repo, assets[name], directory / name)
    errors = check_sums(directory, (directory / "SHA256SUMS").read_text())
    if errors:
        raise Failure("; ".join(errors))
    ev = json.loads((directory / "candidate.json").read_text())
    chart_file = directory / ev["chart"]["asset"]
    if ev["chart"]["asset"] not in assets:
        raise Failure(f"release {tag} has no {ev['chart']['asset']}")
    download_asset(repo, assets[ev["chart"]["asset"]], chart_file)
    return ev, rel, sha256_file(chart_file)


def gather_facts(ev, rel, chart_sha, repo):
    tag, version = ev["tag"], ev["version"]
    run_id = ev["run"]["id"]
    r = gh(f"repos/{repo}/actions/runs/{run_id}")
    jobs = {j["name"]: j["conclusion"] for page in gh_pages(f"repos/{repo}/actions/runs/{run_id}/jobs?filter=latest&per_page=100")
            for j in (page["jobs"] if "jobs" in page else [page])}
    commit = gh(f"repos/{repo}/commits/refs/tags/{tag}")["sha"]
    return {
        "repository": repo,
        "tag_commit": commit,
        "main_status": gh(f"repos/{repo}/compare/main...{commit}")["status"],
        # the API reports "<file>@<ref>" for runs outside the default branch
        "run": {"id": r["id"], "path": r["path"].split("@")[0], "event": r["event"], "head_sha": r["head_sha"],
                "head_branch": r["head_branch"], "run_attempt": r["run_attempt"], "status": r["status"],
                "conclusion": r["conclusion"]},
        "jobs": jobs,
        "images": {i["name"]: image_facts(i["repository"], version) for i in ev["images"]},
        "chart_digest": oras_digest(f"{CANARY_CHART}:{version}"),
        "chart_sha256": chart_sha,
        "assets": [a["name"] for a in rel["assets"]],
    }


def stable_state(ev, prev, repo):
    version = ev["version"]
    images = {i["name"]: {"latest": (image_facts(i["repository"], "latest") or {}).get("digest"),
                          "prev": (image_facts(i["repository"], prev) or {}).get("digest") if prev != "none" else None}
              for i in ev["images"]}
    latest = gh_optional(f"repos/{repo}/releases/latest")
    rel = find_release(repo, ev["tag"])
    return {
        "chart": {"at_version": oras_digest(f"{STABLE_CHART}:{version}"), "versions": [t for t in oras_tags(STABLE_CHART) if SEMVER.fullmatch(t)]},
        "images": images,
        "release": {"prerelease": rel["prerelease"], "latest_tag": latest["tag_name"] if latest else None},
    }


# -------------------------------------------------------------------- commands


def cmd_deps(a):
    pins = read_pins(a.root)
    resolved, errors = check_deps(pins, lookup_dependency, a.stable)
    if errors:
        raise Failure("; ".join(errors))
    Path(a.out).write_text(json.dumps({"pins": pins, "resolved": resolved}, indent=2, sort_keys=True) + "\n")


def cmd_image_tag(a):
    expect = dict(p.split("=", 1) for p in a.expect)
    ref = f"{a.repository}:{a.version}"
    live = image_facts(a.repository, a.version)
    if live is None:
        run("docker", "buildx", "imagetools", "create", "-t", ref, *(f"{a.repository}@{d}" for d in expect.values()))
        live = image_facts(a.repository, a.version)
    if live is None or live["platforms"] != expect:
        raise Failure(f"{ref} does not hold exactly the built platforms: {live}")
    record = {"name": a.name, "repository": a.repository, **live}
    Path(a.out).write_text(json.dumps(record, indent=2, sort_keys=True) + "\n")


def cmd_candidate(a):
    out = Path(a.out)
    images = [json.loads(p.read_text()) for p in sorted(Path(a.images).glob("image-*.json"))]
    deps = json.loads(Path(a.deps).read_text())
    chart = Path(a.chart)
    chart_info = {"asset": chart.name, "sha256": sha256_file(chart), "digest": a.chart_digest,
                  "canary": f"{CANARY_CHART}:{a.tag[1:]}", "stable": f"{STABLE_CHART}:{a.tag[1:]}"}
    ev = build_candidate(a.repo, a.tag, a.commit, {"id": a.run_id, "attempt": a.attempt, "workflow": a.workflow},
                         chart_info, images, deps["resolved"], a.kube)
    out.mkdir(parents=True, exist_ok=True)
    (out / "candidate.json").write_text(json.dumps(ev, indent=2, sort_keys=True) + "\n")
    (out / "SHA256SUMS").write_text(sums_text([chart, out / "candidate.json"]))


def verified(a, mode):
    ev, rel, chart_sha = fetch_candidate(a.repo, a.tag, a.dir)
    errors = check_candidate(ev, gather_facts(ev, rel, chart_sha, a.repo), mode)
    if getattr(a, "run_id", None) and ev["run"]["id"] != a.run_id:
        errors.append(f"candidate belongs to run {ev['run']['id']}, not {a.run_id}")
    if errors:
        raise Failure("\n".join(errors))
    return ev, rel


def cmd_verify(a):
    verified(a, a.mode)
    print(f"candidate {a.tag} verified")


def cmd_plan(a):
    a.tag = f"v{a.version}"
    ev, rel = verified(a, "final")
    version = ev["version"]
    if a.version != version:
        raise Failure("requested version and evidence disagree")
    resolved, errors = check_deps(read_pins(a.root, ev["commit"]), lookup_dependency, True)
    for name, was in ev["compatibility"]["dependencies"].items():
        if resolved[name] != was:
            errors.append(f"{name} no longer resolves to the recorded dependency")
    if errors:
        raise Failure("; ".join(errors))
    state = stable_state(ev, a.expected_previous, a.repo)
    actions, errors = plan_promotion(ev, a.expected_previous, state)
    prev = a.expected_previous
    pins_prev = read_pins(a.root, f"v{prev}") if prev != "none" else {}
    commits = run("git", "-C", a.root, "log", "--format=- %h %s", f"v{prev}..{ev['commit']}").decode().splitlines() if prev != "none" else []
    text = render_diff(ev, prev, state, pins_prev, read_pins(a.root, ev["commit"]), commits)
    print(text)
    if os.environ.get("GITHUB_STEP_SUMMARY"):
        with open(os.environ["GITHUB_STEP_SUMMARY"], "a") as f:
            f.write(text)
    if errors:
        raise Failure("\n".join(errors))
    Path(a.dir, "plan.json").write_text(json.dumps({**actions, "release_id": rel["id"], "images_all": [i["name"] for i in ev["images"]]}))


def cmd_check_promoted(a):
    ev, _, _ = fetch_candidate(a.repo, f"v{a.version}", a.dir)
    errors = check_promoted(ev, stable_state(ev, a.expected_previous, a.repo))
    if errors:
        raise Failure("\n".join(errors))
    print(f"{a.version} is stable in every destination")


def cmd_previous(a):
    print(previous_stable(oras_tags(STABLE_CHART), a.version))


def cmd_notes(a):
    ev = json.loads(Path(a.candidate).read_text())
    body = Path(a.body).read_text()
    Path(a.out).write_text(merge_notes(body, notes_block(ev)))


def main(argv=None):
    p = argparse.ArgumentParser(description=__doc__)
    sub = p.add_subparsers(dest="cmd", required=True)

    def add(name, fn, *args, **kw):
        s = sub.add_parser(name)
        s.set_defaults(fn=fn)
        for arg in args:
            s.add_argument(f"--{arg}", **kw.get(arg, {"required": True}))
        return s

    add("deps", cmd_deps, "root", "out").add_argument("--stable", action="store_true")
    s = add("image-tag", cmd_image_tag, "name", "repository", "version", "out")
    s.add_argument("--expect", action="append", required=True, help="linux/amd64=sha256:...")
    add("candidate", cmd_candidate, "repo", "tag", "commit", "run-id", "attempt", "workflow", "chart", "chart-digest",
        "images", "deps", "out", "kube", **{"run-id": {"required": True, "type": int}, "attempt": {"required": True, "type": int}})
    s = add("verify", cmd_verify, "repo", "tag", "dir")
    s.add_argument("--mode", choices=["assets", "ready", "final"], required=True)
    s.add_argument("--run-id", type=int, help="the candidate must have been written by this run")
    add("plan", cmd_plan, "repo", "version", "expected-previous", "dir", "root")
    add("check-promoted", cmd_check_promoted, "repo", "version", "expected-previous", "dir")
    add("previous", cmd_previous, "version")
    add("notes", cmd_notes, "candidate", "body", "out")
    a = p.parse_args(argv)
    try:
        a.fn(a)
    except Failure as err:
        print(f"::error::{err}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
