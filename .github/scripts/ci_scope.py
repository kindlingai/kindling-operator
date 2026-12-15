"""Only skip builds when the entire diff is known not to affect them."""
import os
import subprocess
import sys


def scope(paths):
    result = "light"
    for path in paths:
        if path.startswith("docs/") or path in {
            "README.md", "CHANGELOG.md",
            ".github/workflows/release.yml", ".github/workflows/promote.yml",
            ".github/workflows/artifacthub.yml", ".github/workflows/pr-title.yml",
            ".github/scripts/release_evidence.py", ".github/scripts/test_release_evidence.py",
        }:
            continue
        # crdgen --check is part of the Rust job.
        if path.startswith("charts/kindling-operator/templates/crds/"):
            return "full"
        if path.startswith(("charts/", "hack/e2e/", ".github/actions/setup-helm/")):
            result = "chart"
        else:
            return "full"
    return result


if __name__ == "__main__":
    # Keep both sides of renames. A multi-commit push can exceed the shallow checkout.
    diff = subprocess.run(
        ["git", "diff", "--name-only", "--no-renames", "-z", sys.argv[1], "HEAD", "--"],
        stdout=subprocess.PIPE,
    )
    print("full" if diff.returncode else scope(os.fsdecode(diff.stdout).rstrip("\0").split("\0")))
