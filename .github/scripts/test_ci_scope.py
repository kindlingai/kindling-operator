import unittest

from ci_scope import scope


class ScopeTests(unittest.TestCase):
    def test_release_fix_needs_no_build(self):
        self.assertEqual(scope([".github/workflows/release.yml", ".github/workflows/promote.yml",
                                ".github/workflows/bump-cli.yml", "docs/releases.md"]), "light")

    def test_chart_still_runs_with_docs(self):
        self.assertEqual(scope(["charts/kindling-operator/values.yaml", "README.md"]), "chart")
        self.assertEqual(scope(["hack/e2e/infra.sh"]), "chart")

    def test_full_checks_win_in_either_order(self):
        for path in ("crates/operator/src/main.rs", "charts/kindling-operator/templates/crds/kindlingnodes.yaml",
                     "images/node-agent.Dockerfile", "unknown"):
            with self.subTest(path=path):
                self.assertEqual(scope(["docs/install.md", path]), "full")
                self.assertEqual(scope([path, "charts/kindling-operator/values.yaml"]), "full")
