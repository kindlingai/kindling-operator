#!/usr/bin/env bash
# The workspace version, Cargo.lock members, chart version and chart appVersion must agree
# (release-please bumps them together). With an argument, they must also equal it (a release tag
# without its leading v).
set -euo pipefail
cd "$(dirname "$0")/../.."
crate=$(sed -n '/^\[workspace\.package\]/,/^\[/s/^version = "\(.*\)"/\1/p' Cargo.toml)
chart=$(sed -n 's/^version: \([^ ]*\).*/\1/p' charts/kindling-operator/Chart.yaml)
app=$(sed -n 's/^appVersion: \([^ ]*\).*/\1/p' charts/kindling-operator/Chart.yaml)
echo "Cargo.toml $crate, chart $chart, appVersion $app"
if [[ -z "$crate" || "$crate" != "$chart" || "$crate" != "$app" ]]; then
  echo "::error::versions disagree"
  exit 1
fi
[ -z "${1:-}" ] || [ "$1" = "$crate" ] || { echo "::error::expected version $1, found $crate"; exit 1; }
# A package with a source line is a dependency, not a workspace member.
awk -v want="\"$crate\"" '/^name = "kindling-/ { n = $3; getline; v = $3; getline; if ($1 != "source" && v != want) { print "::error::Cargo.lock " n " is " v; bad = 1 } } END { exit bad }' Cargo.lock
