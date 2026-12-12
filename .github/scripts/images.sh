#!/usr/bin/env bash
# Prints the container images this repo ships as a JSON array for a workflow matrix.
# The gateway is included once its crate exists.
set -euo pipefail
cd "$(dirname "$0")/../.."
gateway=false
[ -f crates/gateway/Cargo.toml ] && gateway=true
jq -cn --argjson gateway "$gateway" '
  [{name: "kindling-operator", file: "images/operator.Dockerfile"},
   {name: "kindling-node-agent", file: "images/node-agent.Dockerfile"}]
  + (if $gateway then [{name: "kindling-gateway", file: "images/gateway.Dockerfile"}] else [] end)'
