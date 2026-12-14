# e2e only: the node agent on top of the fake tesserax, so `tesserax machine` works on kind
# nodes without a GPU. Build context is the repo root.
ARG FAKE_ENGINE_IMAGE
FROM rust:1-bookworm AS build
WORKDIR /src
COPY . .
RUN cargo build --locked --release -p kindling-node-agent --features kind-e2e

FROM ${FAKE_ENGINE_IMAGE}
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates libssl3t64 && rm -rf /var/lib/apt/lists/*
COPY --from=build /src/target/release/kindling-node-agent /usr/local/bin/kindling-node-agent
ENTRYPOINT ["kindling-node-agent"]
