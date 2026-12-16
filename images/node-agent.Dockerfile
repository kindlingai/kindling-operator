FROM rust:1.99-trixie AS build
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY crates crates
RUN cargo build --locked --release -p kindling-node-agent

FROM ghcr.io/kindlingai/tessera:0.8.3
COPY --from=build /src/target/release/kindling-node-agent /usr/local/bin/
ENTRYPOINT ["/usr/local/bin/kindling-node-agent"]
