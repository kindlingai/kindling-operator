# e2e only: a fake tesserax. Build context is the repo root.
FROM rust:1-bookworm AS build
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY crates/fake-engine crates/fake-engine
# Only this crate is built; the workspace glob is narrowed so other members need not exist.
RUN sed -i 's|members = \["crates/\*"\]|members = ["crates/fake-engine"]|' Cargo.toml \
 && cargo build --release -p kindling-fake-engine

# CI builds on Ubuntu 24.04, which has a newer glibc than bookworm.
FROM debian:trixie-slim
COPY --from=build /src/target/release/fake-tesserax /usr/local/bin/tesserax
COPY --from=build /src/target/release/fake-tesserax /usr/local/bin/fake-tesserax
ENTRYPOINT ["tesserax"]
