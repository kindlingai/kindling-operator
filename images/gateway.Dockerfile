FROM rust:1.99-trixie AS build
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY crates crates
RUN cargo build --locked --release -p kindling-gateway

FROM gcr.io/distroless/cc-debian13:nonroot
COPY --from=build /src/target/release/kindling-gateway /usr/local/bin/
ENTRYPOINT ["/usr/local/bin/kindling-gateway"]
