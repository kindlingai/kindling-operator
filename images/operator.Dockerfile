FROM rust:1.99-trixie AS build
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY crates crates
RUN cargo build --locked --release -p kindling-operator

FROM gcr.io/distroless/cc-debian13:nonroot
COPY --from=build /src/target/release/kindling-operator /usr/local/bin/
ENTRYPOINT ["/usr/local/bin/kindling-operator"]
