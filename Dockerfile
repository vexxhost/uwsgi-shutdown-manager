# syntax=docker/dockerfile:1
FROM rust:1.86-alpine@sha256:661d708cc863ce32007cf46807a72062a80d2944a6fae9e0d83742d2e04d5375 AS builder
RUN apk add --no-cache musl-dev
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY src ./src
COPY crates ./crates
RUN cargo build --release --locked --bin uwsgi-shutdown-manager

FROM scratch
COPY --from=builder /src/target/release/uwsgi-shutdown-manager /uwsgi-shutdown-manager
ENTRYPOINT ["/uwsgi-shutdown-manager"]
