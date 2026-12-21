# syntax=docker/dockerfile:1
FROM rust:1.86-alpine AS builder
RUN apk add --no-cache musl-dev
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY src ./src
COPY crates ./crates
RUN cargo build --release --locked --bin uwsgi-shutdown-manager

FROM scratch
COPY --from=builder /src/target/release/uwsgi-shutdown-manager /uwsgi-shutdown-manager
ENTRYPOINT ["/uwsgi-shutdown-manager"]
