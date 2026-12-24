# syntax=docker/dockerfile:1

FROM rust:1-bookworm AS builder
RUN apt-get update && apt-get install -y --no-install-recommends libclang-dev && rm -rf /var/lib/apt/lists/*
WORKDIR /app
# Dependency cache: manifest-only first, then the real sources.
COPY Cargo.toml Cargo.lock* ./
COPY crates/ crates/
RUN cargo build --release --bin tmb-server

FROM debian:bookworm-slim
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates && rm -rf /var/lib/apt/lists/*
COPY --from=builder /app/target/release/tmb-server /usr/local/bin/tmb-server
EXPOSE 9099
ENTRYPOINT ["tmb-server"]
