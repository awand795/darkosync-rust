# syntax=docker/dockerfile:1.4
FROM rust:slim-bookworm AS builder
WORKDIR /app
ENV CARGO_BUILD_JOBS=2

# Cache dependencies first
COPY Cargo.toml ./
RUN mkdir -p src && echo "fn main() {}" > src/main.rs
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/app/target \
    RUSTFLAGS="-A warnings" cargo build --release && rm -rf src

# Build actual source
COPY src ./src
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/app/target \
    touch src/main.rs && \
    cargo build --release && \
    cp /app/target/release/darkosync-rust /darkosync-rust

FROM debian:bookworm-slim
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates curl openssh-client sshpass && rm -rf /var/lib/apt/lists/*
WORKDIR /app
COPY --from=builder /darkosync-rust /app/darkosync-rust
EXPOSE 8081
CMD ["/app/darkosync-rust"]
