# syntax=docker/dockerfile:1.4
FROM lukemathwalker/cargo-chef:latest-rust-1-slim-bookworm AS chef
WORKDIR /app
RUN apt-get update && apt-get install -y --no-install-recommends lld && rm -rf /var/lib/apt/lists/*
ENV CARGO_BUILD_JOBS=1
ENV RUSTFLAGS="-C link-arg=-fuse-ld=lld"

FROM chef AS planner
COPY Cargo.toml Cargo.loc[k] ./
COPY src ./src
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    cargo chef prepare --recipe-path recipe.json

FROM chef AS cacher
COPY --from=planner /app/recipe.json recipe.json
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    cargo chef cook --release --recipe-path recipe.json

FROM cacher AS builder
COPY Cargo.toml ./
COPY src ./src
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    cargo build --release --bin darkosync-rust && \
    cp /app/target/release/darkosync-rust /darkosync-rust

FROM debian:bookworm-slim
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates curl openssh-client sshpass autossh && rm -rf /var/lib/apt/lists/*
WORKDIR /app
COPY --from=builder /darkosync-rust /app/darkosync-rust
EXPOSE 8081
CMD ["/app/darkosync-rust"]
