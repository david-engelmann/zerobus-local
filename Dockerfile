FROM rust:1-bookworm AS builder

RUN apt-get update && apt-get install -y --no-install-recommends \
    protobuf-compiler \
    libprotobuf-dev \
    cmake \
    pkg-config \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app
COPY Cargo.toml Cargo.lock rust-toolchain.toml README.md LICENSE NOTICE ./
COPY crates ./crates
COPY examples ./examples
COPY tests ./tests

RUN cargo build --release --bin zerobusd

FROM debian:bookworm-slim AS runtime

LABEL org.opencontainers.image.title="zerobusd" \
      org.opencontainers.image.description="MinIO-style local ingest daemon wire-compatible with Databricks Zerobus Ingest, landing real ACID Delta Lake tables offline." \
      org.opencontainers.image.url="https://github.com/david-engelmann/zerobus-local" \
      org.opencontainers.image.source="https://github.com/david-engelmann/zerobus-local" \
      org.opencontainers.image.licenses="MIT"

RUN apt-get update && apt-get install -y --no-install-recommends \
    ca-certificates \
    curl \
    && rm -rf /var/lib/apt/lists/* \
    && useradd -m -u 10001 zerobus

WORKDIR /app
COPY --from=builder /app/target/release/zerobusd /usr/local/bin/zerobusd
COPY --from=builder /app/examples /app/examples

RUN mkdir -p /var/lib/zerobus && chown -R zerobus:zerobus /app /var/lib/zerobus

USER zerobus
ENV ZEROBUS_STORAGE_ROOT=/var/lib/zerobus
VOLUME ["/var/lib/zerobus"]
EXPOSE 50051 8080 4317 9092 1883

HEALTHCHECK --interval=10s --timeout=3s --start-period=5s --retries=3 \
    CMD curl -sf http://127.0.0.1:8080/healthz || exit 1

ENTRYPOINT ["zerobusd"]
CMD ["serve", "--config", "/app/examples/zerobus.toml"]
