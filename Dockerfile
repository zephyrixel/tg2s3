# syntax=docker/dockerfile:1
FROM rust:1.96-bookworm AS builder
WORKDIR /build
COPY Cargo.toml Cargo.lock config.example.toml ./
COPY migrations ./migrations
COPY src ./src
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/build/target,sharing=locked \
    cargo build --locked --release --bin tg2s3 \
    && install -m 0755 target/release/tg2s3 /usr/local/bin/tg2s3

FROM debian:bookworm-slim
LABEL org.opencontainers.image.title="tg2s3" \
      org.opencontainers.image.description="S3-compatible object storage backed by Telegram with SQLite or PostgreSQL" \
      org.opencontainers.image.source="https://github.com/zephyrixel/tg2s3" \
      org.opencontainers.image.licenses="MIT"

RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates wget \
    && rm -rf /var/lib/apt/lists/* \
    && useradd --system --create-home --home-dir /app tg2s3 \
    && install -d -o tg2s3 -g tg2s3 /app/data

COPY --from=builder /usr/local/bin/tg2s3 /usr/local/bin/
COPY LICENSE config.example.toml /usr/share/doc/tg2s3/
WORKDIR /app
USER tg2s3
VOLUME ["/app/data"]
EXPOSE 9000
HEALTHCHECK --interval=30s --timeout=5s --start-period=10s --retries=3 \
    CMD wget -q -O /dev/null http://127.0.0.1:9000/healthz || exit 1
ENTRYPOINT ["/usr/local/bin/tg2s3"]
CMD ["serve"]
