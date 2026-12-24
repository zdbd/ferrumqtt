FROM rust:1.83-bookworm AS builder
WORKDIR /app
COPY Cargo.toml Cargo.lock* ./
COPY crates ./crates
RUN cargo build --release --workspace

FROM debian:bookworm-slim
LABEL org.opencontainers.image.licenses="LicenseRef-MITNC-1.0"
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates curl \
    && rm -rf /var/lib/apt/lists/* \
    && useradd --system --no-create-home --shell /usr/sbin/nologin ferrumqtt \
    && mkdir -p /etc/ferrumqtt /var/lib/ferrumqtt \
    && chown -R ferrumqtt:ferrumqtt /var/lib/ferrumqtt

COPY --from=builder /app/target/release/ferrumqttd /usr/local/bin/ferrumqttd
COPY --from=builder /app/target/release/ferrumqttctl /usr/local/bin/ferrumqttctl
COPY --from=builder /app/target/release/ferrumqtt-bench /usr/local/bin/ferrumqtt-bench
COPY config/ferrumqtt.toml config/users_acl.toml /etc/ferrumqtt/

USER ferrumqtt
VOLUME ["/var/lib/ferrumqtt"]
EXPOSE 1883 8883 8083 9090
HEALTHCHECK --interval=15s --timeout=3s --start-period=5s \
  CMD curl -fsS http://127.0.0.1:9090/healthz || exit 1

ENTRYPOINT ["/usr/local/bin/ferrumqttd", "--config", "/etc/ferrumqtt/ferrumqtt.toml"]
