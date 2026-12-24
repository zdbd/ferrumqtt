# ferrumqtt

**English** | [简体中文](README.zh-CN.md) | [日本語](README.ja.md)

A lightweight, high-performance, production-grade Linux MQTT Broker written from scratch in Rust on top of Tokio (single `5.7 MB` release binary with an embedded Web Management Console), natively supporting both **MQTT v3.1.1** and **MQTT v5.0**.

## Key Features

- **Native Dual-Protocol Wire Codec (`ferrumqtt-codec`)**: Complete implementation of all 15 MQTT v3.1.1 (level 4) and v5.0 (level 5) control packets, strict fixed-header flag checks, `U+0000` rejection, variable byte integer bounds, compact v5 ACK/`DISCONNECT` forms, and `$share/{group}/{filter}` parsing; strictly follows OASIS v5.0 §3.2.2.3.4 (omits `Maximum QoS = 2` when QoS 2 is supported).
- **Core Routing & Session Engine (`ferrumqtt-core`)**:
  - Full QoS 0 / 1 / 2 inbound & outbound state machines, `Receive Maximum` flow control, and `DUP=1` redelivery on persistent reconnect.
  - Hierarchical `TopicTrie` router supporting `+` / `#` wildcards, `$`-prefix isolation, per-client overlapping subscription deduplication (highest granted QoS + merged v5 `Subscription Identifier`s), and lock-free round-robin **Shared Subscriptions** (`$share/{group}/{filter}`).
  - Retained message store honoring v5 `Retain Handling` (`0/1/2`) and `Retain As Published`, empty-payload deletion, and expiry sweeping.
  - Clean Start & persistent offline queuing, monotonic `conn_id` race-free **Session Takeover** (v5 `0x8E`), Keep-Alive enforcement, and `Will Delay Interval` with automatic cancellation upon reconnect.
  - MQTT v5 `Topic Alias`, `Message Expiry Interval`, `No Local`, Payload Format Indicator, Content Type, Response Topic, Correlation Data, User Properties, and periodic `$SYS/broker/...` telemetry.
- **Multi-Transport Listeners**: Plain TCP (`:1883`, `TCP_NODELAY`), TLS 1.2/1.3 & optional mTLS (`:8883`, `rustls` + `ring` + X.509 CN identity extraction), and MQTT over WebSocket (`:8083/mqtt`, `Sec-WebSocket-Protocol: mqtt` binary frame adapter).
- **Crash-Safe Persistence (`ferrumqtt-storage`)**: Pluggable `StorageBackend` with `MemoryStorage` and `WalStorage` (`FM` magic + length + CRC32-framed append-only WAL, automatic corrupted-tail truncation on startup, and atomic POSIX `rename` snapshot compaction).
- **Hot-Reloadable Security (`ferrumqtt-auth`)**: Anonymous toggle, Argon2id / SHA-256 password verification, mTLS client certificate CN mapping, and an ordered ACL engine supporting `{username}` / `{client_id}` placeholders and wildcard coverage checks with zero-downtime live reload.
- **Linux Daemon, Web Console & Observability (`ferrumqttd` & `ferrumqtt-cli`)**:
  - Native Linux `systemd` `Type=notify` integration (supports both filesystem and `@` abstract `$NOTIFY_SOCKET`, including `READY=1`, `RELOADING=1`, `WATCHDOG=1`, and `STOPPING=1`).
  - `SIGHUP` zero-downtime reload (users, ACLs, log filter), `SIGTERM` / `SIGINT` graceful drain (broadcasts v5 `0x8B` and compacts WAL snapshot), and PID file lifecycle.
  - Built-in `axum` HTTP Admin & Monitoring API (`/healthz`, `/readyz`, Prometheus `/metrics`, `/api/v1/stats`, `/api/v1/listeners`, `/api/v1/clients`, `/api/v1/subscriptions`, `/api/v1/retained`, `/api/v1/publish`, `/api/v1/reload`).
  - **Embedded Web Management Console**: Bright, minimalist web UI compiled directly into the `ferrumqttd` binary (zero external runtime assets), served on the HTTP Admin port (default `:9090`) with real-time throughput charts, client/session management, subscription routing inspector, retained payload viewer, live publish workbench, and Prometheus metrics viewer.
  - Companion CLI (`ferrumqttctl`) and async throughput/latency benchmark tool (`ferrumqtt-bench`).

## Repository Layout & Documentation

```text
ferrumqtt/
├── Cargo.toml                         # Workspace manifest & pinned dependencies
├── .github/workflows/
│   ├── ci.yml                         # Automated fmt, clippy, tests & smoke tests on main/PR
│   └── release.yml                    # Automated Linux release packaging on v*.*.* tags
├── crates/
│   ├── ferrumqtt-codec/               # Native MQTT v3.1.1 / v5.0 wire codec
│   ├── ferrumqtt-storage/             # MemoryStorage & CRC32 WAL + Snapshot engine
│   ├── ferrumqtt-auth/                # Argon2id / SHA-256 / mTLS CN auth & ACL engine
│   ├── ferrumqtt-core/                # TopicTrie router, session FSM, metrics & TCP/TLS/WS
│   ├── ferrumqttd/                    # Linux daemon, systemd, signals & HTTP Admin API
│   │   └── web/                       # Embedded Web Management Console (HTML / CSS / JS / SVG)
│   └── ferrumqtt-cli/                 # ferrumqttctl admin CLI & ferrumqtt-bench tool
├── config/
│   ├── ferrumqtt.toml                 # Main broker configuration example
│   └── users_acl.toml                 # Hot-reloadable users & ACL rules template
├── deploy/
│   ├── systemd/ferrumqttd.service     # Hardened systemd Type=notify service unit
│   ├── sysctl/99-ferrumqtt.conf       # Linux high-concurrency kernel tuning parameters
│   └── docker/                        # Multi-stage Dockerfile & docker-compose.yml
├── scripts/
│   ├── generate-dev-certs.sh          # Dev CA / Server / mTLS Client cert generator
│   └── smoke-test.sh                  # End-to-end mosquitto-clients interop smoke test
└── docs/
    ├── ARCHITECTURE.md                # Architecture, concurrency, FSM & WAL design (zh-CN)
    ├── PROTOCOL_SPEC.md               # MQTT v3.1.1 / v5.0 compliance matrix (zh-CN)
    └── OPERATIONS.md                  # Linux deployment, systemd, API & metrics guide (zh-CN)
```

## Quick Start

### 1. Build Release Binaries

```bash
cargo build --release --workspace
```

Compiled binaries are located under `target/release/`: `ferrumqttd`, `ferrumqttctl`, and `ferrumqtt-bench`.

### 2. Generate Dev TLS / mTLS Certificates (Optional)

```bash
./scripts/generate-dev-certs.sh ./certs
```

### 3. Start the Broker Daemon

```bash
# Start with TOML config file
./target/release/ferrumqttd --config config/ferrumqtt.toml

# Or start directly with CLI flags
./target/release/ferrumqttd \
  --listen 127.0.0.1:1883 \
  --admin-listen 127.0.0.1:9090 \
  --data-dir ./data
```

Open `http://127.0.0.1:9090/` in your browser to access the embedded **Web Management Console**.

### 4. Admin & Quick Pub/Sub via `ferrumqttctl`

```bash
# Generate Argon2id password hash & validate configuration
./target/release/ferrumqttctl hash-password --password 'StrongPassword!' --algorithm argon2
./target/release/ferrumqttctl check-config config/ferrumqtt.toml

# Inspect status, clients, subscriptions, retained messages & hot-reload
./target/release/ferrumqttctl status
./target/release/ferrumqttctl clients list
./target/release/ferrumqttctl subscriptions
./target/release/ferrumqttctl retained list
./target/release/ferrumqttctl reload

# Quick MQTT v5 subscribe & publish
./target/release/ferrumqttctl sub --host 127.0.0.1:1883 -t "demo/#" -q 2 -c 1
./target/release/ferrumqttctl pub --host 127.0.0.1:1883 -t "demo/hello" -q 2 -m "world"
```

### 5. Connect with `mosquitto` Clients

```bash
mosquitto_sub -h 127.0.0.1 -p 1883 -V mqttv5 -t '$share/workers/jobs/#' -q 1
mosquitto_pub -h 127.0.0.1 -p 1883 -V mqttv5 -t 'jobs/1' -q 1 -D publish user-property env linux -m 'run'
```

## Testing & Verification

```bash
# Formatting & zero-warning static analysis
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings

# All 18 unit & end-to-end integration tests
cargo test --workspace

# External mosquitto v3.1.1 / v5.0 / TLS / shared-sub / SIGHUP / SIGTERM smoke test
./scripts/smoke-test.sh
```

## Automated Releases (GitHub Actions)

This repository includes two GitHub Actions workflows:

- **CI (`.github/workflows/ci.yml`)**: Runs formatting checks, Clippy (`-D warnings`), all unit/E2E tests, release build, and `mosquitto` interop smoke tests on every push and pull request to `main`.
- **Release (`.github/workflows/release.yml`)**: Automatically triggers when pushing a semantic version tag (`v*.*.*`), or manually via **Actions → Release → Run workflow**:

```bash
git tag -a v0.1.0 -m "Release v0.1.0"
git push origin v0.1.0
```

The release pipeline verifies tests, builds optimized `x86_64-unknown-linux-gnu` binaries, runs the `mosquitto` smoke test, packages `ferrumqtt-<tag>-x86_64-unknown-linux-gnu.tar.gz` + `SHA256SUMS.txt`, and publishes a GitHub Release with auto-generated release notes (tags containing `-`, such as `v0.1.0-rc.1`, are marked as pre-releases).

## Benchmark Results

Measured on Ubuntu 24.04.5 LTS (Linux `6.18.65` x86_64), 4 vCPU, 15 GiB RAM, `rustc 1.100.0 --release`, connecting over loopback to `ferrumqttd` with `wal` storage (`max_inflight_queue=16384`):

| Scenario | Mode | Payload | Pub / Expected / Delivered | Elapsed | Publish Rate | Delivery Throughput | Latency `p50 / p95 / p99` (µs) |
| --- | --- | :---: | :---: | :---: | :---: | :---: | :---: |
| QoS 0 Fan-out (`4p×4s×5000`) | Broadcast | 128 B | 20,000 / 80,000 / 68,670¹ | 2.119 s | 2,311,149 msg/s | 32,406 msg/s (3.96 MB/s) | 67,270 / 103,861 / 108,250 |
| QoS 0 Shared (`4p×4s×10000`) | `$share` | 128 B | 40,000 / 40,000 / 40,000 | 0.106 s | 1,801,901 msg/s | **378,704 msg/s (46.23 MB/s)** | 55,573 / 82,944 / 88,158 |
| QoS 1 Shared (`4p×4s×2500`) | `$share` | 128 B | 10,000 / 10,000 / 10,000 | 0.205 s | 48,794 msg/s | **48,756 msg/s (5.95 MB/s)** | **71 / 175 / 417** |
| QoS 2 Shared (`4p×4s×1500`) | `$share` | 128 B | 6,000 / 6,000 / 6,000 | 0.181 s | 33,206 msg/s | **33,192 msg/s (4.05 MB/s)** | **57 / 146 / 371** |

> ¹ In the unthrottled QoS 0 fan-out burst (2.31M msg/s), 11,330 messages exceeded the per-subscriber bounded queue (`16384`) and were dropped by design (matching `messages_dropped_total=11330` in `/api/v1/stats`), with the 2s tail drain timeout lowering the average throughput figure.

Reproduce benchmarks:
```bash
./target/release/ferrumqtt-bench --host 127.0.0.1:1883 --qos 0 --pubs 4 --subs 4 --count 10000 --size 128 --shared
./target/release/ferrumqtt-bench --host 127.0.0.1:1883 --qos 1 --pubs 4 --subs 4 --count 2500 --size 128 --shared
./target/release/ferrumqtt-bench --host 127.0.0.1:1883 --qos 2 --pubs 4 --subs 4 --count 1500 --size 128 --shared
```

## Linux Deployment & License

See [docs/OPERATIONS.md](docs/OPERATIONS.md) for `systemd` installation, kernel `sysctl` tuning, HTTP Admin API reference, and Prometheus metrics.

Licensed under the **[MIT + NO CLAUDE License (MITNC-1.0)](LICENSE)** (`SPDX-License-Identifier: LicenseRef-MITNC-1.0`) — MIT-style permissive terms for everyone except Anthropic, PBC and its Claude systems (source-available, not OSI Open Source).
