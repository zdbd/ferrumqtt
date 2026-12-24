# ferrumqtt

[English](README.md) | **简体中文** | [日本語](README.ja.md)

面向 Linux 生产环境、基于 Rust 与 Tokio 异步运行时从零实现的轻量级高性能 MQTT Broker（含内嵌 Web 管理控制台的 Release 单一二进制仅 `5.7 MB`），原生支持 **MQTT v3.1.1** 与 **MQTT v5.0** 双协议栈。

## 核心特性

- **双协议原生线协议编解码 (`ferrumqtt-codec`)**：完整实现 MQTT v3.1.1（级别 4）与 v5.0（级别 5）全部 15 种控制报文，严格校验固定头标志位、`U+0000` 非法字符、变长整数边界、紧凑型 v5 ACK/`DISCONNECT` 以及 `$share/{group}/{filter}` 语法；遵循 OASIS v5 §3.2.2.3.4 规范（支持 QoS 2 时绝不编码 `Maximum QoS = 2`）。
- **核心路由与会话引擎 (`ferrumqtt-core`)**：
  - 支持 QoS 0 / 1 / 2 完整收发状态机、`Receive Maximum` 窗口流控与重连 `DUP=1` 重传。
  - 层级 `TopicTrie` 路由树：支持 `+` / `#` 通配符、`$` 前缀主题隔离、同客户端重叠订阅去重（取最高 QoS、合并 v5 `Subscription Identifier`）以及 **共享订阅**（`$share/{group}/{filter}`）无锁轮询负载均衡。
  - 支持 Retained 保留消息（遵守 v5 `Retain Handling` `0/1/2` 与 `Retain As Published`、空载荷清除、过期清理）。
  - 支持 Clean Start / 持久会话离线排队、基于单调 `conn_id` 的无竞态 **会话接管**（v5 `0x8E`）、Keep-Alive 超时检测、`Will Delay Interval` 延迟遗嘱与重连自动取消。
  - 支持 MQTT v5 `Topic Alias`、`Message Expiry Interval`、`No Local`、Payload Format、Content Type、Response Topic、Correlation Data、User Properties 及周期性 `$SYS/broker/...` 系统状态发布。
- **多传输层支持**：Plain TCP（`:1883`，`TCP_NODELAY`）、TLS 1.2/1.3 与可选 mTLS 双向认证（`:8883`，`rustls` + `ring` + X.509 CN 提取）、MQTT over WebSocket（`:8083/mqtt`，`Sec-WebSocket-Protocol: mqtt` 二进制帧流适配）。
- **持久化存储 (`ferrumqtt-storage`)**：抽象 `StorageBackend`，提供 `MemoryStorage` 与崩溃安全 `WalStorage`（`FM` 魔数 + 长度 + CRC32 帧校验追加写日志、尾部损坏自动截断恢复、基于 POSIX 原子 `rename` 的快照压缩）。
- **安全与热重载 (`ferrumqtt-auth`)**：支持匿名控制、Argon2id / SHA-256 密码校验、mTLS 证书 CN 身份映射，以及支持 `{username}` / `{client_id}` 占位符与通配符覆盖校验的有序 ACL 规则引擎，零停机热重载。
- **Linux 守护进程、Web 控制台与可观测性 (`ferrumqttd` & `ferrumqtt-cli`)**：
  - 原生 Linux `systemd` `Type=notify`（支持文件系统路径与 `@` 抽象命名空间 `$NOTIFY_SOCKET`，含 `READY=1` / `RELOADING=1` / `WATCHDOG=1` / `STOPPING=1`）。
  - 支持 `SIGHUP` 热重载配置/用户/ACL/日志级别、`SIGTERM` / `SIGINT` 优雅停机（发送 v5 `0x8B` 并落盘压缩 WAL 快照）以及 PID 文件管理。
  - 内置 `axum` HTTP 管理与监控 API（`/healthz`、`/readyz`、Prometheus `/metrics`、`/api/v1/stats`、`/api/v1/listeners`、`/api/v1/clients`、`/api/v1/subscriptions`、`/api/v1/retained`、`/api/v1/publish`、`/api/v1/reload`）。
  - **内嵌 Web 管理控制台**：明快简洁的浅色界面，静态资源编译期内嵌至单一二进制（无外部依赖），访问 HTTP Admin 端口（默认 `:9090`）即可查看实时吞吐趋势、客户端与会话、订阅路由、保留消息预览与清除、在线消息发布调试及 Prometheus 指标检索。
  - 配套运维工具 `ferrumqttctl` 与高并发异步压测工具 `ferrumqtt-bench`。

## 目录结构与设计文档

```text
ferrumqtt/
├── Cargo.toml                         # Workspace 配置与依赖版本锁定
├── .github/workflows/
│   ├── ci.yml                         # main/PR 自动格式检查、Clippy、测试与烟雾测试
│   └── release.yml                    # 推送 v*.*.* 标签自动构建打包并发布 GitHub Release
├── crates/
│   ├── ferrumqtt-codec/               # MQTT v3.1.1 / v5.0 协议编解码器
│   ├── ferrumqtt-storage/             # MemoryStorage & CRC32 WAL + Snapshot 存储引擎
│   ├── ferrumqtt-auth/                # Argon2id / SHA-256 / mTLS CN 认证与 ACL 引擎
│   ├── ferrumqtt-core/                # TopicTrie 路由、会话状态机、指标与 TCP/TLS/WS 监听
│   ├── ferrumqttd/                    # Linux 守护进程、systemd、信号与 HTTP Admin API
│   │   └── web/                       # 内嵌 Web 管理控制台（HTML / Vanilla CSS / JS / SVG）
│   └── ferrumqtt-cli/                 # ferrumqttctl 管理诊断工具 & ferrumqtt-bench 压测工具
├── config/
│   ├── ferrumqtt.toml                 # 主配置文件示例
│   └── users_acl.toml                 # 热重载用户与 ACL 规则模板
├── deploy/
│   ├── systemd/ferrumqttd.service     # systemd 安全加固单元文件
│   ├── sysctl/99-ferrumqtt.conf       # Linux 高并发内核调优参数
│   └── docker/                        # 多阶段 Dockerfile & docker-compose.yml
├── scripts/
│   ├── generate-dev-certs.sh          # 开发环境 CA / Server / mTLS Client 证书生成脚本
│   └── smoke-test.sh                  # 基于 mosquitto-clients 的端到端互操作烟雾测试
└── docs/
    ├── ARCHITECTURE.md                # 系统架构、并发模型、状态机与存储格式设计
    ├── PROTOCOL_SPEC.md               # MQTT v3.1.1 / v5.0 支持矩阵与规范边界
    └── OPERATIONS.md                  # Linux 部署、配置、systemd、API 与指标运维指南
```

## 快速开始

### 1. 编译构建

```bash
cargo build --release --workspace
```

生成的二进制文件位于 `target/release/`：`ferrumqttd`、`ferrumqttctl`、`ferrumqtt-bench`。

### 2. 生成开发环境 TLS / mTLS 证书（可选）

```bash
./scripts/generate-dev-certs.sh ./certs
```

### 3. 启动守护进程

```bash
# 使用配置文件启动
./target/release/ferrumqttd --config config/ferrumqtt.toml

# 或直接通过 CLI 覆盖参数启动
./target/release/ferrumqttd \
  --listen 127.0.0.1:1883 \
  --admin-listen 127.0.0.1:9090 \
  --data-dir ./data
```

启动后在浏览器访问 `http://127.0.0.1:9090/` 即可打开内置 **Web 管理控制台**。

### 4. 使用 `ferrumqttctl` 管理与测试收发

```bash
# 生成 Argon2id 密码哈希并校验配置
./target/release/ferrumqttctl hash-password --password 'StrongPassword!' --algorithm argon2
./target/release/ferrumqttctl check-config config/ferrumqtt.toml

# 查看运行状态、客户端、订阅、保留消息与热重载
./target/release/ferrumqttctl status
./target/release/ferrumqttctl clients list
./target/release/ferrumqttctl subscriptions
./target/release/ferrumqttctl retained list
./target/release/ferrumqttctl reload

# 快捷 MQTT v5 订阅与发布
./target/release/ferrumqttctl sub --host 127.0.0.1:1883 -t "demo/#" -q 2 -c 1
./target/release/ferrumqttctl pub --host 127.0.0.1:1883 -t "demo/hello" -q 2 -m "world"
```

### 5. 使用 `mosquitto` 客户端连接

```bash
mosquitto_sub -h 127.0.0.1 -p 1883 -V mqttv5 -t '$share/workers/jobs/#' -q 1
mosquitto_pub -h 127.0.0.1 -p 1883 -V mqttv5 -t 'jobs/1' -q 1 -D publish user-property env linux -m 'run'
```

## 测试与验证

```bash
# 格式检查与零警告静态分析
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings

# 全部单元与端到端集成测试（18 项）
cargo test --workspace

# mosquitto v3.1.1 / v5.0 / TLS / 共享订阅 / SIGHUP / SIGTERM 互操作烟雾测试
./scripts/smoke-test.sh
```

## 自动发布 Release（GitHub Actions）

仓库已内置两套 GitHub Actions 工作流：

- **CI（`.github/workflows/ci.yml`）**：向 `main` 推送或提 PR 时自动运行格式校验、Clippy、全量测试、Release 编译及 `mosquitto` 烟雾测试。
- **Release（`.github/workflows/release.yml`）**：推送语义化版本标签（`v*.*.*`）或在 **Actions → Release → Run workflow** 手动触发：

```bash
git tag -a v0.1.0 -m "Release v0.1.0"
git push origin v0.1.0
```

工作流会自动通过全量校验、构建 `x86_64-unknown-linux-gnu` Release 二进制、执行 `mosquitto` 烟雾测试、打包 `ferrumqtt-<tag>-x86_64-unknown-linux-gnu.tar.gz` 与 `SHA256SUMS.txt` 并发布 GitHub Release（含自动生成的 Release Notes；包含 `-` 后缀的标签如 `v0.1.0-rc.1` 会自动标记为 Pre-release）。

## 实测性能基准

测试环境：Ubuntu 24.04.5 LTS（Linux `6.18.65` x86_64）、4 vCPU、15 GiB RAM、`rustc 1.100.0 --release`，本机回环连接启用 `wal` 存储引擎的 `ferrumqttd`（`max_inflight_queue=16384`）：

| 场景 | 模式 | 载荷 | 发布 / 预期投递 / 实际投递 | 耗时 | 发布速率 | 投递吞吐 | 延迟 `p50 / p95 / p99` (µs) |
| --- | --- | :---: | :---: | :---: | :---: | :---: | :---: |
| QoS 0 扇出 (`4p×4s×5000`) | 广播 | 128 B | 20,000 / 80,000 / 68,670¹ | 2.119 s | 2,311,149 msg/s | 32,406 msg/s (3.96 MB/s) | 67,270 / 103,861 / 108,250 |
| QoS 0 共享 (`4p×4s×10000`) | `$share` | 128 B | 40,000 / 40,000 / 40,000 | 0.106 s | 1,801,901 msg/s | **378,704 msg/s (46.23 MB/s)** | 55,573 / 82,944 / 88,158 |
| QoS 1 共享 (`4p×4s×2500`) | `$share` | 128 B | 10,000 / 10,000 / 10,000 | 0.205 s | 48,794 msg/s | **48,756 msg/s (5.95 MB/s)** | **71 / 175 / 417** |
| QoS 2 共享 (`4p×4s×1500`) | `$share` | 128 B | 6,000 / 6,000 / 6,000 | 0.181 s | 33,206 msg/s | **33,192 msg/s (4.05 MB/s)** | **57 / 146 / 371** |

> ¹ QoS 0 扇出场景突发发布速率达到 2.31M msg/s，超出单订阅者默认有界队列（`16384`）容量，按设计反压丢弃 `11,330` 条（与 `/api/v1/stats` 的 `messages_dropped_total` 精确吻合），尾端等待超时退出拉低了该行平均吞吐。

复现压测命令：
```bash
./target/release/ferrumqtt-bench --host 127.0.0.1:1883 --qos 0 --pubs 4 --subs 4 --count 10000 --size 128 --shared
./target/release/ferrumqtt-bench --host 127.0.0.1:1883 --qos 1 --pubs 4 --subs 4 --count 2500 --size 128 --shared
./target/release/ferrumqtt-bench --host 127.0.0.1:1883 --qos 2 --pubs 4 --subs 4 --count 1500 --size 128 --shared
```

## Linux 部署与许可证

systemd 单元安装、内核调优、HTTP 管理 API 与 Prometheus 指标完整说明见 [docs/OPERATIONS.md](docs/OPERATIONS.md)。

本项目采用 **[MIT + NO CLAUDE License (MITNC-1.0)](LICENSE)**（`SPDX-License-Identifier: LicenseRef-MITNC-1.0`）：向除 Anthropic, PBC 及其 Claude 系统以外的所有个人与组织授予 MIT 风格的宽松使用权限（源码可用协议，非 OSI 开源协议）。
