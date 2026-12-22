# ferrumqtt 架构设计文档

`ferrumqtt` 是一个面向 Linux 生产环境、基于 Rust 与 Tokio 异步运行时从零构建的高性能 MQTT Broker，完整支持 **MQTT v3.1.1**（ISO/IEC 20922）与 **MQTT v5.0**（OASIS Standard）双协议栈，提供 TCP / TLS(mTLS) / WebSocket 多传输层、持久化 WAL + 快照存储、热重载安全鉴权、原生 systemd 生命周期集成以及可观测性管理 API。

## 1. 整体系统架构

```mermaid
flowchart TD
    subgraph Clients["MQTT 客户端接入层"]
        C1["TCP 客户端 (:1883)"]
        C2["TLS / mTLS 客户端 (:8883)"]
        C3["WebSocket 客户端 (:8083/mqtt)"]
        C4["运维 / Prometheus (:9090)"]
    end

    subgraph Daemon["ferrumqttd (Linux 守护进程)"]
        SD["systemd sd_notify & Signals (SIGHUP/SIGTERM)"]
        ADM["HTTP Admin API (axum 0.7)"]
        CFG["TOML 配置 & 热重载管理器"]

        subgraph Core["ferrumqtt-core (核心引擎)"]
            TR["Transport Listeners (TCP / TLS / WS)"]
            CONN["Connection Tasks (每连接异步状态机 + KeepAlive)"]
            ROUTER["TopicTrie 路由引擎 (+, #, $, $share)"]
            STATE["BrokerState (会话接管 / 遗嘱延迟 / Retained / $SYS)"]
            METRICS["BrokerMetrics (无锁原子计数器)"]
        end

        CODEC["ferrumqtt-codec (v3.1.1 / v5.0 编解码器)"]
        AUTH["ferrumqtt-auth (Argon2id / SHA-256 / mTLS CN / ACL)"]
        STORAGE["ferrumqtt-storage (Memory / WalStorage + Snapshot)"]
    end

    C1 --> TR
    C2 --> TR
    C3 --> TR
    C4 --> ADM
    TR --> CONN
    CONN <--> CODEC
    CONN <--> AUTH
    CONN <--> ROUTER
    CONN <--> STATE
    STATE <--> STORAGE
    STATE --> METRICS
    ADM --> STATE
    ADM --> AUTH
    ADM --> METRICS
    SD --> CFG
    CFG --> AUTH
    CFG --> STATE
```

## 2. Workspace Crate 分层与职责边界

采用 6 个高内聚、低耦合的 Workspace Crate 分层设计：

| Crate | 类型 | 核心职责 | 关键依赖 |
| --- | --- | --- | --- |
| `ferrumqtt-codec` | lib | MQTT v3.1.1 与 v5.0 全 15 种控制报文的零拷贝友好编解码、变长整数、UTF-8 校验、Topic 与 `$share` 校验、v5 Properties 结构体 | `bytes`, `tokio-util`, `thiserror` |
| `ferrumqtt-storage` | lib | `StorageBackend` 抽象、`MemoryStorage` 内存引擎、`WalStorage`（CRC32 帧校验 + 追加写 WAL + 原子 `rename` 快照压缩） | `bincode`, `crc32fast`, `parking_lot` |
| `ferrumqtt-auth` | lib | 匿名控制、Argon2id / SHA-256 / 明文密码校验、mTLS 证书 CN 身份映射、支持 `{username}` / `{client_id}` 占位符的有序 ACL 规则引擎与热重载 | `argon2`, `sha2`, `parking_lot` |
| `ferrumqtt-core` | lib | `TopicTrie` 路由树、共享订阅轮询负载均衡、QoS 0/1/2 收发状态机、`conn_id` 无竞态会话接管、LWT 延迟与取消、`$SYS` 发布、TCP/TLS/WS 监听器与 Prometheus 指标 | `tokio`, `dashmap`, `rustls`, `tokio-tungstenite`, `x509-parser` |
| `ferrumqttd` | lib + bin | Linux 守护进程入口、CLI/TOML 配置解析、原生 `$NOTIFY_SOCKET` (`READY`/`RELOADING`/`WATCHDOG`/`STOPPING`)、`SIGHUP`/`SIGTERM`/`SIGINT` 信号处理、PID 文件与 `axum` 管理 API | `axum`, `clap`, `toml`, `tracing-subscriber` |
| `ferrumqtt-cli` | bin × 2 | `ferrumqttctl` 运维与诊断 CLI（状态查询、踢人、配置校验、密码哈希、快捷 pub/sub）及 `ferrumqtt-bench` 异步压测工具 | `clap`, `reqwest`, `ferrumqtt-codec` |

## 3. 并发模型与无死锁设计

`ferrumqtt` 采用 **每连接异步任务（Connection Task）+ 共享状态（Shared State）** 混合模型：

- 每个接入的 TCP/TLS/WS 连接由独立的 Tokio Task 承载，负责读写 `Framed<Stream, MqttCodec>`、维护入站/出站 QoS 1/2 状态机、`Topic Alias` 映射和 `Keep-Alive` 定时器。
- 每个在线连接拥有全局单调递增的 `conn_id: u64` 和有界出站通道 `mpsc::Sender<OutboundEvent>`（消息投递或强制断开指令）。
- **无死锁铁律**：
  1. 绝不同时持有两个 `DashMap` 分片锁。
  2. 绝不在持有 `parking_lot` 锁或 `DashMap` Entry 守卫期间执行 `.await` 或阻塞 I/O。
  3. 发送消息时先在锁内克隆 `mpsc::Sender`，立即释放锁后再执行 `try_send` / 入离线队列。
- **反压控制（Backpressure）**：出站通道使用有界队列，配合 MQTT v5 `Receive Maximum` 窗口限制在飞 QoS 1/2 消息数；超出 `max_inflight_queue` 时按策略丢弃并计入 `ferrumqtt_messages_dropped_total`。

## 4. 路由引擎：`TopicTrie` 数据结构

`TopicTrie` 按 `/` 切分主题层级构建树形结构，每个节点包含：
- `children: HashMap<String, TrieNode>`：精确层级子节点
- `plus_child: Option<Box<TrieNode>>`：单层通配符 `+` 分支
- `hash_subs: HashMap<String, SubscriptionEntry>`：多层通配符 `#` 订阅者
- `exact_subs: HashMap<String, SubscriptionEntry>`：精确匹配当前节点的订阅者
- `shared_groups: HashMap<String, SharedSubGroup>`：以 `{filter}` 目标节点挂载的 `$share/{group}/{filter}` 订阅组，内置 `rr_cursor: AtomicUsize` 实现无锁轮询负载均衡

### 关键语义保证
1. **`$` 前缀隔离**：当发布主题首段以 `$` 开头（如 `$SYS/broker/uptime`）时，根节点禁止遍历 `+` 与 `#` 分支，只有显式以 `$SYS` 等开头的过滤器才能匹配。
2. **重叠订阅去重与 v5 属性合并**：同一客户端命中多条非共享订阅时，先过滤掉满足 `no_local == true && publisher_client_id == subscriber_client_id` 的条目，再将剩余条目合并为单次投递：
   - `effective_qos = max(sub.max_qos)`
   - `retain_as_published = any(sub.retain_as_published)`
   - `subscription_identifiers = collect_all(sub.subscription_id)`
3. **共享订阅负载均衡**：每个匹配到的 `$share/{group}/{filter}` 组独立进行轮询投递，优先选择当前在线的成员；若组内全离线，按持久化策略决定是否入队或丢弃。

## 5. QoS 0 / 1 / 2 状态机与会话接管

### 5.1 出站 QoS 2 流程与状态转移

```mermaid
stateDiagram-v2
    [*] --> Idle
    Idle --> WaitPubRec: 发送 PUBLISH (QoS=2, DUP=0)
    WaitPubRec --> WaitPubRec: 重连重发 PUBLISH (DUP=1)
    WaitPubRec --> WaitPubComp: 收到 PUBREC (success) / 发送 PUBREL
    WaitPubRec --> Idle: 收到 PUBREC (error >= 0x80)
    WaitPubComp --> WaitPubComp: 重连重发 PUBREL
    WaitPubComp --> Idle: 收到 PUBCOMP / 释放 Packet ID
```

### 5.2 会话接管（Session Takeover）与延迟遗嘱（Will Delay）

```mermaid
sequenceDiagram
    participant Old as 旧连接 (conn_id=10)
    participant Broker as BrokerState
    participant New as 新连接 (conn_id=11)

    Old->>Broker: CONNECT (client_id="dev-1", clean_start=false)
    Broker-->>Old: CONNACK (session_present=false)
    New->>Broker: CONNECT (client_id="dev-1", clean_start=false)
    Broker->>Old: ForceDisconnect (v5 Reason 0x8E Session taken over)
    Broker->>Broker: active_connections["dev-1"] 替换为 conn_id=11
    Broker-->>New: CONNACK (session_present=true)
    Old->>Broker: 连接退出清理 (携带 conn_id=10)
    Note over Broker: conn_id=10 != 当前活跃 conn_id=11，静默退出且不触发遗嘱
```

若客户端异常断开且 `Will Delay Interval > 0`，Broker 会启动带取消代数（`will_generation: u64`）的异步延迟任务；若客户端在延迟窗口内以 `clean_start=false` 重连，立即递增代数取消待发遗嘱，避免误报警。

## 6. 持久化存储格式 (`WalStorage`)

数据目录（`storage.data_dir`）包含两个核心文件：
- `wal.log`：追加写预写日志（Write-Ahead Log）
- `snapshot.dat`：全量状态压缩快照

### 帧格式（Little-Endian）
```text
+------------------+------------------+------------------+--------------------------+
| MAGIC (2 bytes)  | LEN (4 bytes)    | CRC32 (4 bytes)  | PAYLOAD (LEN bytes)      |
| 0x46 0x4D ("FM") | u32 LE           | crc32fast::hash  | bincode 序列化记录        |
+------------------+------------------+------------------+--------------------------+
```

### 崩溃恢复与原子压缩
1. **启动恢复**：先校验并加载 `snapshot.dat`（含 4 字节魔数 `"FMSN"` + 版本号 + 长度 + CRC32），再顺序回放 `wal.log`。若尾部记录因断电/崩溃出现截断或 CRC32 校验失败，记录 `WARN` 日志并 `set_len(last_valid_offset)` 自动截断修复。
2. **快照压缩（Compaction）**：当操作数达到 `compact_threshold_ops` 或服务优雅停机时，将完整内存快照写入 `snapshot.dat.tmp`，执行 `sync_all()` 落盘后通过 POSIX 原子 `rename` 覆盖 `snapshot.dat`，随后清空 `wal.log`。

## 7. 安全架构

1. **传输加密**：`rustls` + `ring` 提供 TLS 1.2/1.3，支持可选 mTLS 双向认证，通过 `x509-parser` 提取客户端证书 `Common Name (CN)` 作为身份标识。
2. **密码存储**：推荐使用 Argon2id（`$argon2id$...`），同时兼容 SHA-256（`$sha256$<hex>`）及仅用于开发调试的明文模式。
3. **细粒度 ACL**：有序规则列表，支持 `Allow` / `Deny`、`Publish` / `Subscribe` / `All`、通配匹配以及 `{username}` / `{client_id}` 动态占位符。可通过 `SIGHUP` 或 `POST /api/v1/reload` 零停机热重载。

## 8. Linux 守护进程与生命周期

- **systemd `Type=notify`**：原生通过 `NOTIFY_SOCKET` Unix 数据报套接字（支持普通路径与 `@` 抽象命名空间套接字）发送 `READY=1`、`RELOADING=1`、`STOPPING=1`、`STATUS=...` 与 `WATCHDOG=1`。
- **信号语义**：
  - `SIGHUP`：热重载配置、认证用户、ACL 规则及 `tracing` 日志过滤级别，不断开现有 MQTT 连接。
  - `SIGTERM` / `SIGINT`：停止接受新连接，向所有活跃客户端广播 MQTT v5 `DISCONNECT (0x8B Server shutting down)`，在超时窗口内排空任务，落盘并压缩 WAL 快照，清理 PID 文件后以退出码 `0` 退出。

## 9. 实测性能基准

测试环境：Ubuntu 24.04.5 LTS（Linux `6.18.65` x86_64）、4 vCPU、15 GiB RAM、`rustc 1.100.0`（`--release`），使用 `target/release/ferrumqtt-bench` 连接本机回环地址上运行 `wal` 存储引擎（`sys_interval_secs=10`、`log-level=warn`、`max_inflight_queue=16384`）的 `ferrumqttd` 实测结果：

| 场景 | 模式 | 载荷 | 发布 / 预期投递 / 实际投递 | 耗时 | 发布速率 | 投递吞吐 | 延迟 `p50 / p95 / p99` (µs) |
| --- | --- | :---: | :---: | :---: | :---: | :---: | :---: |
| A: QoS 0 扇出 (`4p×4s×5000`) | 广播 | 128 B | 20,000 / 80,000 / 68,670¹ | 2.119 s | 2,311,149 msg/s | 32,406 msg/s (3.96 MB/s) | 67,270 / 103,861 / 108,250 |
| B: QoS 0 共享 (`4p×4s×10000`) | `$share` | 128 B | 40,000 / 40,000 / 40,000 | 0.106 s | 1,801,901 msg/s | **378,704 msg/s (46.23 MB/s)** | 55,573 / 82,944 / 88,158 |
| C: QoS 1 共享 (`4p×4s×2500`) | `$share` | 128 B | 10,000 / 10,000 / 10,000 | 0.205 s | 48,794 msg/s | **48,756 msg/s (5.95 MB/s)** | **71 / 175 / 417** |
| D: QoS 2 共享 (`4p×4s×1500`) | `$share` | 128 B | 6,000 / 6,000 / 6,000 | 0.181 s | 33,206 msg/s | **33,192 msg/s (4.05 MB/s)** | **57 / 146 / 371** |

> ¹ 场景 A 中 QoS 0 无反压突发发布速率达 2.31M msg/s，超过单订阅者有界队列（`16384`）容量，按设计丢弃 `11,330` 条（与 `/api/v1/stats` 中 `messages_dropped_total=11330` 精确一致：`68,670 + 11,330 = 80,000`），且订阅者尾端等待 2 秒超时退出拉低了平均吞吐。实际生产 QoS 0/1/2 流量下可通过调整 `server.max_inflight_queue` 控制队列水位。
