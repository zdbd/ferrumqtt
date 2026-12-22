# ferrumqtt Linux 运维与部署指南

## 1. 快速构建与安装

```bash
cargo build --release
sudo install -m 0755 target/release/ferrumqttd /usr/local/bin/ferrumqttd
sudo install -m 0755 target/release/ferrumqttctl /usr/local/bin/ferrumqttctl
sudo install -m 0755 target/release/ferrumqtt-bench /usr/local/bin/ferrumqtt-bench
```

## 2. 配置文件说明

### 2.1 主配置文件 (`config/ferrumqtt.toml`)
- `[server]`：`node_name`、`max_connections`、`max_packet_size`、`receive_maximum`、`topic_alias_max`、`max_qos`、`default_keep_alive`、`max_inflight_queue`、`sys_interval_secs`、`shutdown_timeout_secs`、`pid_file`
- `[listeners.tcp]`：`enabled`、`bind`（默认 `0.0.0.0:1883`）
- `[listeners.tls]`：`enabled`、`bind`（默认 `0.0.0.0:8883`）、`cert_path`、`key_path`、`ca_path`、`require_client_cert`
- `[listeners.ws]`：`enabled`、`bind`（默认 `0.0.0.0:8083`）、`path`（默认 `/mqtt`）
- `[listeners.http_admin]`：`enabled`、`bind`（默认 `127.0.0.1:9090`）
- `[storage]`：`engine`（`"wal"` 或 `"memory"`）、`data_dir`、`compact_threshold_ops`、`sync_on_write`
- `[security]`：`allow_anonymous`、`default_acl`（`"allow"` / `"deny"`）、`use_client_cert_cn`、`external_acl_file`、内联 `[[security.users]]` 与 `[[security.acl]]`
- `[logging]`：`level`（`trace|debug|info|warn|error`）、`format`（`pretty|json`）

### 2.2 生成密码哈希
```bash
# 生成 Argon2id 哈希（生产环境推荐）
ferrumqttctl hash-password --password 'StrongPassword!' --algorithm argon2

# 生成 SHA-256 哈希
ferrumqttctl hash-password --password 'StrongPassword!' --algorithm sha256
```

### 2.3 校验配置
```bash
ferrumqttctl check-config config/ferrumqtt.toml
```

## 3. systemd 服务管理

安装单元文件并启动：
```bash
sudo useradd --system --no-create-home --shell /usr/sbin/nologin ferrumqtt || true
sudo mkdir -p /etc/ferrumqtt /var/lib/ferrumqtt /run/ferrumqtt
sudo cp config/ferrumqtt.toml config/users_acl.toml /etc/ferrumqtt/
sudo cp deploy/systemd/ferrumqttd.service /etc/systemd/system/
sudo chown -R ferrumqtt:ferrumqtt /var/lib/ferrumqtt /run/ferrumqtt
sudo systemctl daemon-reload
sudo systemctl enable --now ferrumqttd
```

服务特性：
- `Type=notify`：启动完成后通过 `$NOTIFY_SOCKET` 上报 `READY=1`
- `WatchdogSec=30`：进程自动按 15 秒周期发送 `WATCHDOG=1` 心跳
- `ExecReload=/bin/kill -HUP $MAINPID`：零停机热重载用户、ACL 与日志级别
- `KillSignal=SIGTERM`：优雅停机，通知客户端 `0x8B` 并落盘压缩 WAL 快照

## 4. TLS / mTLS 开发证书生成

```bash
./scripts/generate-dev-certs.sh ./certs
```

输出文件：`ca.pem` / `ca.key`、`server.pem` / `server.key`、`client.pem` / `client.key`（`CN=device-001`）。

## 5. 内置 Web 管理控制台与 HTTP 管理 API

默认监听 `http://127.0.0.1:9090`，前端静态资源（HTML/CSS/JS/SVG）在编译期通过 `include_str!` 内嵌进 `ferrumqttd` 单一二进制文件，打开浏览器访问 `/` 即可使用明快简洁的管理控制台（概览趋势图、客户端管理、订阅路由、保留消息预览与清除、在线消息发布调试、Prometheus 指标检索）。

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| `GET` | `/`、`index.html` | 内置 Web 管理控制台页面 |
| `GET` | `/assets/styles.css`、`/assets/app.js`、`/favicon.svg` | Web 控制台静态资源 |
| `GET` | `/healthz` | 存活探针 (`{"status":"ok"}`) |
| `GET` | `/readyz` | 就绪探针（停机排空期间返回 `503`） |
| `GET` | `/metrics` | Prometheus Exposition 格式指标 |
| `GET` | `/api/v1/stats` | Broker 运行汇总 JSON |
| `GET` | `/api/v1/listeners` | 当前已绑定监听器地址（TCP / TLS / WS / HTTP Admin） |
| `GET` | `/api/v1/clients` | 在线客户端与持久化离线会话列表 |
| `DELETE` | `/api/v1/clients/:client_id?clean=true` | 强制断开客户端（v5 `0x98`），可选清除会话 |
| `GET` | `/api/v1/subscriptions` | 活跃订阅及共享订阅列表 |
| `GET` | `/api/v1/retained` | 保留消息主题与载荷预览列表（含 `payload_preview`、`is_utf8`、`content_type`） |
| `DELETE` | `/api/v1/retained/*topic` | 删除指定主题的保留消息 |
| `POST` | `/api/v1/publish` | 在线发布消息（JSON：`topic`, `payload`, `qos`, `retain`, `expiry_secs`, `content_type`；禁止发布 `$SYS/`） |
| `POST` | `/api/v1/reload` | 热重载配置、认证与 ACL 规则 |

### 核心 Prometheus 指标
- `ferrumqtt_uptime_seconds`
- `ferrumqtt_connections_active` / `ferrumqtt_connections_total`
- `ferrumqtt_sessions_persistent`
- `ferrumqtt_messages_published_total` / `ferrumqtt_messages_delivered_total` / `ferrumqtt_messages_dropped_total`
- `ferrumqtt_bytes_received_total` / `ferrumqtt_bytes_sent_total`
- `ferrumqtt_retained_messages_count` / `ferrumqtt_subscriptions_count`
- `ferrumqtt_auth_failures_total` / `ferrumqtt_acl_denials_total`
- `ferrumqtt_packets_received_total{type="..."}` / `ferrumqtt_packets_sent_total{type="..."}`

## 6. Linux 内核调优

参见 `deploy/sysctl/99-ferrumqtt.conf`，生产高并发连接场景建议应用：
```bash
sudo cp deploy/sysctl/99-ferrumqtt.conf /etc/sysctl.d/
sudo sysctl --system
```
