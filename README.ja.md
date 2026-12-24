# ferrumqtt

[English](README.md) | [简体中文](README.zh-CN.md) | **日本語**

Linux 本番環境向けに Rust と Tokio 非同期ランタイムでゼロから構築された、軽量・高性能な MQTT Broker です（Web 管理コンソールを内蔵した単一リリースバイナリはわずか `5.7 MB`）。**MQTT v3.1.1** および **MQTT v5.0** の両プロトコルにネイティブ対応しています。

## 主な特徴

- **デュアルプロトコル・ネイティブコーデック (`ferrumqtt-codec`)**：MQTT v3.1.1（レベル 4）および v5.0（レベル 5）の全 15 種類の制御パケットを完全実装。固定ヘッダーフラグ検証、`U+0000` 拒否、可変長整数の境界検査、v5 コンパクト ACK / `DISCONNECT`、`$share/{group}/{filter}` 解析に対応し、OASIS v5.0 §3.2.2.3.4 仕様（QoS 2 対応時は `Maximum QoS = 2` を送出しない）を厳格に遵守します。
- **コア・ルーティング＆セッションエンジン (`ferrumqtt-core`)**：
  - QoS 0 / 1 / 2 の送受信ステートマシン、`Receive Maximum` フロー制御、永続セッション再接続時の `DUP=1` 再送に対応。
  - 階層型 `TopicTrie` ルーター：`+` / `#` ワイルドカード、`$` プレフィックス分離、同一クライアントの重複購読の重複排除（最大 QoS 採用および v5 `Subscription Identifier` の統合）、ロックフリーなラウンドロビン方式の **共有サブスクリプション**（`$share/{group}/{filter}`）をサポート。
  - Retained メッセージ管理（v5 `Retain Handling` `0/1/2`・`Retain As Published`、空ペイロードによる削除、有効期限スイープ）。
  - Clean Start / 永続セッションのオフラインキューイング、単調増加 `conn_id` による競合のない **セッション引き継ぎ**（v5 `0x8E`）、Keep-Alive タイムアウト監視、再接続時に自動キャンセルされる `Will Delay Interval` 遅延遺言。
  - MQTT v5 `Topic Alias`、`Message Expiry Interval`、`No Local`、Payload Format、Content Type、Response Topic、Correlation Data、User Properties、定期的な `$SYS/broker/...` メトリクス配信。
- **マルチトランスポート対応**：Plain TCP（`:1883`、`TCP_NODELAY`）、TLS 1.2/1.3 および任意 mTLS クライアント認証（`:8883`、`rustls` + `ring` + X.509 CN 抽出）、MQTT over WebSocket（`:8083/mqtt`、`Sec-WebSocket-Protocol: mqtt` バイナリフレーム対応）。
- **クラッシュセーフ永続化ストレージ (`ferrumqtt-storage`)**：プラガブルな `StorageBackend` として `MemoryStorage` と `WalStorage`（`FM` マジック＋長さ＋CRC32 検証付き追記型 WAL、起動時の破損末尾自動修復、POSIX アトミック `rename` によるスナップショット圧縮）を提供。
- **ホットリロード対応セキュリティ (`ferrumqtt-auth`)**：匿名接続制御、Argon2id / SHA-256 パスワード認証、mTLS 証明書 CN マッピング、`{username}` / `{client_id}` プレースホルダーとワイルドカード包含判定を備えた順序付き ACL エンジンを無停止でホットリロード可能。
- **Linux デーモン・Web コンソール・オブザーバビリティ (`ferrumqttd` & `ferrumqtt-cli`)**：
  - Linux `systemd` `Type=notify` ネイティブ対応（通常パスおよび `@` 抽象名前空間 `$NOTIFY_SOCKET`、`READY=1` / `RELOADING=1` / `WATCHDOG=1` / `STOPPING=1`）。
  - `SIGHUP` による無停止リロード（ユーザー・ACL・ログレベル）、`SIGTERM` / `SIGINT` によるグレースフルシャットダウン（v5 `0x8B` 送信と WAL 圧縮）、PID ファイル管理。
  - `axum` ベースの HTTP 管理・監視 API（`/healthz`、`/readyz`、Prometheus `/metrics`、`/api/v1/stats`、`/api/v1/listeners`、`/api/v1/clients`、`/api/v1/subscriptions`、`/api/v1/retained`、`/api/v1/publish`、`/api/v1/reload`）。
  - **内蔵 Web 管理コンソール**：明るくシンプルなライトテーマ UI をビルド時に単一バイナリへ埋め込み（外部アセット不要）。HTTP 管理ポート（既定 `:9090`）からリアルタイムスループットグラフ、クライアント管理、購読ルート確認、Retained メッセージ閲覧・削除、オンライン Publish デバッグ、Prometheus メトリクス検索が可能です。
  - 管理 CLI（`ferrumqttctl`）および非同期ベンチマークツール（`ferrumqtt-bench`）を同梱。

## ディレクトリ構成とドキュメント

```text
ferrumqtt/
├── Cargo.toml                         # ワークスペース設定および依存関係バージョン固定
├── .github/workflows/
│   ├── ci.yml                         # main / PR 向け自動 fmt・Clippy・テスト・スモークテスト
│   └── release.yml                    # v*.*.* タグプッシュ時の自動 Linux リリース生成
├── crates/
│   ├── ferrumqtt-codec/               # MQTT v3.1.1 / v5.0 ワイヤープロトコルコーデック
│   ├── ferrumqtt-storage/             # MemoryStorage & CRC32 WAL + スナップショットエンジン
│   ├── ferrumqtt-auth/                # Argon2id / SHA-256 / mTLS CN 認証・ACL エンジン
│   ├── ferrumqtt-core/                # TopicTrie ルーター、セッション FSM、メトリクス、TCP/TLS/WS
│   ├── ferrumqttd/                    # Linux デーモン、systemd、シグナル処理、HTTP 管理 API
│   │   └── web/                       # 内蔵 Web 管理コンソール（HTML / CSS / JS / SVG）
│   └── ferrumqtt-cli/                 # ferrumqttctl 管理 CLI & ferrumqtt-bench ベンチマーク
├── config/
│   ├── ferrumqtt.toml                 # メイン設定ファイル例
│   └── users_acl.toml                 # ホットリロード対応ユーザー・ACL テンプレート
├── deploy/
│   ├── systemd/ferrumqttd.service     # セキュリティ強化済み systemd ユニットファイル
│   ├── sysctl/99-ferrumqtt.conf       # Linux 高並列接続向けカーネルチューニング設定
│   └── docker/                        # マルチステージ Dockerfile & docker-compose.yml
├── scripts/
│   ├── generate-dev-certs.sh          # 開発用 CA / Server / mTLS Client 証明書生成スクリプト
│   └── smoke-test.sh                  # mosquitto-clients を用いた E2E 相互運用スモークテスト
└── docs/
    ├── ARCHITECTURE.md                # アーキテクチャ、並列モデル、FSM、WAL 設計（中国語）
    ├── PROTOCOL_SPEC.md               # MQTT v3.1.1 / v5.0 仕様準拠マトリクス（中国語）
    └── OPERATIONS.md                  # Linux デプロイ、systemd、API・メトリクス運用ガイド（中国語）
```

## クイックスタート

### 1. リリースビルド

```bash
cargo build --release --workspace
```

ビルド成果物は `target/release/` に出力されます（`ferrumqttd`、`ferrumqttctl`、`ferrumqtt-bench`）。

### 2. 開発用 TLS / mTLS 証明書の生成（任意）

```bash
./scripts/generate-dev-certs.sh ./certs
```

### 3. ブローカーの起動

```bash
# 設定ファイルを指定して起動
./target/release/ferrumqttd --config config/ferrumqtt.toml

# または CLI オプションで直接上書き起動
./target/release/ferrumqttd \
  --listen 127.0.0.1:1883 \
  --admin-listen 127.0.0.1:9090 \
  --data-dir ./data
```

ブラウザで `http://127.0.0.1:9090/` にアクセスすると、内蔵の **Web 管理コンソール** を利用できます。

### 4. `ferrumqttctl` による管理と送受信テスト

```bash
# Argon2id パスワードハッシュ生成と設定ファイル検証
./target/release/ferrumqttctl hash-password --password 'StrongPassword!' --algorithm argon2
./target/release/ferrumqttctl check-config config/ferrumqtt.toml

# ステータス確認、クライアント・購読・Retained 一覧、ホットリロード
./target/release/ferrumqttctl status
./target/release/ferrumqttctl clients list
./target/release/ferrumqttctl subscriptions
./target/release/ferrumqttctl retained list
./target/release/ferrumqttctl reload

# MQTT v5 簡易サブスクライブ＆パブリッシュ
./target/release/ferrumqttctl sub --host 127.0.0.1:1883 -t "demo/#" -q 2 -c 1
./target/release/ferrumqttctl pub --host 127.0.0.1:1883 -t "demo/hello" -q 2 -m "world"
```

### 5. `mosquitto` クライアントでの接続例

```bash
mosquitto_sub -h 127.0.0.1 -p 1883 -V mqttv5 -t '$share/workers/jobs/#' -q 1
mosquitto_pub -h 127.0.0.1 -p 1883 -V mqttv5 -t 'jobs/1' -q 1 -D publish user-property env linux -m 'run'
```

## テストと検証

```bash
# フォーマットチェックと警告ゼロの静的解析
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings

# 全 18 件のユニットテストおよび E2E 統合テスト
cargo test --workspace

# mosquitto v3.1.1 / v5.0 / TLS / 共有購読 / SIGHUP / SIGTERM 相互運用スモークテスト
./scripts/smoke-test.sh
```

## 自動リリース（GitHub Actions）

本リポジトリには 2 つの GitHub Actions ワークフローが含まれています。

- **CI（`.github/workflows/ci.yml`）**：`main` へのプッシュおよび PR 時に、フォーマット検査・Clippy・全テスト・リリースビルド・`mosquitto` スモークテストを自動実行します。
- **Release（`.github/workflows/release.yml`）**：セマンティックバージョンタグ（`v*.*.*`）のプッシュ、または **Actions → Release → Run workflow** からの手動実行でトリガーされます。

```bash
git tag -a v0.1.0 -m "Release v0.1.0"
git push origin v0.1.0
```

ワークフローは全テストを検証した後、`x86_64-unknown-linux-gnu` バイナリをビルドしてスモークテストを実施し、`ferrumqtt-<tag>-x86_64-unknown-linux-gnu.tar.gz` と `SHA256SUMS.txt` をパッケージ化して、自動生成のリリースノート付きで GitHub Release を公開します（`v0.1.0-rc.1` のように `-` を含むタグは自動的に Pre-release として公開されます）。

## ベンチマーク実測結果

計測環境：Ubuntu 24.04.5 LTS（Linux `6.18.65` x86_64）、4 vCPU、15 GiB RAM、`rustc 1.100.0 --release`。ローカルループバック経由で `wal` ストレージ有効の `ferrumqttd`（`max_inflight_queue=16384`）に接続して計測：

| シナリオ | モード | ペイロード | 送信 / 期待配信 / 実配信 | 所要時間 | パブリッシュ速度 | 配信スループット | レイテンシ `p50 / p95 / p99` (µs) |
| --- | --- | :---: | :---: | :---: | :---: | :---: | :---: |
| QoS 0 ファンアウト (`4p×4s×5000`) | ブロードキャスト | 128 B | 20,000 / 80,000 / 68,670¹ | 2.119 s | 2,311,149 msg/s | 32,406 msg/s (3.96 MB/s) | 67,270 / 103,861 / 108,250 |
| QoS 0 共有 (`4p×4s×10000`) | `$share` | 128 B | 40,000 / 40,000 / 40,000 | 0.106 s | 1,801,901 msg/s | **378,704 msg/s (46.23 MB/s)** | 55,573 / 82,944 / 88,158 |
| QoS 1 共有 (`4p×4s×2500`) | `$share` | 128 B | 10,000 / 10,000 / 10,000 | 0.205 s | 48,794 msg/s | **48,756 msg/s (5.95 MB/s)** | **71 / 175 / 417** |
| QoS 2 共有 (`4p×4s×1500`) | `$share` | 128 B | 6,000 / 6,000 / 6,000 | 0.181 s | 33,206 msg/s | **33,192 msg/s (4.05 MB/s)** | **57 / 146 / 371** |

> ¹ QoS 0 ファンアウトのバースト送信（2.31M msg/s）では、1 サブスクライバーあたりの有界キュー（`16384`）を超過した `11,330` 件が設計通りバックプレッシャーにより破棄され（`/api/v1/stats` の `messages_dropped_total=11330` と完全一致）、末尾の 2 秒タイムアウト待機が平均スループットを下げています。

再現コマンド：
```bash
./target/release/ferrumqtt-bench --host 127.0.0.1:1883 --qos 0 --pubs 4 --subs 4 --count 10000 --size 128 --shared
./target/release/ferrumqtt-bench --host 127.0.0.1:1883 --qos 1 --pubs 4 --subs 4 --count 2500 --size 128 --shared
./target/release/ferrumqtt-bench --host 127.0.0.1:1883 --qos 2 --pubs 4 --subs 4 --count 1500 --size 128 --shared
```

## Linux デプロイ・ライセンス

systemd ユニット設定、カーネルチューニング、HTTP 管理 API、Prometheus メトリクスの詳細は [docs/OPERATIONS.md](docs/OPERATIONS.md) を参照してください。

**[MIT + NO CLAUDE License (MITNC-1.0)](LICENSE)**（`SPDX-License-Identifier: LicenseRef-MITNC-1.0`）の下で公開されています（Anthropic, PBC および Claude システムを除くすべての利用者に対して MIT 相当の権利を許諾するソースアベイラブルライセンスであり、OSI オープンソースライセンスではありません）。
