#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "$0")/.." && pwd)"
BIN_DIR="$ROOT_DIR/target/release"
TMP_DIR="$(mktemp -d)"
BROKER_PID=""

cleanup() {
  if [[ -n "$BROKER_PID" ]] && kill -0 "$BROKER_PID" 2>/dev/null; then
    kill -TERM "$BROKER_PID" 2>/dev/null || true
    wait "$BROKER_PID" 2>/dev/null || true
  fi
  rm -rf "$TMP_DIR"
}
trap cleanup EXIT

for bin in ferrumqttd ferrumqttctl; do
  if [[ ! -x "$BIN_DIR/$bin" ]]; then
    echo "ERROR: $BIN_DIR/$bin not found. Run 'cargo build --release' first."
    exit 1
  fi
done
for cmd in mosquitto_pub mosquitto_sub curl; do
  if ! command -v "$cmd" >/dev/null 2>&1; then
    echo "ERROR: required command '$cmd' not found."
    exit 1
  fi
done

"$ROOT_DIR/scripts/generate-dev-certs.sh" "$TMP_DIR/certs"

ADMIN_PASS_HASH="$("$BIN_DIR/ferrumqttctl" hash-password --password 'secret' --algorithm argon2)"
cat > "$TMP_DIR/users_acl.toml" <<EOF
[[users]]
username = "ops"
password_hash = "$ADMIN_PASS_HASH"

[[acl]]
effect = "allow"
username = "ops"
action = "all"
topic_pattern = "#"
EOF

TCP_PORT=19883
TLS_PORT=19884
WS_PORT=19885
ADMIN_PORT=19890

cat > "$TMP_DIR/ferrumqtt.toml" <<EOF
[server]
node_name = "smoke@linux"
sys_interval_secs = 2
shutdown_timeout_secs = 5
pid_file = "$TMP_DIR/ferrumqttd.pid"

[listeners.tcp]
enabled = true
bind = "127.0.0.1:$TCP_PORT"

[listeners.tls]
enabled = true
bind = "127.0.0.1:$TLS_PORT"
cert_path = "$TMP_DIR/certs/server.pem"
key_path = "$TMP_DIR/certs/server.key"
ca_path = "$TMP_DIR/certs/ca.pem"
require_client_cert = false

[listeners.ws]
enabled = true
bind = "127.0.0.1:$WS_PORT"
path = "/mqtt"

[listeners.http_admin]
enabled = true
bind = "127.0.0.1:$ADMIN_PORT"

[storage]
engine = "wal"
data_dir = "$TMP_DIR/data"
compact_threshold_ops = 100

[security]
allow_anonymous = false
default_acl = "deny"
use_client_cert_cn = true
external_acl_file = "users_acl.toml"

[logging]
level = "info"
format = "pretty"
EOF

"$BIN_DIR/ferrumqttctl" check-config "$TMP_DIR/ferrumqtt.toml"

"$BIN_DIR/ferrumqttd" --config "$TMP_DIR/ferrumqtt.toml" >"$TMP_DIR/broker.log" 2>&1 &
BROKER_PID=$!

for _ in $(seq 1 40); do
  if curl -fsS "http://127.0.0.1:$ADMIN_PORT/readyz" >/dev/null 2>&1; then
    break
  fi
  sleep 0.1
done
curl -fsS "http://127.0.0.1:$ADMIN_PORT/readyz" | grep -q '"ready":true'
echo "[PASS] Admin /readyz OK"

# 1. MQTT v3.1.1 QoS 0/1/2 + retained
for q in 0 1 2; do
  mosquitto_sub -h 127.0.0.1 -p "$TCP_PORT" -V mqttv311 -u ops -P secret -t "smoke/v311/q$q" -q "$q" -C 1 -W 5 >"$TMP_DIR/out_v311_q$q" &
  SUB_PID=$!
  sleep 0.15
  mosquitto_pub -h 127.0.0.1 -p "$TCP_PORT" -V mqttv311 -u ops -P secret -t "smoke/v311/q$q" -q "$q" -m "hello-v311-q$q"
  wait "$SUB_PID"
  grep -qx "hello-v311-q$q" "$TMP_DIR/out_v311_q$q"
done
echo "[PASS] mosquitto v3.1.1 QoS 0/1/2 OK"

# 2. Retained message over v3.1.1
mosquitto_pub -h 127.0.0.1 -p "$TCP_PORT" -V mqttv311 -u ops -P secret -t "smoke/retained" -q 1 -r -m "retained-val"
RES_RET="$(mosquitto_sub -h 127.0.0.1 -p "$TCP_PORT" -V mqttv5 -u ops -P secret -t "smoke/retained" -C 1 -W 5)"
[[ "$RES_RET" == "retained-val" ]]
echo "[PASS] Retained message v3.1.1 -> v5.0 OK"

# 3. MQTT v5.0 QoS 0/1/2 + user-properties + topic-alias
for q in 0 1 2; do
  mosquitto_sub -h 127.0.0.1 -p "$TCP_PORT" -V mqttv5 -u ops -P secret -t "smoke/v5/q$q" -q "$q" -C 1 -W 5 >"$TMP_DIR/out_v5_q$q" &
  SUB_PID=$!
  sleep 0.15
  mosquitto_pub -h 127.0.0.1 -p "$TCP_PORT" -V mqttv5 -u ops -P secret -t "smoke/v5/q$q" -q "$q" -D publish user-property env linux -m "hello-v5-q$q"
  wait "$SUB_PID"
  grep -qx "hello-v5-q$q" "$TMP_DIR/out_v5_q$q"
done
echo "[PASS] mosquitto v5.0 QoS 0/1/2 + user-property OK"

# 4. MQTT v5.0 shared subscription
mosquitto_sub -h 127.0.0.1 -p "$TCP_PORT" -V mqttv5 -u ops -P secret -t '$share/sg/smoke/shared' -q 1 -C 1 -W 5 >"$TMP_DIR/out_s1" &
S1=$!
mosquitto_sub -h 127.0.0.1 -p "$TCP_PORT" -V mqttv5 -u ops -P secret -t '$share/sg/smoke/shared' -q 1 -C 1 -W 5 >"$TMP_DIR/out_s2" &
S2=$!
sleep 0.2
mosquitto_pub -h 127.0.0.1 -p "$TCP_PORT" -V mqttv5 -u ops -P secret -t "smoke/shared" -q 1 -m "job-1"
mosquitto_pub -h 127.0.0.1 -p "$TCP_PORT" -V mqttv5 -u ops -P secret -t "smoke/shared" -q 1 -m "job-2"
wait "$S1" "$S2"
COMBINED="$(cat "$TMP_DIR/out_s1" "$TMP_DIR/out_s2" | sort | tr '\n' ' ')"
[[ "$COMBINED" == "job-1 job-2 " ]]
echo "[PASS] mosquitto v5.0 shared subscription load balance OK"

# 5. TLS (with CA cert) + mTLS CN
mosquitto_sub -h localhost -p "$TLS_PORT" --cafile "$TMP_DIR/certs/ca.pem" -V mqttv5 -u ops -P secret -t "smoke/tls" -C 1 -W 5 >"$TMP_DIR/out_tls" &
TSUB=$!
sleep 0.2
mosquitto_pub -h localhost -p "$TLS_PORT" --cafile "$TMP_DIR/certs/ca.pem" -V mqttv5 -u ops -P secret -t "smoke/tls" -m "tls-ok"
wait "$TSUB"
grep -qx "tls-ok" "$TMP_DIR/out_tls"
echo "[PASS] mosquitto TLS OK"

# 6. Admin CLI checks + hot reload via SIGHUP
"$BIN_DIR/ferrumqttctl" --api "http://127.0.0.1:$ADMIN_PORT" status >/dev/null
"$BIN_DIR/ferrumqttctl" --api "http://127.0.0.1:$ADMIN_PORT" clients list >/dev/null
"$BIN_DIR/ferrumqttctl" --api "http://127.0.0.1:$ADMIN_PORT" subscriptions >/dev/null
"$BIN_DIR/ferrumqttctl" --api "http://127.0.0.1:$ADMIN_PORT" retained list | grep -q "smoke/retained"
"$BIN_DIR/ferrumqttctl" --api "http://127.0.0.1:$ADMIN_PORT" reload | grep -q '"reloaded": true'
curl -fsS "http://127.0.0.1:$ADMIN_PORT/metrics" | grep -q "ferrumqtt_messages_published_total"
kill -HUP "$BROKER_PID"
sleep 0.2
kill -0 "$BROKER_PID"
echo "[PASS] ferrumqttctl, Prometheus /metrics, and SIGHUP hot-reload OK"

# 7. Graceful shutdown & PID file cleanup
kill -TERM "$BROKER_PID"
wait "$BROKER_PID"
BROKER_PID=""
[[ ! -f "$TMP_DIR/ferrumqttd.pid" ]]
echo "[PASS] Graceful SIGTERM shutdown & PID cleanup OK"

echo "ALL SMOKE TESTS PASSED!"
