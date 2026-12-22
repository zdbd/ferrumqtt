#!/usr/bin/env bash
set -euo pipefail

OUT_DIR="${1:-./certs}"
mkdir -p "$OUT_DIR"

echo "Generating dev CA, server, and client certificates in $OUT_DIR ..."

# 1. CA
openssl req -x509 -newkey rsa:2048 -nodes \
  -keyout "$OUT_DIR/ca.key" \
  -out "$OUT_DIR/ca.pem" \
  -days 365 \
  -subj "/CN=ferrumqtt-dev-ca" >/dev/null 2>&1

# 2. Server cert with SAN for localhost / 127.0.0.1
cat > "$OUT_DIR/server_ext.cnf" <<EOF
basicConstraints=CA:FALSE
keyUsage=digitalSignature,keyEncipherment
extendedKeyUsage=serverAuth
subjectAltName=DNS:localhost,IP:127.0.0.1
EOF

openssl req -newkey rsa:2048 -nodes \
  -keyout "$OUT_DIR/server.key" \
  -out "$OUT_DIR/server.csr" \
  -subj "/CN=localhost" >/dev/null 2>&1

openssl x509 -req -in "$OUT_DIR/server.csr" \
  -CA "$OUT_DIR/ca.pem" -CAkey "$OUT_DIR/ca.key" -CAcreateserial \
  -out "$OUT_DIR/server.pem" -days 365 \
  -extfile "$OUT_DIR/server_ext.cnf" >/dev/null 2>&1

# 3. Client cert (mTLS CN=device-001)
cat > "$OUT_DIR/client_ext.cnf" <<EOF
basicConstraints=CA:FALSE
keyUsage=digitalSignature
extendedKeyUsage=clientAuth
EOF

openssl req -newkey rsa:2048 -nodes \
  -keyout "$OUT_DIR/client.key" \
  -out "$OUT_DIR/client.csr" \
  -subj "/CN=device-001" >/dev/null 2>&1

openssl x509 -req -in "$OUT_DIR/client.csr" \
  -CA "$OUT_DIR/ca.pem" -CAkey "$OUT_DIR/ca.key" -CAcreateserial \
  -out "$OUT_DIR/client.pem" -days 365 \
  -extfile "$OUT_DIR/client_ext.cnf" >/dev/null 2>&1

rm -f "$OUT_DIR"/*.csr "$OUT_DIR"/*.cnf "$OUT_DIR"/*.srl
chmod 600 "$OUT_DIR"/*.key
echo "Done: ca.pem, server.pem, server.key, client.pem, client.key"
