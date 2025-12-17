#!/bin/bash
# Single-node integration test for raft-simulator (HTTP REST)
# Assumes you ran `cargo build -p server --release` in src directory
# and built binary at ../target/release/server (run from repo root).

set -euo pipefail
ROOT_DIR="$(cd "$(dirname "$0")/.." && pwd)"
SRC_DIR="$ROOT_DIR/src"
BIN="$SRC_DIR/target/release/server"
DATA_DIR="$ROOT_DIR/data/node-1"

NODE_ID=node-1
NODE_ADDR=127.0.0.1:50051
HTTP_ADDR=127.0.0.1:3000
RAFT_PEERS=""

mkdir -p "$DATA_DIR"

echo "Starting single Raft node (leader by design)..."
# Start node in background
NODE_ID=$NODE_ID NODE_ADDR=$NODE_ADDR HTTP_ADDR=$HTTP_ADDR RAFT_PEERS="$RAFT_PEERS" DATA_DIR=$DATA_DIR "$BIN" &
PID=$!

# Ensure node has time to start
sleep 1

# Helper to pretty-run curl and show expected vs actual
run() {
  echo -e "\n$1"
  eval "$1"
}

echo "=== Test 1: ping ==="
run "curl -sS http://$HTTP_ADDR/ping | jq -r .data"
# Expect: PONG

echo "=== Test 2: get unknown key (should return null / empty) ==="
run "curl -sS http://$HTTP_ADDR/kv/missing | jq -r .data"
# Expect: null

echo "=== Test 3: set key 'k1' -> 'satu' ==="
run "curl -sS -X POST http://$HTTP_ADDR/execute -H 'Content-Type: application/json' -d '{\"op\":\"set\",\"key\":\"k1\",\"value\":\"satu\"}' | jq -r 'if .success and (.data==null) then \"OK\" else . end'"
# Expect: OK

echo "=== Test 4: append 'dua' to 'k1' ==="
run "curl -sS -X POST http://$HTTP_ADDR/execute -H 'Content-Type: application/json' -d '{\"op\":\"append\",\"key\":\"k1\",\"value\":\"dua\"}' | jq -r 'if .success and (.data==null) then \"OK\" else . end'"
# Expect: OK

echo "=== Test 5: get k1 (should be 'satudua') ==="
run "curl -sS http://$HTTP_ADDR/kv/k1 | jq -r .data"
# Expect: satudua

echo "=== Test 6: strln k1 (should be 7) ==="
# No direct strln REST endpoint; use execute with op=strln
run "curl -sS -X POST http://$HTTP_ADDR/execute -H 'Content-Type: application/json' -d '{\"op\":\"strln\",\"key\":\"k1\"}' | jq -r .data"
# Expect: 7

echo "=== Test 7: del k1 (should return 'satudua') ==="
run "curl -sS -X POST http://$HTTP_ADDR/execute -H 'Content-Type: application/json' -d '{\"op\":\"del\",\"key\":\"k1\"}' | jq -r .data"
# Expect: satudua

echo "=== Test 8: get k1 (should be null/empty) ==="
run "curl -sS http://$HTTP_ADDR/kv/k1 | jq -r .data"
# Expect: null

# Shutdown node
echo "Stopping node (pid $PID)"
kill $PID || true
wait $PID 2>/dev/null || true

echo "Single-node tests completed."
