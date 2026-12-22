#!/usr/bin/env bash
# Start/stop a 5-node chakreDB cluster as separate processes on localhost.
#   scripts/cluster.sh start | stop | status | kill <node-id> | restart <node-id>
set -euo pipefail
cd "$(dirname "$0")/.."
CONFIG=deploy/cluster.json
NODES=(n1 n2 n3 n4 n5)
mkdir -p data logs

start_node() {
  ./bin/chakredb start --config "$CONFIG" --id "$1" --data "data/$1" >"logs/$1.log" 2>&1 &
  echo $! >"data/$1.pid"
  echo "started $1 (pid $!, log logs/$1.log)"
}

stop_node() {
  if [[ -f "data/$1.pid" ]]; then
    kill "$(cat "data/$1.pid")" 2>/dev/null || true
    rm -f "data/$1.pid"
    echo "stopped $1"
  fi
}

case "${1:-}" in
  start)
    go build -o bin/ ./cmd/...
    for n in "${NODES[@]}"; do start_node "$n"; done
    echo "SQL: psql -h 127.0.0.1 -p 5441   |   ./bin/chakrecli --addr 127.0.0.1:8081"
    ;;
  stop) for n in "${NODES[@]}"; do stop_node "$n"; done ;;
  kill) # simulate a crash with SIGKILL
    kill -9 "$(cat "data/$2.pid")" && rm -f "data/$2.pid" && echo "killed $2" ;;
  restart) stop_node "$2"; start_node "$2" ;;
  status) curl -s 127.0.0.1:8081/status ;;
  *) echo "usage: $0 start|stop|status|kill <id>|restart <id>"; exit 2 ;;
esac
