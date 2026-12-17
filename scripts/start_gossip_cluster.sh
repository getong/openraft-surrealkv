#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")/.."
node_count=${1:-3}
if [[ ! "$node_count" =~ ^[1-9][0-9]*$ ]] || (( node_count > 100 )); then
    echo "Usage: bash scripts/start_gossip_cluster.sh [node-count: 1..100]" >&2
    exit 1
fi

cargo build --bin openraft-surrealkv --target-dir "${CARGO_TARGET_DIR:-target}"
binary="${CARGO_TARGET_DIR:-target}/debug/openraft-surrealkv"
processes=()
cleanup() {
    trap - EXIT INT TERM
    for process in "${processes[@]}"; do
        kill -INT "$process" 2>/dev/null || true
    done
    wait || true
}
trap cleanup EXIT INT TERM

for (( node_id=1; node_id<=node_count; node_id++ )); do
    bootstrap=false
    if (( node_id == 1 )); then bootstrap=true; fi
    "$binary" \
        --node-id "$node_id" \
        --listen-addr "127.0.0.1:$((50050 + node_id))" \
        --http-port "$((8079 + node_id))" \
        --data-dir "data/gossip/node_${node_id}" \
        --gossip --cluster-id local-gossip \
        --gossip-listen-addr "127.0.0.1:$((60000 + node_id))" \
        --gossip-seeds 127.0.0.1:60001 \
        --target-voters 3 --bootstrap="$bootstrap" \
        > "${TMPDIR:-/tmp}/openraft-gossip-${node_id}.log" 2>&1 &
    processes+=("$!")
done

echo "Started ${node_count} nodes; data: data/gossip; logs: ${TMPDIR:-/tmp}/openraft-gossip-*.log"
echo "Inspect membership: curl http://127.0.0.1:8080/cluster"
echo "Ctrl+C stops this cluster and retains its data."
wait
