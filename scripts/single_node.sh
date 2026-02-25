#!/bin/bash
# Start a minimal single-master + single-chunk-server setup for development/testing.
#
# Usage: ./scripts/single_node.sh [build_dir]

set -e

BUILD_DIR="${1:-build}"
SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
PROJECT_DIR="$(dirname "$SCRIPT_DIR")"
CONFIG_DIR="$PROJECT_DIR/config"

rm -rf /tmp/dfs
mkdir -p /tmp/dfs

echo "Starting single-node DFS..."

# Start master (no peers = single-node Raft, auto-becomes leader)
cat > /tmp/dfs/single_master.json <<EOF
{
    "id": "master-0",
    "address": "0.0.0.0:50051",
    "raft_address": "0.0.0.0:50061",
    "replication_factor": 1,
    "chunk_size_bytes": 67108864,
    "heartbeat_interval_ms": 5000,
    "data_dir": "/tmp/dfs/master-0",
    "peers": []
}
EOF

cat > /tmp/dfs/single_chunk.json <<EOF
{
    "id": "chunk-0",
    "address": "0.0.0.0:50100",
    "master_address": "localhost:50051",
    "data_dir": "/tmp/dfs/chunk-0",
    "max_storage_bytes": 10737418240,
    "heartbeat_interval_ms": 3000
}
EOF

"$BUILD_DIR/master_server" /tmp/dfs/single_master.json &
MASTER_PID=$!
sleep 2

"$BUILD_DIR/chunk_server" /tmp/dfs/single_chunk.json &
CHUNK_PID=$!
sleep 1

echo ""
echo "Single-node DFS running:"
echo "  Master: localhost:50051 (PID $MASTER_PID)"
echo "  Chunk:  localhost:50100 (PID $CHUNK_PID)"
echo ""
echo "  CLI:       $BUILD_DIR/dfs_cli ls /"
echo "  Benchmark: $BUILD_DIR/dfs_benchmark --clients 4 --ops 1000"
echo ""
echo "Press Ctrl+C to stop."

echo "$MASTER_PID $CHUNK_PID" > /tmp/dfs/cluster.pids
wait
