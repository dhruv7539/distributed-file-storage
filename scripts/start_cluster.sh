#!/bin/bash
# Start a full DFS cluster locally:
#   - 3 master servers (Raft consensus group)
#   - 3 chunk servers
#
# Usage: ./scripts/start_cluster.sh [build_dir]

set -e

BUILD_DIR="${1:-build}"
SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
PROJECT_DIR="$(dirname "$SCRIPT_DIR")"
CONFIG_DIR="$PROJECT_DIR/config"

# Clean up previous state
rm -rf /tmp/dfs
mkdir -p /tmp/dfs

echo "============================================"
echo "  Starting DFS Cluster"
echo "============================================"

# Start master servers
echo "[1/6] Starting master-0 (leader candidate)..."
"$BUILD_DIR/master_server" "$CONFIG_DIR/master.json" &
MASTER0_PID=$!
sleep 1

echo "[2/6] Starting master-1..."
"$BUILD_DIR/master_server" "$CONFIG_DIR/master1.json" &
MASTER1_PID=$!
sleep 1

echo "[3/6] Starting master-2..."
"$BUILD_DIR/master_server" "$CONFIG_DIR/master2.json" &
MASTER2_PID=$!
sleep 2  # Wait for leader election

# Start chunk servers
echo "[4/6] Starting chunk-0..."
"$BUILD_DIR/chunk_server" "$CONFIG_DIR/chunk0.json" &
CHUNK0_PID=$!

echo "[5/6] Starting chunk-1..."
"$BUILD_DIR/chunk_server" "$CONFIG_DIR/chunk1.json" &
CHUNK1_PID=$!

echo "[6/6] Starting chunk-2..."
"$BUILD_DIR/chunk_server" "$CONFIG_DIR/chunk2.json" &
CHUNK2_PID=$!

echo ""
echo "============================================"
echo "  Cluster Started"
echo "============================================"
echo "  Masters:  localhost:50051, :50052, :50053"
echo "  Chunks:   localhost:50100, :50101, :50102"
echo "  PIDs:     $MASTER0_PID $MASTER1_PID $MASTER2_PID $CHUNK0_PID $CHUNK1_PID $CHUNK2_PID"
echo ""
echo "  Use the CLI:  $BUILD_DIR/dfs_cli ls /"
echo "  Run benchmark: $BUILD_DIR/dfs_benchmark"
echo ""
echo "  Press Ctrl+C to stop all servers"
echo "============================================"

# Save PIDs to file for stop script
echo "$MASTER0_PID $MASTER1_PID $MASTER2_PID $CHUNK0_PID $CHUNK1_PID $CHUNK2_PID" > /tmp/dfs/cluster.pids

# Wait for any child to exit
wait
