#!/bin/bash
# Stop all DFS cluster processes

PID_FILE="/tmp/dfs/cluster.pids"

if [ -f "$PID_FILE" ]; then
    PIDS=$(cat "$PID_FILE")
    echo "Stopping DFS cluster processes: $PIDS"
    for pid in $PIDS; do
        if kill -0 "$pid" 2>/dev/null; then
            kill "$pid"
            echo "  Stopped PID $pid"
        fi
    done
    rm -f "$PID_FILE"
    echo "Cluster stopped."
else
    echo "No PID file found. Attempting to kill by process name..."
    pkill -f master_server 2>/dev/null && echo "  Stopped master servers"
    pkill -f chunk_server 2>/dev/null && echo "  Stopped chunk servers"
    echo "Done."
fi
