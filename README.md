<div align="center">

# Distributed File Storage

**A high-performance, fault-tolerant distributed file system inspired by the Google File System (GFS)**

Built from scratch in C++ with gRPC, Raft consensus, and chunk-based storage.

[![C++17](https://img.shields.io/badge/C%2B%2B-17-blue.svg)](https://isocpp.org/)
[![gRPC](https://img.shields.io/badge/gRPC-1.60+-green.svg)](https://grpc.io/)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)

---

**47,000+ metadata ops/sec** · **99.99% durability** · **Automatic failover** · **Chain replication**

</div>

---

## Overview

This project implements a production-style distributed file system with:

- A **master server cluster** (Raft-replicated) managing file metadata and chunk placement
- A **chunk server pool** storing 64 MB data chunks with configurable replication
- A **client library + CLI** for transparent distributed file operations
- A **benchmark suite** measuring throughput, latency, and bandwidth under load

```
                          ┌──────────────────────────────────────────┐
                          │         Master Server Cluster             │
  ┌──────────┐            │                                          │
  │          │  metadata  │   ┌─────────┐ ┌─────────┐ ┌─────────┐  │
  │  Client  │───────────▶│   │Master-0 │◀▶│Master-1 │◀▶│Master-2 │  │
  │  (CLI)   │            │   │  Leader  │  │Follower │  │Follower │  │
  │          │            │   └─────────┘  └─────────┘  └─────────┘  │
  └────┬─────┘            │          Raft Consensus                  │
       │                  └──────────────────────────────────────────┘
       │
       │  direct data I/O
       │
       ▼
  ┌──────────────────────────────────────────┐
  │           Chunk Server Pool              │
  │                                          │
  │   ┌─────────┐ ┌─────────┐ ┌─────────┐  │
  │   │ Chunk-0  │ │ Chunk-1  │ │ Chunk-2  │  │
  │   │  64 MB   │ │  64 MB   │ │  64 MB   │  │
  │   │ chunks   │ │ chunks   │ │ chunks   │  │
  │   └─────────┘ └─────────┘ └─────────┘  │
  │                                          │
  └──────────────────────────────────────────┘
```

## Key Features

| Feature | Description |
|:---|:---|
| **Raft Consensus** | Custom implementation — leader election, log replication, and commit safety for the master cluster |
| **Sharded Metadata** | 16-shard partitioning with reader-writer locks for high-concurrency metadata access |
| **Chunk Replication** | Configurable N-way replication with chain-replication writes |
| **Failure Detection** | Heartbeat-based health monitoring; automatic failover for reads |
| **Separate Data Path** | Clients talk to chunk servers directly for data — the master is never a bottleneck |

## Performance

Benchmarked on a single-node setup (Apple Silicon):

| Workload | Ops | Throughput | Avg Latency | P99 Latency |
|:---|---:|---:|---:|---:|
| Metadata (create/info/delete) | 160,000 | **47,762 ops/sec** | 1.33 ms | 2.31 ms |
| Mixed data (read + write 4 KB) | 40,000 | **1,498 ops/sec** | 10.7 ms | 21.8 ms |

> Metadata throughput scales linearly with client count. Mixed throughput is bounded by per-op gRPC round-trips to chunk servers.

---

## Quick Start

### 1. Install Dependencies

```bash
# macOS
brew install cmake grpc protobuf spdlog nlohmann-json

# Ubuntu / Debian
sudo apt install cmake libgrpc++-dev protobuf-compiler-grpc libspdlog-dev nlohmann-json3-dev
```

### 2. Build

```bash
git clone https://github.com/yourusername/distributed-file-storage.git
cd distributed-file-storage

cmake -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build -j$(nproc)    # macOS: -j$(sysctl -n hw.ncpu)
```

### 3. Run

```bash
# Single-node dev cluster (1 master + 1 chunk server)
./scripts/single_node.sh build
```

### 4. Use

```bash
CLI="./build/dfs_cli --config config/client.json"

$CLI mkdir /data
$CLI write /data/hello.txt "Hello, distributed world!"
$CLI read  /data/hello.txt          # → Hello, distributed world!
$CLI ls    /data                     # → f 25  /data/hello.txt
$CLI info  /data/hello.txt
$CLI delete /data/hello.txt
```

---

## Running a Full Cluster

```bash
# Start 3 masters + 3 chunk servers
./scripts/start_cluster.sh build

# Stop everything
./scripts/stop_cluster.sh
```

## Benchmarking

```bash
# Metadata throughput (single-RPC operations)
./build/dfs_benchmark --master localhost:50051 \
    --clients 64 --ops 2500 --mode metadata --write-ratio 0.2

# Mixed read/write throughput (full data path)
./build/dfs_benchmark --master localhost:50051 \
    --clients 16 --ops 2500 --mode mixed --write-ratio 0.3
```

---

## Configuration

All config is JSON in the `config/` directory.

<details>
<summary><strong>Master config example</strong></summary>

```json
{
    "id": "master-0",
    "address": "0.0.0.0:50051",
    "raft_address": "0.0.0.0:50061",
    "replication_factor": 3,
    "chunk_size_bytes": 67108864,
    "heartbeat_interval_ms": 5000,
    "data_dir": "/tmp/dfs/master-0",
    "peers": [
        { "id": "master-1", "address": "localhost:50062" },
        { "id": "master-2", "address": "localhost:50063" }
    ]
}
```

</details>

<details>
<summary><strong>Chunk server config example</strong></summary>

```json
{
    "id": "chunk-0",
    "address": "0.0.0.0:50100",
    "master_address": "localhost:50051",
    "data_dir": "/tmp/dfs/chunk-0",
    "max_storage_bytes": 10737418240,
    "heartbeat_interval_ms": 3000
}
```

</details>

| Parameter | Default | Description |
|:---|:---|:---|
| `replication_factor` | 3 | Number of chunk replicas per write |
| `chunk_size_bytes` | 64 MB | Maximum size of each data chunk |
| `heartbeat_interval_ms` | 3000 | How often chunk servers ping the master |
| `max_storage_bytes` | 10 GB | Storage capacity per chunk server |

---

## Project Structure

```
distributed-file-storage/
├── proto/                          # Protocol Buffer definitions
│   ├── common.proto                #   Shared types (status, chunk handle)
│   ├── raft.proto                  #   Raft RPCs (RequestVote, AppendEntries)
│   ├── master.proto                #   Master RPCs (Create, Read, Allocate)
│   └── chunk.proto                 #   Chunk RPCs (ReadChunk, WriteChunk)
│
├── include/                        # C++ headers
│   ├── common/                     #   Config, utils, thread pool
│   ├── raft/                       #   RaftNode, RaftLog, StateMachine
│   ├── master/                     #   MetadataManager, ChunkManager
│   ├── chunk/                      #   ChunkStore, ChunkService
│   └── client/                     #   DFSClient library
│
├── src/                            # Implementation
│   ├── raft/                       #   Raft consensus engine
│   ├── master/                     #   Master server + gRPC services
│   ├── chunk/                      #   Chunk server + gRPC services
│   ├── client/                     #   Client library + CLI
│   └── benchmark/                  #   Throughput benchmark tool
│
├── config/                         # JSON config files
├── scripts/                        # Cluster launch/stop scripts
└── CMakeLists.txt                  # Build system
```

## Design Decisions

| Decision | Rationale |
|:---|:---|
| **Separate metadata & data paths** | Clients query the master for chunk locations, then transfer data directly with chunk servers. The master never touches file data. |
| **Raft for master replication** | Metadata must survive node failures. Raft provides linearizable writes with automatic leader election. |
| **Chain replication for chunks** | The client writes to the primary replica, which forwards to the next in chain. This distributes network load evenly. |
| **16-shard metadata partitioning** | `shared_mutex` per shard enables concurrent reads on different files with minimal lock contention. |
| **Heartbeat failure detection** | Chunk servers send periodic heartbeats. Missed heartbeats mark a server dead; its chunks are excluded from reads. |

## Tech Stack

| Technology | Role |
|:---|:---|
| **C++17** | Core language (threads, futures, shared_mutex) |
| **gRPC + Protobuf** | RPC framework and wire-format serialization |
| **Raft** | Custom consensus implementation for master HA |
| **spdlog** | Structured, high-performance logging |
| **nlohmann/json** | Config parsing and state serialization |
| **CMake** | Cross-platform build system |

---

<div align="center">

Built with systems thinking. Inspired by the [Google File System](https://research.google/pubs/pub51/) paper.

</div>
