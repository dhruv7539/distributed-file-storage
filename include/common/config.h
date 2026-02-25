#pragma once

#include <string>
#include <vector>
#include <cstdint>
#include <nlohmann/json.hpp>

namespace dfs {

struct PeerConfig {
    std::string id;
    std::string address;  // host:port
};

struct MasterConfig {
    std::string id;
    std::string address;
    std::string raft_address;
    std::vector<PeerConfig> peers;
    int replication_factor = 3;
    int64_t chunk_size_bytes = 64 * 1024 * 1024;  // 64 MB
    int heartbeat_interval_ms = 5000;
    std::string data_dir = "/tmp/dfs/master";
};

struct ChunkServerConfig {
    std::string id;
    std::string address;
    std::string master_address;
    std::string data_dir = "/tmp/dfs/chunk";
    int64_t max_storage_bytes = 10LL * 1024 * 1024 * 1024;  // 10 GB
    int heartbeat_interval_ms = 3000;
};

struct ClientConfig {
    std::string master_address;
    int64_t chunk_size_bytes = 64 * 1024 * 1024;
    int max_retries = 3;
    int timeout_ms = 5000;
};

MasterConfig load_master_config(const std::string& path);
ChunkServerConfig load_chunk_config(const std::string& path);
ClientConfig load_client_config(const std::string& path);

}  // namespace dfs
