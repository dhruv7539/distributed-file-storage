#include "common/config.h"

#include <fstream>
#include <stdexcept>
#include <spdlog/spdlog.h>

namespace dfs {

using json = nlohmann::json;

MasterConfig load_master_config(const std::string& path) {
    std::ifstream f(path);
    if (!f.is_open()) {
        throw std::runtime_error("Cannot open config file: " + path);
    }

    json j;
    f >> j;
    MasterConfig cfg;

    cfg.id = j.value("id", "master-0");
    cfg.address = j.value("address", "0.0.0.0:50051");
    cfg.raft_address = j.value("raft_address", "0.0.0.0:50061");
    cfg.replication_factor = j.value("replication_factor", 3);
    cfg.chunk_size_bytes = j.value("chunk_size_bytes", 64 * 1024 * 1024);
    cfg.heartbeat_interval_ms = j.value("heartbeat_interval_ms", 5000);
    cfg.data_dir = j.value("data_dir", "/tmp/dfs/master");

    if (j.contains("peers")) {
        for (auto& p : j["peers"]) {
            PeerConfig peer;
            peer.id = p.value("id", "");
            peer.address = p.value("address", "");
            cfg.peers.push_back(peer);
        }
    }

    spdlog::info("Loaded master config: id={}, address={}, peers={}",
                 cfg.id, cfg.address, cfg.peers.size());
    return cfg;
}

ChunkServerConfig load_chunk_config(const std::string& path) {
    std::ifstream f(path);
    if (!f.is_open()) {
        throw std::runtime_error("Cannot open config file: " + path);
    }

    json j;
    f >> j;
    ChunkServerConfig cfg;

    cfg.id = j.value("id", "chunk-0");
    cfg.address = j.value("address", "0.0.0.0:50100");
    cfg.master_address = j.value("master_address", "localhost:50051");
    cfg.data_dir = j.value("data_dir", "/tmp/dfs/chunk");
    cfg.max_storage_bytes = j.value("max_storage_bytes", 10LL * 1024 * 1024 * 1024);
    cfg.heartbeat_interval_ms = j.value("heartbeat_interval_ms", 3000);

    spdlog::info("Loaded chunk config: id={}, address={}, master={}",
                 cfg.id, cfg.address, cfg.master_address);
    return cfg;
}

ClientConfig load_client_config(const std::string& path) {
    std::ifstream f(path);
    if (!f.is_open()) {
        throw std::runtime_error("Cannot open config file: " + path);
    }

    json j;
    f >> j;
    ClientConfig cfg;

    cfg.master_address = j.value("master_address", "localhost:50051");
    cfg.chunk_size_bytes = j.value("chunk_size_bytes", 64 * 1024 * 1024);
    cfg.max_retries = j.value("max_retries", 3);
    cfg.timeout_ms = j.value("timeout_ms", 5000);

    return cfg;
}

}  // namespace dfs
