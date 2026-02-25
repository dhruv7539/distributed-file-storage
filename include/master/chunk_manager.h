#pragma once

#include <string>
#include <vector>
#include <map>
#include <set>
#include <mutex>
#include <shared_mutex>
#include <cstdint>
#include <chrono>

#include "common.pb.h"

namespace dfs {
namespace master {

struct ChunkServerInfo {
    std::string server_id;
    std::string address;
    int64_t available_space = 0;
    int32_t num_chunks = 0;
    std::set<std::string> chunk_ids;
    std::chrono::steady_clock::time_point last_heartbeat;
    bool alive = true;
};

struct ChunkMetadata {
    std::string chunk_id;
    int64_t version = 1;
    std::set<std::string> server_ids;  // which chunk servers hold this chunk
};

// Manages chunk-to-server mapping and chunk server health
class ChunkManager {
public:
    explicit ChunkManager(int replication_factor = 3);

    // Chunk server management
    void register_chunk_server(const std::string& server_id, const std::string& address);
    void handle_heartbeat(const std::string& server_id,
                         int64_t available_space,
                         int32_t num_chunks,
                         const std::vector<std::string>& chunk_ids);
    void check_dead_servers(int timeout_ms = 15000);
    std::vector<std::string> get_live_servers() const;

    // Chunk allocation: pick servers for a new chunk
    struct AllocationResult {
        std::string chunk_id;
        int64_t version;
        std::vector<std::pair<std::string, std::string>> locations;  // (server_id, address)
    };

    AllocationResult allocate_chunk();

    // Get locations for an existing chunk
    std::vector<std::pair<std::string, std::string>> get_chunk_locations(const std::string& chunk_id) const;
    int64_t get_chunk_version(const std::string& chunk_id) const;

    // Record that a chunk is stored on a server
    void add_chunk_location(const std::string& chunk_id, const std::string& server_id);
    void remove_chunk(const std::string& chunk_id);

    // Serialization
    std::string serialize_chunk_meta() const;
    void deserialize_chunk_meta(const std::string& data);

private:
    int replication_factor_;
    mutable std::shared_mutex servers_mutex_;
    mutable std::shared_mutex chunks_mutex_;
    std::map<std::string, ChunkServerInfo> servers_;   // server_id -> info
    std::map<std::string, ChunkMetadata> chunks_;      // chunk_id -> metadata
};

}  // namespace master
}  // namespace dfs
