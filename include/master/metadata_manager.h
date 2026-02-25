#pragma once

#include <string>
#include <map>
#include <vector>
#include <mutex>
#include <shared_mutex>
#include <memory>
#include <cstdint>

#include "common.pb.h"

namespace dfs {
namespace master {

struct FileEntry {
    std::string path;
    bool is_directory = false;
    int64_t file_size = 0;
    int64_t created_at = 0;
    int64_t modified_at = 0;

    // chunk_index -> ChunkHandle (chunk_id)
    std::map<int64_t, std::string> chunks;
};

// Thread-safe metadata manager for file namespace
// Sharded internally by path hash for concurrency
class MetadataManager {
public:
    MetadataManager();

    bool create_file(const std::string& path);
    bool delete_file(const std::string& path);
    bool mkdir(const std::string& path);
    bool exists(const std::string& path) const;
    bool is_directory(const std::string& path) const;
    bool get_file(const std::string& path, FileEntry& out) const;
    std::vector<FileEntry> list_directory(const std::string& path) const;

    // Chunk mapping
    bool set_chunk(const std::string& path, int64_t chunk_index, const std::string& chunk_id);
    std::string get_chunk(const std::string& path, int64_t chunk_index) const;
    bool update_file_size(const std::string& path, int64_t new_size);

    // Serialization for Raft state machine apply
    std::string serialize() const;
    void deserialize(const std::string& data);

private:
    static constexpr int NUM_SHARDS = 16;

    struct Shard {
        mutable std::shared_mutex mutex;
        std::map<std::string, FileEntry> files;
    };

    Shard& get_shard(const std::string& path);
    const Shard& get_shard(const std::string& path) const;
    int shard_index(const std::string& path) const;

    std::array<Shard, NUM_SHARDS> shards_;
};

}  // namespace master
}  // namespace dfs
