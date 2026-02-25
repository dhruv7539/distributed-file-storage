#pragma once

#include <string>
#include <map>
#include <mutex>
#include <shared_mutex>
#include <cstdint>

namespace dfs {
namespace chunk {

struct StoredChunk {
    std::string chunk_id;
    int64_t version = 0;
    int64_t size = 0;
    std::string file_path;  // on-disk path
};

// Manages on-disk chunk storage
class ChunkStore {
public:
    explicit ChunkStore(const std::string& data_dir, int64_t max_storage_bytes);

    // Write data to a chunk at offset
    bool write(const std::string& chunk_id, int64_t offset,
               const std::string& data, int64_t version);

    // Read data from a chunk
    bool read(const std::string& chunk_id, int64_t offset,
              int64_t length, std::string& out, int64_t version);

    // Delete a chunk
    bool remove(const std::string& chunk_id);

    // Check if chunk exists
    bool has_chunk(const std::string& chunk_id) const;

    // Get chunk version
    int64_t get_version(const std::string& chunk_id) const;

    // Get all stored chunk IDs
    std::vector<std::string> all_chunk_ids() const;

    // Available storage space
    int64_t available_space() const;
    int32_t num_chunks() const;

private:
    std::string chunk_path(const std::string& chunk_id) const;
    std::string meta_path(const std::string& chunk_id) const;
    void load_existing_chunks();

    std::string data_dir_;
    int64_t max_storage_bytes_;
    int64_t used_bytes_ = 0;

    mutable std::shared_mutex mutex_;
    std::map<std::string, StoredChunk> chunks_;
};

}  // namespace chunk
}  // namespace dfs
