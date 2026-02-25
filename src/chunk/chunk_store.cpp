#include "chunk/chunk_store.h"

#include <fstream>
#include <filesystem>
#include <spdlog/spdlog.h>
#include <nlohmann/json.hpp>
#include "common/utils.h"

namespace dfs {
namespace chunk {

ChunkStore::ChunkStore(const std::string& data_dir, int64_t max_storage_bytes)
    : data_dir_(data_dir)
    , max_storage_bytes_(max_storage_bytes)
{
    utils::ensure_directory(data_dir_);
    utils::ensure_directory(data_dir_ + "/chunks");
    utils::ensure_directory(data_dir_ + "/meta");
    load_existing_chunks();
    spdlog::info("ChunkStore initialized: dir={}, existing_chunks={}", data_dir_, chunks_.size());
}

bool ChunkStore::write(const std::string& chunk_id, int64_t offset,
                       const std::string& data, int64_t version) {
    std::unique_lock<std::shared_mutex> lock(mutex_);

    std::string path = chunk_path(chunk_id);

    // Open file for read+write (create if not exists)
    std::fstream file(path, std::ios::in | std::ios::out | std::ios::binary);
    if (!file.is_open()) {
        // Create new file
        std::ofstream create(path, std::ios::binary);
        create.close();
        file.open(path, std::ios::in | std::ios::out | std::ios::binary);
    }

    if (!file.is_open()) {
        spdlog::error("Failed to open chunk file: {}", path);
        return false;
    }

    // Seek to offset and write
    file.seekp(offset);
    file.write(data.data(), data.size());
    file.close();

    // Update metadata
    int64_t new_size = offset + static_cast<int64_t>(data.size());
    auto it = chunks_.find(chunk_id);
    if (it != chunks_.end()) {
        used_bytes_ -= it->second.size;
        it->second.size = std::max(it->second.size, new_size);
        it->second.version = version;
        used_bytes_ += it->second.size;
    } else {
        StoredChunk sc;
        sc.chunk_id = chunk_id;
        sc.version = version;
        sc.size = new_size;
        sc.file_path = path;
        used_bytes_ += sc.size;
        chunks_[chunk_id] = std::move(sc);
    }

    // Persist chunk metadata
    nlohmann::json meta;
    meta["chunk_id"] = chunk_id;
    meta["version"] = version;
    meta["size"] = chunks_[chunk_id].size;
    std::ofstream mf(meta_path(chunk_id));
    mf << meta.dump();

    spdlog::debug("Wrote {} bytes to chunk {} at offset {}", data.size(), chunk_id, offset);
    return true;
}

bool ChunkStore::read(const std::string& chunk_id, int64_t offset,
                      int64_t length, std::string& out, int64_t version) {
    std::shared_lock<std::shared_mutex> lock(mutex_);

    auto it = chunks_.find(chunk_id);
    if (it == chunks_.end()) {
        spdlog::warn("Chunk not found: {}", chunk_id);
        return false;
    }

    if (version > 0 && it->second.version != version) {
        spdlog::warn("Chunk {} version mismatch: have={}, requested={}",
                     chunk_id, it->second.version, version);
        return false;
    }

    std::string path = chunk_path(chunk_id);
    std::ifstream file(path, std::ios::binary);
    if (!file.is_open()) {
        spdlog::error("Failed to open chunk file for reading: {}", path);
        return false;
    }

    file.seekg(offset);
    if (length <= 0) {
        // Read all remaining
        out.assign(std::istreambuf_iterator<char>(file),
                   std::istreambuf_iterator<char>());
    } else {
        out.resize(length);
        file.read(&out[0], length);
        out.resize(file.gcount());
    }

    spdlog::debug("Read {} bytes from chunk {} at offset {}", out.size(), chunk_id, offset);
    return true;
}

bool ChunkStore::remove(const std::string& chunk_id) {
    std::unique_lock<std::shared_mutex> lock(mutex_);

    auto it = chunks_.find(chunk_id);
    if (it == chunks_.end()) return false;

    used_bytes_ -= it->second.size;

    std::remove(chunk_path(chunk_id).c_str());
    std::remove(meta_path(chunk_id).c_str());
    chunks_.erase(it);

    spdlog::info("Removed chunk: {}", chunk_id);
    return true;
}

bool ChunkStore::has_chunk(const std::string& chunk_id) const {
    std::shared_lock<std::shared_mutex> lock(mutex_);
    return chunks_.count(chunk_id) > 0;
}

int64_t ChunkStore::get_version(const std::string& chunk_id) const {
    std::shared_lock<std::shared_mutex> lock(mutex_);
    auto it = chunks_.find(chunk_id);
    if (it == chunks_.end()) return 0;
    return it->second.version;
}

std::vector<std::string> ChunkStore::all_chunk_ids() const {
    std::shared_lock<std::shared_mutex> lock(mutex_);
    std::vector<std::string> result;
    result.reserve(chunks_.size());
    for (auto& [id, _] : chunks_) {
        result.push_back(id);
    }
    return result;
}

int64_t ChunkStore::available_space() const {
    std::shared_lock<std::shared_mutex> lock(mutex_);
    return max_storage_bytes_ - used_bytes_;
}

int32_t ChunkStore::num_chunks() const {
    std::shared_lock<std::shared_mutex> lock(mutex_);
    return static_cast<int32_t>(chunks_.size());
}

std::string ChunkStore::chunk_path(const std::string& chunk_id) const {
    return data_dir_ + "/chunks/" + chunk_id + ".dat";
}

std::string ChunkStore::meta_path(const std::string& chunk_id) const {
    return data_dir_ + "/meta/" + chunk_id + ".json";
}

void ChunkStore::load_existing_chunks() {
    std::string meta_dir = data_dir_ + "/meta";
    try {
        for (auto& entry : std::filesystem::directory_iterator(meta_dir)) {
            if (entry.path().extension() != ".json") continue;

            std::ifstream f(entry.path());
            if (!f.is_open()) continue;

            try {
                nlohmann::json j;
                f >> j;

                StoredChunk sc;
                sc.chunk_id = j.value("chunk_id", "");
                sc.version = j.value("version", (int64_t)0);
                sc.size = j.value("size", (int64_t)0);
                sc.file_path = chunk_path(sc.chunk_id);

                if (!sc.chunk_id.empty()) {
                    used_bytes_ += sc.size;
                    chunks_[sc.chunk_id] = std::move(sc);
                }
            } catch (...) {
                continue;
            }
        }
    } catch (...) {
        // Directory might not exist yet
    }
}

}  // namespace chunk
}  // namespace dfs
