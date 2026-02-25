#include "master/metadata_manager.h"

#include <functional>
#include <spdlog/spdlog.h>
#include <nlohmann/json.hpp>
#include "common/utils.h"

namespace dfs {
namespace master {

MetadataManager::MetadataManager() {
    // Create root directory
    auto& shard = get_shard("/");
    std::unique_lock<std::shared_mutex> lock(shard.mutex);
    FileEntry root;
    root.path = "/";
    root.is_directory = true;
    root.created_at = utils::now_sec();
    root.modified_at = root.created_at;
    shard.files["/"] = std::move(root);
}

int MetadataManager::shard_index(const std::string& path) const {
    return static_cast<int>(std::hash<std::string>{}(path) % NUM_SHARDS);
}

MetadataManager::Shard& MetadataManager::get_shard(const std::string& path) {
    return shards_[shard_index(path)];
}

const MetadataManager::Shard& MetadataManager::get_shard(const std::string& path) const {
    return shards_[shard_index(path)];
}

bool MetadataManager::create_file(const std::string& path) {
    std::string norm = utils::normalize_path(path);
    std::string parent = utils::parent_path(norm);

    // Check parent exists and is a directory
    if (!is_directory(parent)) {
        spdlog::warn("Parent directory does not exist: {}", parent);
        return false;
    }

    auto& shard = get_shard(norm);
    std::unique_lock<std::shared_mutex> lock(shard.mutex);

    if (shard.files.count(norm)) {
        spdlog::warn("File already exists: {}", norm);
        return false;
    }

    FileEntry entry;
    entry.path = norm;
    entry.is_directory = false;
    entry.file_size = 0;
    entry.created_at = utils::now_sec();
    entry.modified_at = entry.created_at;
    shard.files[norm] = std::move(entry);

    spdlog::debug("Created file: {}", norm);
    return true;
}

bool MetadataManager::delete_file(const std::string& path) {
    std::string norm = utils::normalize_path(path);

    auto& shard = get_shard(norm);
    std::unique_lock<std::shared_mutex> lock(shard.mutex);

    auto it = shard.files.find(norm);
    if (it == shard.files.end()) {
        return false;
    }

    if (it->second.is_directory) {
        spdlog::warn("Cannot delete directory with delete_file: {}", norm);
        return false;
    }

    shard.files.erase(it);
    spdlog::debug("Deleted file: {}", norm);
    return true;
}

bool MetadataManager::mkdir(const std::string& path) {
    std::string norm = utils::normalize_path(path);
    if (norm == "/") return true;

    std::string parent = utils::parent_path(norm);
    if (!is_directory(parent)) {
        spdlog::warn("Parent directory does not exist: {}", parent);
        return false;
    }

    auto& shard = get_shard(norm);
    std::unique_lock<std::shared_mutex> lock(shard.mutex);

    if (shard.files.count(norm)) {
        return shard.files[norm].is_directory;
    }

    FileEntry entry;
    entry.path = norm;
    entry.is_directory = true;
    entry.created_at = utils::now_sec();
    entry.modified_at = entry.created_at;
    shard.files[norm] = std::move(entry);

    spdlog::debug("Created directory: {}", norm);
    return true;
}

bool MetadataManager::exists(const std::string& path) const {
    std::string norm = utils::normalize_path(path);
    auto& shard = get_shard(norm);
    std::shared_lock<std::shared_mutex> lock(shard.mutex);
    return shard.files.count(norm) > 0;
}

bool MetadataManager::is_directory(const std::string& path) const {
    std::string norm = utils::normalize_path(path);
    auto& shard = get_shard(norm);
    std::shared_lock<std::shared_mutex> lock(shard.mutex);
    auto it = shard.files.find(norm);
    return it != shard.files.end() && it->second.is_directory;
}

bool MetadataManager::get_file(const std::string& path, FileEntry& out) const {
    std::string norm = utils::normalize_path(path);
    auto& shard = get_shard(norm);
    std::shared_lock<std::shared_mutex> lock(shard.mutex);
    auto it = shard.files.find(norm);
    if (it == shard.files.end()) return false;
    out = it->second;
    return true;
}

std::vector<FileEntry> MetadataManager::list_directory(const std::string& path) const {
    std::string norm = utils::normalize_path(path);
    std::string prefix = (norm == "/") ? "/" : norm + "/";

    std::vector<FileEntry> result;

    // Scan all shards for entries whose path starts with prefix
    // and has no additional / after the prefix
    for (int i = 0; i < NUM_SHARDS; ++i) {
        std::shared_lock<std::shared_mutex> lock(shards_[i].mutex);
        for (auto& [p, entry] : shards_[i].files) {
            if (p == norm) continue;  // skip self
            if (p.substr(0, prefix.size()) == prefix) {
                // Check it's a direct child (no more /)
                auto rest = p.substr(prefix.size());
                if (rest.find('/') == std::string::npos) {
                    result.push_back(entry);
                }
            }
        }
    }

    return result;
}

bool MetadataManager::set_chunk(const std::string& path, int64_t chunk_index,
                                const std::string& chunk_id) {
    std::string norm = utils::normalize_path(path);
    auto& shard = get_shard(norm);
    std::unique_lock<std::shared_mutex> lock(shard.mutex);

    auto it = shard.files.find(norm);
    if (it == shard.files.end() || it->second.is_directory) return false;

    it->second.chunks[chunk_index] = chunk_id;
    it->second.modified_at = utils::now_sec();
    return true;
}

std::string MetadataManager::get_chunk(const std::string& path, int64_t chunk_index) const {
    std::string norm = utils::normalize_path(path);
    auto& shard = get_shard(norm);
    std::shared_lock<std::shared_mutex> lock(shard.mutex);

    auto it = shard.files.find(norm);
    if (it == shard.files.end()) return "";

    auto cit = it->second.chunks.find(chunk_index);
    if (cit == it->second.chunks.end()) return "";
    return cit->second;
}

bool MetadataManager::update_file_size(const std::string& path, int64_t new_size) {
    std::string norm = utils::normalize_path(path);
    auto& shard = get_shard(norm);
    std::unique_lock<std::shared_mutex> lock(shard.mutex);

    auto it = shard.files.find(norm);
    if (it == shard.files.end()) return false;

    it->second.file_size = new_size;
    it->second.modified_at = utils::now_sec();
    return true;
}

std::string MetadataManager::serialize() const {
    nlohmann::json j = nlohmann::json::array();
    for (int i = 0; i < NUM_SHARDS; ++i) {
        std::shared_lock<std::shared_mutex> lock(shards_[i].mutex);
        for (auto& [path, entry] : shards_[i].files) {
            nlohmann::json je;
            je["path"] = entry.path;
            je["is_directory"] = entry.is_directory;
            je["file_size"] = entry.file_size;
            je["created_at"] = entry.created_at;
            je["modified_at"] = entry.modified_at;

            nlohmann::json chunks_json = nlohmann::json::object();
            for (auto& [idx, cid] : entry.chunks) {
                chunks_json[std::to_string(idx)] = cid;
            }
            je["chunks"] = chunks_json;
            j.push_back(je);
        }
    }
    return j.dump();
}

void MetadataManager::deserialize(const std::string& data) {
    auto j = nlohmann::json::parse(data);
    for (auto& je : j) {
        FileEntry entry;
        entry.path = je.value("path", "");
        entry.is_directory = je.value("is_directory", false);
        entry.file_size = je.value("file_size", (int64_t)0);
        entry.created_at = je.value("created_at", (int64_t)0);
        entry.modified_at = je.value("modified_at", (int64_t)0);

        if (je.contains("chunks")) {
            for (auto& [k, v] : je["chunks"].items()) {
                entry.chunks[std::stoll(k)] = v.get<std::string>();
            }
        }

        auto& shard = get_shard(entry.path);
        std::unique_lock<std::shared_mutex> lock(shard.mutex);
        shard.files[entry.path] = std::move(entry);
    }
}

}  // namespace master
}  // namespace dfs
