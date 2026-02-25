#include "raft/raft_log.h"

#include <fstream>
#include <spdlog/spdlog.h>
#include <nlohmann/json.hpp>
#include "common/utils.h"

namespace dfs {
namespace raft {

RaftLog::RaftLog(const std::string& persist_dir)
    : persist_dir_(persist_dir) {
    utils::ensure_directory(persist_dir_);
    load();
}

int64_t RaftLog::append(const RaftLogEntry& entry) {
    std::lock_guard<std::mutex> lock(mutex_);
    RaftLogEntry e = entry;
    e.index = static_cast<int64_t>(entries_.size()) + 1;
    entries_.push_back(std::move(e));
    return entries_.back().index;
}

bool RaftLog::get(int64_t index, RaftLogEntry& out) const {
    std::lock_guard<std::mutex> lock(mutex_);
    if (index < 1 || index > static_cast<int64_t>(entries_.size())) {
        return false;
    }
    out = entries_[index - 1];
    return true;
}

std::vector<RaftLogEntry> RaftLog::get_range(int64_t start, int64_t end) const {
    std::lock_guard<std::mutex> lock(mutex_);
    std::vector<RaftLogEntry> result;
    for (int64_t i = start; i <= end && i <= static_cast<int64_t>(entries_.size()); ++i) {
        if (i >= 1) {
            result.push_back(entries_[i - 1]);
        }
    }
    return result;
}

void RaftLog::truncate_from(int64_t index) {
    std::lock_guard<std::mutex> lock(mutex_);
    if (index < 1) return;
    if (index <= static_cast<int64_t>(entries_.size())) {
        entries_.erase(entries_.begin() + (index - 1), entries_.end());
    }
}

int64_t RaftLog::last_index() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return static_cast<int64_t>(entries_.size());
}

int64_t RaftLog::last_term() const {
    std::lock_guard<std::mutex> lock(mutex_);
    if (entries_.empty()) return 0;
    return entries_.back().term;
}

int64_t RaftLog::term_at(int64_t index) const {
    std::lock_guard<std::mutex> lock(mutex_);
    if (index < 1 || index > static_cast<int64_t>(entries_.size())) return 0;
    return entries_[index - 1].term;
}

size_t RaftLog::size() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return entries_.size();
}

void RaftLog::persist() {
    std::lock_guard<std::mutex> lock(mutex_);
    std::string path = persist_dir_ + "/raft_log.json";
    nlohmann::json j = nlohmann::json::array();
    for (auto& e : entries_) {
        j.push_back({
            {"term", e.term},
            {"index", e.index},
            {"command_type", e.command_type},
            {"data", e.data}
        });
    }
    std::ofstream f(path);
    if (f.is_open()) {
        f << j.dump();
    }
}

void RaftLog::load() {
    std::lock_guard<std::mutex> lock(mutex_);
    std::string path = persist_dir_ + "/raft_log.json";
    std::ifstream f(path);
    if (!f.is_open()) return;

    try {
        nlohmann::json j;
        f >> j;
        entries_.clear();
        for (auto& item : j) {
            RaftLogEntry e;
            e.term = item.value("term", (int64_t)0);
            e.index = item.value("index", (int64_t)0);
            e.command_type = item.value("command_type", "");
            e.data = item.value("data", "");
            entries_.push_back(std::move(e));
        }
        spdlog::info("Loaded {} log entries from disk", entries_.size());
    } catch (const std::exception& ex) {
        spdlog::warn("Failed to load raft log: {}", ex.what());
    }
}

}  // namespace raft
}  // namespace dfs
