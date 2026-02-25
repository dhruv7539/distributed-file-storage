#pragma once

#include <vector>
#include <mutex>
#include <string>
#include <cstdint>
#include <fstream>

namespace dfs {
namespace raft {

struct RaftLogEntry {
    int64_t term = 0;
    int64_t index = 0;
    std::string command_type;
    std::string data;
};

class RaftLog {
public:
    explicit RaftLog(const std::string& persist_dir);

    // Append a new entry, returns its index
    int64_t append(const RaftLogEntry& entry);

    // Get entry at given index (1-based)
    bool get(int64_t index, RaftLogEntry& out) const;

    // Get entries in range [start, end] inclusive
    std::vector<RaftLogEntry> get_range(int64_t start, int64_t end) const;

    // Delete entries from index onwards (inclusive)
    void truncate_from(int64_t index);

    // Last log index and term
    int64_t last_index() const;
    int64_t last_term() const;

    // Term at a given index
    int64_t term_at(int64_t index) const;

    // Persistence
    void persist();
    void load();

    size_t size() const;

private:
    mutable std::mutex mutex_;
    std::vector<RaftLogEntry> entries_;  // 0-indexed internally, 1-indexed externally
    std::string persist_dir_;
};

}  // namespace raft
}  // namespace dfs
