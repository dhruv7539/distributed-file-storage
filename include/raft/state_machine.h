#pragma once

#include <string>
#include <functional>

namespace dfs {
namespace raft {

// Abstract state machine interface applied by Raft
class StateMachine {
public:
    virtual ~StateMachine() = default;

    // Apply a committed log entry
    virtual void apply(const std::string& command_type, const std::string& data) = 0;

    // Snapshot support (optional, for future)
    virtual std::string snapshot() const { return ""; }
    virtual void restore(const std::string& snapshot_data) {}
};

}  // namespace raft
}  // namespace dfs
