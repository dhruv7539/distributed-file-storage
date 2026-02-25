#pragma once

#include <string>
#include <vector>
#include <map>
#include <mutex>
#include <atomic>
#include <thread>
#include <condition_variable>
#include <memory>
#include <functional>
#include <future>

#include <grpcpp/grpcpp.h>
#include "raft.grpc.pb.h"
#include "raft/raft_log.h"
#include "raft/state_machine.h"
#include "common/config.h"

namespace dfs {
namespace raft {

enum class Role { FOLLOWER, CANDIDATE, LEADER };

struct PeerState {
    std::string id;
    std::string address;
    std::unique_ptr<dfs::raft::RaftService::Stub> stub;
    int64_t next_index = 1;
    int64_t match_index = 0;
};

// Pending client proposal waiting for commit
struct PendingProposal {
    int64_t log_index;
    std::promise<bool> promise;
};

class RaftNode {
public:
    RaftNode(const std::string& id,
             const std::string& raft_address,
             const std::vector<PeerConfig>& peers,
             StateMachine* state_machine,
             const std::string& data_dir);
    ~RaftNode();

    // Start/stop the Raft node
    void start();
    void stop();

    // Propose a command (only works on leader). Returns future<bool> indicating commit.
    std::future<bool> propose(const std::string& command_type, const std::string& data);

    // Check if this node is leader
    bool is_leader() const;
    std::string leader_id() const;
    std::string node_id() const { return id_; }

    // RPC handlers (called by RaftServiceImpl)
    void handle_request_vote(const dfs::raft::RequestVoteRequest& req,
                             dfs::raft::RequestVoteResponse* resp);
    void handle_append_entries(const dfs::raft::AppendEntriesRequest& req,
                               dfs::raft::AppendEntriesResponse* resp);

private:
    void election_loop();
    void heartbeat_loop();
    void apply_loop();

    void start_election();
    void send_append_entries(PeerState& peer);
    void become_follower(int64_t term);
    void become_leader();
    void advance_commit_index();
    void reset_election_timer();

    // Persistent state
    std::string id_;
    std::string raft_address_;
    std::string data_dir_;
    int64_t current_term_ = 0;
    std::string voted_for_;
    RaftLog log_;

    // Volatile state
    Role role_ = Role::FOLLOWER;
    int64_t commit_index_ = 0;
    int64_t last_applied_ = 0;
    std::string leader_id_;

    // Peer connections
    std::map<std::string, std::unique_ptr<PeerState>> peers_;
    int total_nodes_ = 0;

    // State machine
    StateMachine* state_machine_;

    // Pending proposals
    std::mutex proposals_mutex_;
    std::vector<PendingProposal> pending_proposals_;

    // Threading
    mutable std::mutex mutex_;
    std::condition_variable election_cv_;
    std::condition_variable apply_cv_;
    std::thread election_thread_;
    std::thread heartbeat_thread_;
    std::thread apply_thread_;
    std::atomic<bool> running_{false};

    // Election timer
    std::chrono::steady_clock::time_point last_heartbeat_;
    int election_timeout_ms_ = 300;  // randomized

    void persist_state();
    void load_state();
};

}  // namespace raft
}  // namespace dfs
