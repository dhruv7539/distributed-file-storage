#include "raft/raft_node.h"

#include <fstream>
#include <algorithm>
#include <spdlog/spdlog.h>
#include <nlohmann/json.hpp>
#include "common/utils.h"

namespace dfs {
namespace raft {

RaftNode::RaftNode(const std::string& id,
                   const std::string& raft_address,
                   const std::vector<PeerConfig>& peers,
                   StateMachine* state_machine,
                   const std::string& data_dir)
    : id_(id)
    , raft_address_(raft_address)
    , data_dir_(data_dir)
    , log_(data_dir + "/raft")
    , state_machine_(state_machine)
{
    total_nodes_ = static_cast<int>(peers.size()) + 1;  // peers + self

    for (auto& p : peers) {
        if (p.id == id_) continue;  // skip self
        auto peer = std::make_unique<PeerState>();
        peer->id = p.id;
        peer->address = p.address;
        // Create gRPC stub for peer
        auto channel = grpc::CreateChannel(p.address, grpc::InsecureChannelCredentials());
        peer->stub = dfs::raft::RaftService::NewStub(channel);
        peers_[p.id] = std::move(peer);
    }

    load_state();
    reset_election_timer();

    spdlog::info("[Raft {}] Initialized with {} peers, term={}",
                 id_, peers_.size(), current_term_);
}

RaftNode::~RaftNode() {
    stop();
}

void RaftNode::start() {
    running_ = true;
    last_heartbeat_ = std::chrono::steady_clock::now();

    election_thread_ = std::thread(&RaftNode::election_loop, this);
    heartbeat_thread_ = std::thread(&RaftNode::heartbeat_loop, this);
    apply_thread_ = std::thread(&RaftNode::apply_loop, this);

    spdlog::info("[Raft {}] Started", id_);
}

void RaftNode::stop() {
    if (!running_.exchange(false)) return;

    election_cv_.notify_all();
    apply_cv_.notify_all();

    if (election_thread_.joinable()) election_thread_.join();
    if (heartbeat_thread_.joinable()) heartbeat_thread_.join();
    if (apply_thread_.joinable()) apply_thread_.join();

    persist_state();
    log_.persist();

    spdlog::info("[Raft {}] Stopped", id_);
}

bool RaftNode::is_leader() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return role_ == Role::LEADER;
}

std::string RaftNode::leader_id() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return leader_id_;
}

std::future<bool> RaftNode::propose(const std::string& command_type, const std::string& data) {
    std::lock_guard<std::mutex> lock(mutex_);

    if (role_ != Role::LEADER) {
        std::promise<bool> p;
        p.set_value(false);
        return p.get_future();
    }

    RaftLogEntry entry;
    entry.term = current_term_;
    entry.command_type = command_type;
    entry.data = data;
    int64_t idx = log_.append(entry);

    spdlog::debug("[Raft {}] Proposed entry index={} type={}", id_, idx, command_type);

    // Create a pending proposal
    std::lock_guard<std::mutex> plock(proposals_mutex_);
    pending_proposals_.push_back({idx, std::promise<bool>()});
    auto fut = pending_proposals_.back().promise.get_future();

    // Fast-path: immediately advance commit for single-node or when no peers
    advance_commit_index();

    return fut;
}

// ──────────────────────────────────────────────
// RPC Handlers
// ──────────────────────────────────────────────

void RaftNode::handle_request_vote(const dfs::raft::RequestVoteRequest& req,
                                   dfs::raft::RequestVoteResponse* resp) {
    std::lock_guard<std::mutex> lock(mutex_);

    resp->set_term(current_term_);
    resp->set_vote_granted(false);

    // If request term is stale, reject
    if (req.term() < current_term_) {
        return;
    }

    // If request term is newer, step down
    if (req.term() > current_term_) {
        become_follower(req.term());
    }

    // Grant vote if we haven't voted or already voted for this candidate
    // AND candidate's log is at least as up-to-date
    bool can_vote = (voted_for_.empty() || voted_for_ == req.candidate_id());

    int64_t my_last_term = log_.last_term();
    int64_t my_last_index = log_.last_index();
    bool log_ok = (req.last_log_term() > my_last_term) ||
                  (req.last_log_term() == my_last_term && req.last_log_index() >= my_last_index);

    if (can_vote && log_ok) {
        voted_for_ = req.candidate_id();
        resp->set_vote_granted(true);
        reset_election_timer();
        persist_state();
        spdlog::info("[Raft {}] Voted for {} in term {}", id_, req.candidate_id(), current_term_);
    }
}

void RaftNode::handle_append_entries(const dfs::raft::AppendEntriesRequest& req,
                                     dfs::raft::AppendEntriesResponse* resp) {
    std::lock_guard<std::mutex> lock(mutex_);

    resp->set_term(current_term_);
    resp->set_success(false);

    // Stale term
    if (req.term() < current_term_) {
        return;
    }

    // New or equal term from a leader => become follower
    if (req.term() >= current_term_) {
        if (req.term() > current_term_ || role_ != Role::FOLLOWER) {
            become_follower(req.term());
        }
        leader_id_ = req.leader_id();
    }

    reset_election_timer();

    // Log consistency check
    if (req.prev_log_index() > 0) {
        int64_t term_at_prev = log_.term_at(req.prev_log_index());
        if (term_at_prev == 0 && req.prev_log_index() > log_.last_index()) {
            // We don't have this entry yet
            resp->set_match_index(log_.last_index());
            return;
        }
        if (term_at_prev != req.prev_log_term()) {
            // Conflict: delete from prev_log_index onwards
            log_.truncate_from(req.prev_log_index());
            resp->set_match_index(req.prev_log_index() - 1);
            return;
        }
    }

    // Append new entries
    for (int i = 0; i < req.entries_size(); ++i) {
        auto& proto_entry = req.entries(i);
        int64_t entry_index = req.prev_log_index() + 1 + i;

        // Check if we already have this entry with the same term
        int64_t existing_term = log_.term_at(entry_index);
        if (existing_term == proto_entry.term()) {
            continue;  // already have it
        }

        // Conflict or new entry
        if (entry_index <= log_.last_index()) {
            log_.truncate_from(entry_index);
        }

        RaftLogEntry raft_entry;
        raft_entry.term = proto_entry.term();
        raft_entry.index = entry_index;
        raft_entry.command_type = proto_entry.command_type();
        raft_entry.data = std::string(proto_entry.data());
        log_.append(raft_entry);
    }

    // Update commit index
    if (req.leader_commit() > commit_index_) {
        commit_index_ = std::min(req.leader_commit(), log_.last_index());
        apply_cv_.notify_one();
    }

    resp->set_success(true);
    resp->set_match_index(log_.last_index());
}

// ──────────────────────────────────────────────
// Internal loops
// ──────────────────────────────────────────────

void RaftNode::election_loop() {
    while (running_) {
        std::unique_lock<std::mutex> lock(mutex_);

        int timeout = utils::random_int(300, 500);
        election_cv_.wait_for(lock, std::chrono::milliseconds(timeout));

        if (!running_) break;

        if (role_ == Role::LEADER) continue;

        auto now = std::chrono::steady_clock::now();
        auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(
            now - last_heartbeat_).count();

        if (elapsed >= timeout) {
            lock.unlock();
            start_election();
        }
    }
}

void RaftNode::heartbeat_loop() {
    while (running_) {
        std::this_thread::sleep_for(std::chrono::milliseconds(5));
        if (!running_) break;

        std::lock_guard<std::mutex> lock(mutex_);
        if (role_ != Role::LEADER) continue;

        for (auto& [pid, peer] : peers_) {
            send_append_entries(*peer);
        }

        // Advance commit index (needed for single-node and fast-path commits)
        advance_commit_index();
    }
}

void RaftNode::apply_loop() {
    while (running_) {
        std::unique_lock<std::mutex> lock(mutex_);
        apply_cv_.wait_for(lock, std::chrono::milliseconds(1),
            [this] { return !running_ || last_applied_ < commit_index_; });

        if (!running_) break;

        while (last_applied_ < commit_index_) {
            last_applied_++;
            RaftLogEntry entry;
            if (log_.get(last_applied_, entry)) {
                lock.unlock();

                spdlog::debug("[Raft {}] Applying entry index={} type={}",
                             id_, entry.index, entry.command_type);

                if (state_machine_) {
                    state_machine_->apply(entry.command_type, entry.data);
                }

                // Resolve pending proposals
                {
                    std::lock_guard<std::mutex> plock(proposals_mutex_);
                    for (auto it = pending_proposals_.begin(); it != pending_proposals_.end();) {
                        if (it->log_index == entry.index) {
                            it->promise.set_value(true);
                            it = pending_proposals_.erase(it);
                        } else {
                            ++it;
                        }
                    }
                }

                lock.lock();
            }
        }
    }
}

void RaftNode::start_election() {
    std::lock_guard<std::mutex> lock(mutex_);

    current_term_++;
    role_ = Role::CANDIDATE;
    voted_for_ = id_;
    int votes = 1;  // vote for self
    int needed = total_nodes_ / 2 + 1;

    persist_state();
    spdlog::info("[Raft {}] Starting election for term {}", id_, current_term_);

    int64_t last_idx = log_.last_index();
    int64_t last_t = log_.last_term();

    // Request votes from all peers in parallel
    struct VoteResult {
        bool granted = false;
        int64_t term = 0;
    };

    std::vector<std::future<VoteResult>> futures;

    for (auto& [pid, peer] : peers_) {
        auto stub = peer->stub.get();
        auto term = current_term_;

        futures.push_back(std::async(std::launch::async, [stub, this, term, last_idx, last_t]() -> VoteResult {
            dfs::raft::RequestVoteRequest req;
            req.set_term(term);
            req.set_candidate_id(id_);
            req.set_last_log_index(last_idx);
            req.set_last_log_term(last_t);

            dfs::raft::RequestVoteResponse resp;
            grpc::ClientContext ctx;
            ctx.set_deadline(std::chrono::system_clock::now() + std::chrono::milliseconds(200));

            auto status = stub->RequestVote(&ctx, req, &resp);
            if (status.ok()) {
                return {resp.vote_granted(), resp.term()};
            }
            return {false, 0};
        }));
    }

    // Collect votes (unlock temporarily)
    // Note: we already hold the lock; release and re-acquire
    // Actually, let's just collect outside lock scope
    // Since we're already in lock scope, we need to handle this carefully

    // We'll collect results with a timeout
    for (auto& f : futures) {
        if (f.wait_for(std::chrono::milliseconds(250)) == std::future_status::ready) {
            auto result = f.get();
            if (result.term > current_term_) {
                become_follower(result.term);
                return;
            }
            if (result.granted) {
                votes++;
            }
        }
    }

    if (role_ != Role::CANDIDATE) return;  // stepped down

    if (votes >= needed) {
        spdlog::info("[Raft {}] Won election for term {} with {}/{} votes",
                     id_, current_term_, votes, total_nodes_);
        become_leader();
    } else {
        spdlog::info("[Raft {}] Lost election for term {} ({}/{} votes)",
                     id_, current_term_, votes, total_nodes_);
        role_ = Role::FOLLOWER;
    }
}

void RaftNode::send_append_entries(PeerState& peer) {
    // Called with mutex_ held

    dfs::raft::AppendEntriesRequest req;
    req.set_term(current_term_);
    req.set_leader_id(id_);
    req.set_leader_commit(commit_index_);

    int64_t prev_idx = peer.next_index - 1;
    req.set_prev_log_index(prev_idx);
    req.set_prev_log_term(log_.term_at(prev_idx));

    // Include entries from next_index onwards
    auto entries = log_.get_range(peer.next_index, log_.last_index());
    for (auto& e : entries) {
        auto* proto_entry = req.add_entries();
        proto_entry->set_term(e.term);
        proto_entry->set_index(e.index);
        proto_entry->set_data(e.data);
        proto_entry->set_command_type(e.command_type);
    }

    // Send asynchronously
    auto stub = peer.stub.get();
    auto* peer_ptr = &peer;

    std::thread([this, stub, req, peer_ptr]() {
        dfs::raft::AppendEntriesResponse resp;
        grpc::ClientContext ctx;
        ctx.set_deadline(std::chrono::system_clock::now() + std::chrono::milliseconds(200));

        auto status = stub->AppendEntries(&ctx, req, &resp);
        if (!status.ok() || !running_) return;

        std::lock_guard<std::mutex> lock(mutex_);
        if (!running_) return;

        if (resp.term() > current_term_) {
            become_follower(resp.term());
            return;
        }

        if (role_ != Role::LEADER) return;

        if (resp.success()) {
            peer_ptr->match_index = resp.match_index();
            peer_ptr->next_index = resp.match_index() + 1;
            advance_commit_index();
        } else {
            // Decrement next_index and retry
            peer_ptr->next_index = std::max((int64_t)1, resp.match_index() + 1);
        }
    }).detach();
}

void RaftNode::become_follower(int64_t term) {
    // Called with mutex_ held
    spdlog::info("[Raft {}] Becoming follower in term {}", id_, term);
    role_ = Role::FOLLOWER;
    current_term_ = term;
    voted_for_.clear();
    persist_state();
}

void RaftNode::become_leader() {
    // Called with mutex_ held
    role_ = Role::LEADER;
    leader_id_ = id_;

    // Initialize peer state
    int64_t last_idx = log_.last_index();
    for (auto& [pid, peer] : peers_) {
        peer->next_index = last_idx + 1;
        peer->match_index = 0;
    }

    spdlog::info("[Raft {}] Became leader for term {}", id_, current_term_);
}

void RaftNode::advance_commit_index() {
    // Called with mutex_ held
    // Find the highest N such that a majority of matchIndex[i] >= N
    // and log[N].term == currentTerm

    for (int64_t n = log_.last_index(); n > commit_index_; --n) {
        if (log_.term_at(n) != current_term_) continue;

        int count = 1;  // count self
        for (auto& [pid, peer] : peers_) {
            if (peer->match_index >= n) count++;
        }

        if (count > total_nodes_ / 2) {
            commit_index_ = n;
            apply_cv_.notify_one();
            break;
        }
    }
}

void RaftNode::reset_election_timer() {
    last_heartbeat_ = std::chrono::steady_clock::now();
}

void RaftNode::persist_state() {
    nlohmann::json j;
    j["current_term"] = current_term_;
    j["voted_for"] = voted_for_;

    std::string state_path = data_dir_ + "/raft/raft_state.json";
    std::ofstream f(state_path);
    if (f.is_open()) {
        f << j.dump();
    }
}

void RaftNode::load_state() {
    std::string state_path = data_dir_ + "/raft/raft_state.json";
    std::ifstream f(state_path);
    if (!f.is_open()) return;

    try {
        nlohmann::json j;
        f >> j;
        current_term_ = j.value("current_term", (int64_t)0);
        voted_for_ = j.value("voted_for", "");
        spdlog::info("[Raft {}] Loaded state: term={}, votedFor={}",
                     id_, current_term_, voted_for_);
    } catch (const std::exception& ex) {
        spdlog::warn("Failed to load raft state: {}", ex.what());
    }
}

}  // namespace raft
}  // namespace dfs
