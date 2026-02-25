#pragma once

#include <memory>
#include <string>
#include <atomic>
#include <thread>

#include <grpcpp/grpcpp.h>

#include "common/config.h"
#include "master/metadata_manager.h"
#include "master/chunk_manager.h"
#include "master/master_service.h"
#include "raft/raft_node.h"
#include "raft/raft_service.h"
#include "raft/state_machine.h"

namespace dfs {
namespace master {

// State machine that applies Raft-committed commands to metadata/chunk managers
class MasterStateMachine : public raft::StateMachine {
public:
    MasterStateMachine(MetadataManager* meta, ChunkManager* chunk_mgr);
    void apply(const std::string& command_type, const std::string& data) override;

private:
    MetadataManager* meta_;
    ChunkManager* chunk_mgr_;
};

class MasterServer {
public:
    explicit MasterServer(const MasterConfig& config);
    ~MasterServer();

    void start();
    void stop();
    void wait();

    // Accessors for service impl
    MetadataManager& metadata() { return metadata_; }
    ChunkManager& chunks() { return chunk_manager_; }
    raft::RaftNode& raft() { return *raft_node_; }
    const MasterConfig& config() const { return config_; }

private:
    void health_check_loop();

    MasterConfig config_;
    MetadataManager metadata_;
    ChunkManager chunk_manager_;

    // Raft
    MasterStateMachine state_machine_;
    std::unique_ptr<raft::RaftNode> raft_node_;

    // gRPC services (must outlive servers)
    std::unique_ptr<MasterServiceImpl> master_service_;
    std::unique_ptr<raft::RaftServiceImpl> raft_service_;

    // gRPC servers (one for client/chunk RPCs, one for Raft RPCs)
    std::unique_ptr<grpc::Server> master_grpc_server_;
    std::unique_ptr<grpc::Server> raft_grpc_server_;

    // Health check thread
    std::thread health_thread_;
    std::atomic<bool> running_{false};
};

}  // namespace master
}  // namespace dfs
