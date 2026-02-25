#pragma once

#include <grpcpp/grpcpp.h>
#include "raft.grpc.pb.h"
#include "raft/raft_node.h"

namespace dfs {
namespace raft {

// gRPC service implementation for Raft RPCs
class RaftServiceImpl final : public dfs::raft::RaftService::Service {
public:
    explicit RaftServiceImpl(RaftNode* node);

    grpc::Status RequestVote(grpc::ServerContext* context,
                             const dfs::raft::RequestVoteRequest* request,
                             dfs::raft::RequestVoteResponse* response) override;

    grpc::Status AppendEntries(grpc::ServerContext* context,
                               const dfs::raft::AppendEntriesRequest* request,
                               dfs::raft::AppendEntriesResponse* response) override;

private:
    RaftNode* node_;
};

}  // namespace raft
}  // namespace dfs
