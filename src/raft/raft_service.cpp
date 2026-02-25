#include "raft/raft_service.h"

#include <spdlog/spdlog.h>

namespace dfs {
namespace raft {

RaftServiceImpl::RaftServiceImpl(RaftNode* node) : node_(node) {}

grpc::Status RaftServiceImpl::RequestVote(
    grpc::ServerContext* context,
    const dfs::raft::RequestVoteRequest* request,
    dfs::raft::RequestVoteResponse* response)
{
    node_->handle_request_vote(*request, response);
    return grpc::Status::OK;
}

grpc::Status RaftServiceImpl::AppendEntries(
    grpc::ServerContext* context,
    const dfs::raft::AppendEntriesRequest* request,
    dfs::raft::AppendEntriesResponse* response)
{
    node_->handle_append_entries(*request, response);
    return grpc::Status::OK;
}

}  // namespace raft
}  // namespace dfs
