#include "chunk/chunk_service.h"
#include "chunk/chunk_server.h"

#include <spdlog/spdlog.h>

namespace dfs {
namespace chunk {

ChunkServiceImpl::ChunkServiceImpl(ChunkServer* server) : server_(server) {}

grpc::Status ChunkServiceImpl::WriteChunk(
    grpc::ServerContext* ctx,
    const dfs::chunk::WriteChunkRequest* req,
    dfs::chunk::WriteChunkResponse* resp)
{
    auto* status = resp->mutable_status();

    std::string chunk_id = req->handle().chunk_id();
    int64_t offset = req->offset();
    std::string data = req->data();
    int64_t version = req->version();

    bool ok = server_->store().write(chunk_id, offset, data, version);
    if (!ok) {
        status->set_code(1);
        status->set_message("Write failed");
        return grpc::Status::OK;
    }

    // Chain replication: forward to next server(s)
    for (int i = 0; i < req->forward_to_size(); ++i) {
        auto& next = req->forward_to(i);

        // Build a new forward list without the current target
        std::vector<std::pair<std::string, std::string>> remaining;
        for (int j = i + 1; j < req->forward_to_size(); ++j) {
            remaining.emplace_back(req->forward_to(j).server_id(),
                                   req->forward_to(j).address());
        }

        bool fwd_ok = server_->forward_write(next.address(), chunk_id, data, version);
        if (!fwd_ok) {
            spdlog::warn("Failed to forward write to {}", next.address());
            // Continue anyway; master will detect missing replicas
        }
        break;  // Only forward to the next one; it will forward further
    }

    status->set_code(0);
    resp->set_bytes_written(data.size());
    return grpc::Status::OK;
}

grpc::Status ChunkServiceImpl::ReadChunk(
    grpc::ServerContext* ctx,
    const dfs::chunk::ReadChunkRequest* req,
    dfs::chunk::ReadChunkResponse* resp)
{
    auto* status = resp->mutable_status();

    std::string chunk_id = req->handle().chunk_id();
    std::string data;

    bool ok = server_->store().read(chunk_id, req->offset(), req->length(), data, req->version());
    if (!ok) {
        status->set_code(1);
        status->set_message("Read failed");
        return grpc::Status::OK;
    }

    status->set_code(0);
    resp->set_data(data);
    resp->set_bytes_read(data.size());
    return grpc::Status::OK;
}

grpc::Status ChunkServiceImpl::DeleteChunk(
    grpc::ServerContext* ctx,
    const dfs::chunk::DeleteChunkRequest* req,
    dfs::chunk::DeleteChunkResponse* resp)
{
    auto* status = resp->mutable_status();

    bool ok = server_->store().remove(req->handle().chunk_id());
    status->set_code(ok ? 0 : 1);
    if (!ok) {
        status->set_message("Delete failed");
    }
    return grpc::Status::OK;
}

grpc::Status ChunkServiceImpl::ReplicateChunk(
    grpc::ServerContext* ctx,
    const dfs::chunk::ReplicateChunkRequest* req,
    dfs::chunk::ReplicateChunkResponse* resp)
{
    auto* status = resp->mutable_status();

    std::string chunk_id = req->handle().chunk_id();
    bool ok = server_->store().write(chunk_id, 0, req->data(), req->version());

    status->set_code(ok ? 0 : 1);
    if (!ok) {
        status->set_message("Replication write failed");
    }
    return grpc::Status::OK;
}

}  // namespace chunk
}  // namespace dfs
