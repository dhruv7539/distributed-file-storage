#pragma once

#include <grpcpp/grpcpp.h>
#include "chunk.grpc.pb.h"

namespace dfs {
namespace chunk {

class ChunkServer;

class ChunkServiceImpl final : public dfs::chunk::ChunkService::Service {
public:
    explicit ChunkServiceImpl(ChunkServer* server);

    grpc::Status WriteChunk(grpc::ServerContext* ctx,
                            const dfs::chunk::WriteChunkRequest* req,
                            dfs::chunk::WriteChunkResponse* resp) override;

    grpc::Status ReadChunk(grpc::ServerContext* ctx,
                           const dfs::chunk::ReadChunkRequest* req,
                           dfs::chunk::ReadChunkResponse* resp) override;

    grpc::Status DeleteChunk(grpc::ServerContext* ctx,
                             const dfs::chunk::DeleteChunkRequest* req,
                             dfs::chunk::DeleteChunkResponse* resp) override;

    grpc::Status ReplicateChunk(grpc::ServerContext* ctx,
                                const dfs::chunk::ReplicateChunkRequest* req,
                                dfs::chunk::ReplicateChunkResponse* resp) override;

private:
    ChunkServer* server_;
};

}  // namespace chunk
}  // namespace dfs
