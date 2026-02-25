#pragma once

#include <grpcpp/grpcpp.h>
#include "master.grpc.pb.h"

namespace dfs {
namespace master {

class MasterServer;

class MasterServiceImpl final : public dfs::master::MasterService::Service {
public:
    explicit MasterServiceImpl(MasterServer* server);

    // File operations
    grpc::Status CreateFile(grpc::ServerContext* ctx,
                            const dfs::master::CreateFileRequest* req,
                            dfs::master::CreateFileResponse* resp) override;

    grpc::Status DeleteFile(grpc::ServerContext* ctx,
                            const dfs::master::DeleteFileRequest* req,
                            dfs::master::DeleteFileResponse* resp) override;

    grpc::Status GetFileInfo(grpc::ServerContext* ctx,
                             const dfs::master::GetFileInfoRequest* req,
                             dfs::master::GetFileInfoResponse* resp) override;

    grpc::Status ListDirectory(grpc::ServerContext* ctx,
                               const dfs::master::ListDirectoryRequest* req,
                               dfs::master::ListDirectoryResponse* resp) override;

    grpc::Status Mkdir(grpc::ServerContext* ctx,
                       const dfs::master::MkdirRequest* req,
                       dfs::master::MkdirResponse* resp) override;

    // Chunk operations
    grpc::Status AllocateChunk(grpc::ServerContext* ctx,
                               const dfs::master::AllocateChunkRequest* req,
                               dfs::master::AllocateChunkResponse* resp) override;

    grpc::Status GetChunkLocations(grpc::ServerContext* ctx,
                                   const dfs::master::GetChunkLocationsRequest* req,
                                   dfs::master::GetChunkLocationsResponse* resp) override;

    grpc::Status ReportCompletedWrite(grpc::ServerContext* ctx,
                                      const dfs::master::ReportCompletedWriteRequest* req,
                                      dfs::master::ReportCompletedWriteResponse* resp) override;

    // ChunkServer heartbeat
    grpc::Status Heartbeat(grpc::ServerContext* ctx,
                           const dfs::master::HeartbeatRequest* req,
                           dfs::master::HeartbeatResponse* resp) override;

private:
    MasterServer* server_;
};

}  // namespace master
}  // namespace dfs
