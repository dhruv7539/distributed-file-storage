#pragma once

#include <memory>
#include <string>
#include <atomic>
#include <thread>

#include <grpcpp/grpcpp.h>

#include "common/config.h"
#include "chunk/chunk_store.h"
#include "chunk/chunk_service.h"
#include "master.grpc.pb.h"

namespace dfs {
namespace chunk {

class ChunkServer {
public:
    explicit ChunkServer(const ChunkServerConfig& config);
    ~ChunkServer();

    void start();
    void stop();
    void wait();

    // Accessors
    ChunkStore& store() { return store_; }
    const ChunkServerConfig& config() const { return config_; }

    // Forward write to another chunk server for replication
    bool forward_write(const std::string& address,
                       const std::string& chunk_id,
                       const std::string& data,
                       int64_t version);

private:
    void heartbeat_loop();

    ChunkServerConfig config_;
    ChunkStore store_;

    // gRPC service (must outlive server)
    std::unique_ptr<ChunkServiceImpl> chunk_service_;

    // gRPC server
    std::unique_ptr<grpc::Server> grpc_server_;

    // Master stub for heartbeats
    std::unique_ptr<dfs::master::MasterService::Stub> master_stub_;

    // Heartbeat thread
    std::thread heartbeat_thread_;
    std::atomic<bool> running_{false};
};

}  // namespace chunk
}  // namespace dfs
