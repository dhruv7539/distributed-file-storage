#include "chunk/chunk_server.h"

#include <spdlog/spdlog.h>
#include "common/utils.h"
#include "chunk.grpc.pb.h"

namespace dfs {
namespace chunk {

ChunkServer::ChunkServer(const ChunkServerConfig& config)
    : config_(config)
    , store_(config.data_dir, config.max_storage_bytes)
{
    // Create master stub
    auto channel = grpc::CreateChannel(config_.master_address,
                                       grpc::InsecureChannelCredentials());
    master_stub_ = dfs::master::MasterService::NewStub(channel);

    spdlog::info("ChunkServer created: id={}, address={}, master={}",
                 config_.id, config_.address, config_.master_address);
}

ChunkServer::~ChunkServer() {
    stop();
}

void ChunkServer::start() {
    running_ = true;

    // Start gRPC server
    grpc::ServerBuilder builder;
    builder.AddListeningPort(config_.address, grpc::InsecureServerCredentials());
    builder.SetMaxReceiveMessageSize(128 * 1024 * 1024);  // 128MB

    chunk_service_ = std::make_unique<ChunkServiceImpl>(this);
    builder.RegisterService(chunk_service_.get());

    grpc_server_ = builder.BuildAndStart();
    spdlog::info("ChunkServer gRPC listening on {}", config_.address);

    // Start heartbeat thread
    heartbeat_thread_ = std::thread(&ChunkServer::heartbeat_loop, this);

    spdlog::info("ChunkServer started successfully");
}

void ChunkServer::stop() {
    if (!running_.exchange(false)) return;

    if (grpc_server_) grpc_server_->Shutdown();
    if (heartbeat_thread_.joinable()) heartbeat_thread_.join();

    spdlog::info("ChunkServer stopped");
}

void ChunkServer::wait() {
    if (grpc_server_) {
        grpc_server_->Wait();
    }
}

bool ChunkServer::forward_write(const std::string& address,
                                const std::string& chunk_id,
                                const std::string& data,
                                int64_t version) {
    auto channel = grpc::CreateChannel(address, grpc::InsecureChannelCredentials());
    auto stub = dfs::chunk::ChunkService::NewStub(channel);

    dfs::chunk::ReplicateChunkRequest req;
    req.mutable_handle()->set_chunk_id(chunk_id);
    req.set_data(data);
    req.set_version(version);

    dfs::chunk::ReplicateChunkResponse resp;
    grpc::ClientContext ctx;
    ctx.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(10));

    auto status = stub->ReplicateChunk(&ctx, req, &resp);
    if (!status.ok()) {
        spdlog::warn("Replication to {} failed: {}", address, status.error_message());
        return false;
    }

    return resp.status().code() == 0;
}

void ChunkServer::heartbeat_loop() {
    while (running_) {
        std::this_thread::sleep_for(
            std::chrono::milliseconds(config_.heartbeat_interval_ms));
        if (!running_) break;

        try {
            dfs::master::HeartbeatRequest req;
            auto* server = req.mutable_server();
            server->set_server_id(config_.id);
            server->set_address(config_.address);

            req.set_available_space_bytes(store_.available_space());
            req.set_num_chunks(store_.num_chunks());

            auto chunk_ids = store_.all_chunk_ids();
            for (auto& id : chunk_ids) {
                req.add_chunk_ids(id);
            }

            dfs::master::HeartbeatResponse resp;
            grpc::ClientContext ctx;
            ctx.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(5));

            auto status = master_stub_->Heartbeat(&ctx, req, &resp);
            if (!status.ok()) {
                spdlog::warn("Heartbeat to master failed: {}", status.error_message());
            } else {
                // Process any chunks to delete
                for (int i = 0; i < resp.chunks_to_delete_size(); ++i) {
                    store_.remove(resp.chunks_to_delete(i));
                }
            }
        } catch (const std::exception& ex) {
            spdlog::warn("Heartbeat error: {}", ex.what());
        }
    }
}

}  // namespace chunk
}  // namespace dfs
