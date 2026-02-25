#include "master/master_service.h"
#include "master/master_server.h"

#include <spdlog/spdlog.h>
#include <nlohmann/json.hpp>
#include "common/utils.h"

namespace dfs {
namespace master {

MasterServiceImpl::MasterServiceImpl(MasterServer* server) : server_(server) {}

grpc::Status MasterServiceImpl::CreateFile(
    grpc::ServerContext* ctx,
    const dfs::master::CreateFileRequest* req,
    dfs::master::CreateFileResponse* resp)
{
    auto* status = resp->mutable_status();

    if (!server_->raft().is_leader()) {
        status->set_code(1);
        status->set_message("Not leader. Leader is: " + server_->raft().leader_id());
        return grpc::Status::OK;
    }

    std::string path = utils::normalize_path(req->path());

    // Propose through Raft
    nlohmann::json cmd;
    cmd["path"] = path;
    auto future = server_->raft().propose("create_file", cmd.dump());

    // Wait for commit
    bool committed = future.get();
    if (!committed) {
        status->set_code(2);
        status->set_message("Failed to commit create_file");
        return grpc::Status::OK;
    }

    // Return metadata
    FileEntry entry;
    if (server_->metadata().get_file(path, entry)) {
        status->set_code(0);
        auto* meta = resp->mutable_metadata();
        meta->set_path(entry.path);
        meta->set_file_size(entry.file_size);
        meta->set_is_directory(entry.is_directory);
        meta->set_created_at(entry.created_at);
        meta->set_modified_at(entry.modified_at);
    } else {
        status->set_code(3);
        status->set_message("File creation failed (parent may not exist)");
    }

    return grpc::Status::OK;
}

grpc::Status MasterServiceImpl::DeleteFile(
    grpc::ServerContext* ctx,
    const dfs::master::DeleteFileRequest* req,
    dfs::master::DeleteFileResponse* resp)
{
    auto* status = resp->mutable_status();

    if (!server_->raft().is_leader()) {
        status->set_code(1);
        status->set_message("Not leader. Leader is: " + server_->raft().leader_id());
        return grpc::Status::OK;
    }

    std::string path = utils::normalize_path(req->path());

    nlohmann::json cmd;
    cmd["path"] = path;
    auto future = server_->raft().propose("delete_file", cmd.dump());

    bool committed = future.get();
    if (!committed) {
        status->set_code(2);
        status->set_message("Failed to commit delete_file");
        return grpc::Status::OK;
    }

    status->set_code(0);
    return grpc::Status::OK;
}

grpc::Status MasterServiceImpl::GetFileInfo(
    grpc::ServerContext* ctx,
    const dfs::master::GetFileInfoRequest* req,
    dfs::master::GetFileInfoResponse* resp)
{
    auto* status = resp->mutable_status();
    std::string path = utils::normalize_path(req->path());

    FileEntry entry;
    if (!server_->metadata().get_file(path, entry)) {
        status->set_code(1);
        status->set_message("File not found: " + path);
        return grpc::Status::OK;
    }

    status->set_code(0);
    auto* meta = resp->mutable_metadata();
    meta->set_path(entry.path);
    meta->set_file_size(entry.file_size);
    meta->set_is_directory(entry.is_directory);
    meta->set_created_at(entry.created_at);
    meta->set_modified_at(entry.modified_at);
    meta->set_chunk_size(server_->config().chunk_size_bytes);

    // Fill in chunk info
    for (auto& [idx, chunk_id] : entry.chunks) {
        auto* ci = meta->add_chunks();
        ci->mutable_handle()->set_chunk_id(chunk_id);
        ci->set_version(server_->chunks().get_chunk_version(chunk_id));

        auto locs = server_->chunks().get_chunk_locations(chunk_id);
        for (auto& [sid, addr] : locs) {
            auto* loc = ci->add_locations();
            loc->set_server_id(sid);
            loc->set_address(addr);
        }
    }

    return grpc::Status::OK;
}

grpc::Status MasterServiceImpl::ListDirectory(
    grpc::ServerContext* ctx,
    const dfs::master::ListDirectoryRequest* req,
    dfs::master::ListDirectoryResponse* resp)
{
    auto* status = resp->mutable_status();
    std::string path = utils::normalize_path(req->path());

    if (!server_->metadata().is_directory(path)) {
        status->set_code(1);
        status->set_message("Not a directory: " + path);
        return grpc::Status::OK;
    }

    auto entries = server_->metadata().list_directory(path);
    status->set_code(0);

    for (auto& e : entries) {
        auto* meta = resp->add_entries();
        meta->set_path(e.path);
        meta->set_file_size(e.file_size);
        meta->set_is_directory(e.is_directory);
        meta->set_created_at(e.created_at);
        meta->set_modified_at(e.modified_at);
    }

    return grpc::Status::OK;
}

grpc::Status MasterServiceImpl::Mkdir(
    grpc::ServerContext* ctx,
    const dfs::master::MkdirRequest* req,
    dfs::master::MkdirResponse* resp)
{
    auto* status = resp->mutable_status();

    if (!server_->raft().is_leader()) {
        status->set_code(1);
        status->set_message("Not leader. Leader is: " + server_->raft().leader_id());
        return grpc::Status::OK;
    }

    std::string path = utils::normalize_path(req->path());

    nlohmann::json cmd;
    cmd["path"] = path;
    auto future = server_->raft().propose("mkdir", cmd.dump());

    bool committed = future.get();
    if (!committed) {
        status->set_code(2);
        status->set_message("Failed to commit mkdir");
        return grpc::Status::OK;
    }

    status->set_code(0);
    return grpc::Status::OK;
}

grpc::Status MasterServiceImpl::AllocateChunk(
    grpc::ServerContext* ctx,
    const dfs::master::AllocateChunkRequest* req,
    dfs::master::AllocateChunkResponse* resp)
{
    auto* status = resp->mutable_status();

    if (!server_->raft().is_leader()) {
        status->set_code(1);
        status->set_message("Not leader. Leader is: " + server_->raft().leader_id());
        return grpc::Status::OK;
    }

    std::string path = utils::normalize_path(req->file_path());

    // Allocate chunk from chunk manager
    auto alloc = server_->chunks().allocate_chunk();

    if (alloc.locations.empty()) {
        status->set_code(3);
        status->set_message("No chunk servers available");
        return grpc::Status::OK;
    }

    // Propose chunk assignment through Raft
    nlohmann::json cmd;
    cmd["path"] = path;
    cmd["chunk_index"] = req->chunk_index();
    cmd["chunk_id"] = alloc.chunk_id;
    auto future = server_->raft().propose("assign_chunk", cmd.dump());

    bool committed = future.get();
    if (!committed) {
        status->set_code(2);
        status->set_message("Failed to commit chunk allocation");
        return grpc::Status::OK;
    }

    status->set_code(0);
    resp->mutable_handle()->set_chunk_id(alloc.chunk_id);
    resp->set_version(alloc.version);

    for (auto& [sid, addr] : alloc.locations) {
        auto* loc = resp->add_locations();
        loc->set_server_id(sid);
        loc->set_address(addr);
    }

    return grpc::Status::OK;
}

grpc::Status MasterServiceImpl::GetChunkLocations(
    grpc::ServerContext* ctx,
    const dfs::master::GetChunkLocationsRequest* req,
    dfs::master::GetChunkLocationsResponse* resp)
{
    auto* status = resp->mutable_status();
    std::string path = utils::normalize_path(req->file_path());

    std::string chunk_id = server_->metadata().get_chunk(path, req->chunk_index());
    if (chunk_id.empty()) {
        status->set_code(1);
        status->set_message("Chunk not found");
        return grpc::Status::OK;
    }

    auto locations = server_->chunks().get_chunk_locations(chunk_id);
    if (locations.empty()) {
        status->set_code(2);
        status->set_message("No live servers for chunk");
        return grpc::Status::OK;
    }

    status->set_code(0);
    resp->mutable_handle()->set_chunk_id(chunk_id);
    resp->set_version(server_->chunks().get_chunk_version(chunk_id));

    for (auto& [sid, addr] : locations) {
        auto* loc = resp->add_locations();
        loc->set_server_id(sid);
        loc->set_address(addr);
    }

    return grpc::Status::OK;
}

grpc::Status MasterServiceImpl::ReportCompletedWrite(
    grpc::ServerContext* ctx,
    const dfs::master::ReportCompletedWriteRequest* req,
    dfs::master::ReportCompletedWriteResponse* resp)
{
    auto* status = resp->mutable_status();

    if (!server_->raft().is_leader()) {
        status->set_code(1);
        status->set_message("Not leader");
        return grpc::Status::OK;
    }

    std::string path = utils::normalize_path(req->file_path());

    // Update file size through Raft
    nlohmann::json cmd;
    cmd["path"] = path;
    cmd["chunk_index"] = req->chunk_index();
    cmd["bytes_written"] = req->bytes_written();
    auto future = server_->raft().propose("update_file_size", cmd.dump());

    bool committed = future.get();
    status->set_code(committed ? 0 : 2);
    if (!committed) {
        status->set_message("Failed to commit file size update");
    }

    return grpc::Status::OK;
}

grpc::Status MasterServiceImpl::Heartbeat(
    grpc::ServerContext* ctx,
    const dfs::master::HeartbeatRequest* req,
    dfs::master::HeartbeatResponse* resp)
{
    auto* status = resp->mutable_status();

    std::string server_id = req->server().server_id();
    std::string address = req->server().address();

    // Register if new
    server_->chunks().register_chunk_server(server_id, address);

    // Process heartbeat
    std::vector<std::string> chunk_ids(req->chunk_ids().begin(), req->chunk_ids().end());
    server_->chunks().handle_heartbeat(
        server_id,
        req->available_space_bytes(),
        req->num_chunks(),
        chunk_ids
    );

    status->set_code(0);
    return grpc::Status::OK;
}

}  // namespace master
}  // namespace dfs
