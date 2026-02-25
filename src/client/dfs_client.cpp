#include "client/dfs_client.h"

#include <spdlog/spdlog.h>
#include "common/utils.h"

namespace dfs {
namespace client {

DFSClient::DFSClient(const ClientConfig& config)
    : config_(config)
{
    auto channel = grpc::CreateChannel(config_.master_address,
                                       grpc::InsecureChannelCredentials());
    master_stub_ = dfs::master::MasterService::NewStub(channel);
    spdlog::info("DFSClient connected to master at {}", config_.master_address);
}

dfs::chunk::ChunkService::Stub* DFSClient::get_chunk_stub(const std::string& address) {
    auto it = chunk_stubs_.find(address);
    if (it != chunk_stubs_.end()) {
        return it->second.get();
    }

    auto channel = grpc::CreateChannel(address, grpc::InsecureChannelCredentials());
    auto stub = dfs::chunk::ChunkService::NewStub(channel);
    auto* raw = stub.get();
    chunk_stubs_[address] = std::move(stub);
    return raw;
}

bool DFSClient::create_file(const std::string& path) {
    dfs::master::CreateFileRequest req;
    req.set_path(utils::normalize_path(path));

    dfs::master::CreateFileResponse resp;
    grpc::ClientContext ctx;
    ctx.set_deadline(std::chrono::system_clock::now() +
                     std::chrono::milliseconds(config_.timeout_ms));

    auto status = master_stub_->CreateFile(&ctx, req, &resp);
    if (!status.ok()) {
        spdlog::error("CreateFile RPC failed: {}", status.error_message());
        return false;
    }

    if (resp.status().code() != 0) {
        spdlog::error("CreateFile failed: {}", resp.status().message());
        return false;
    }

    return true;
}

bool DFSClient::delete_file(const std::string& path) {
    dfs::master::DeleteFileRequest req;
    req.set_path(utils::normalize_path(path));

    dfs::master::DeleteFileResponse resp;
    grpc::ClientContext ctx;
    ctx.set_deadline(std::chrono::system_clock::now() +
                     std::chrono::milliseconds(config_.timeout_ms));

    auto status = master_stub_->DeleteFile(&ctx, req, &resp);
    if (!status.ok()) {
        spdlog::error("DeleteFile RPC failed: {}", status.error_message());
        return false;
    }

    return resp.status().code() == 0;
}

bool DFSClient::mkdir(const std::string& path) {
    dfs::master::MkdirRequest req;
    req.set_path(utils::normalize_path(path));

    dfs::master::MkdirResponse resp;
    grpc::ClientContext ctx;
    ctx.set_deadline(std::chrono::system_clock::now() +
                     std::chrono::milliseconds(config_.timeout_ms));

    auto status = master_stub_->Mkdir(&ctx, req, &resp);
    if (!status.ok()) {
        spdlog::error("Mkdir RPC failed: {}", status.error_message());
        return false;
    }

    if (resp.status().code() != 0) {
        spdlog::error("Mkdir failed: {}", resp.status().message());
        return false;
    }

    return true;
}

bool DFSClient::get_file_info(const std::string& path, FileInfo& out) {
    dfs::master::GetFileInfoRequest req;
    req.set_path(utils::normalize_path(path));

    dfs::master::GetFileInfoResponse resp;
    grpc::ClientContext ctx;
    ctx.set_deadline(std::chrono::system_clock::now() +
                     std::chrono::milliseconds(config_.timeout_ms));

    auto status = master_stub_->GetFileInfo(&ctx, req, &resp);
    if (!status.ok()) {
        spdlog::error("GetFileInfo RPC failed: {}", status.error_message());
        return false;
    }

    if (resp.status().code() != 0) {
        return false;
    }

    out.path = resp.metadata().path();
    out.file_size = resp.metadata().file_size();
    out.is_directory = resp.metadata().is_directory();
    out.created_at = resp.metadata().created_at();
    out.modified_at = resp.metadata().modified_at();
    return true;
}

bool DFSClient::list_directory(const std::string& path, std::vector<FileInfo>& out) {
    dfs::master::ListDirectoryRequest req;
    req.set_path(utils::normalize_path(path));

    dfs::master::ListDirectoryResponse resp;
    grpc::ClientContext ctx;
    ctx.set_deadline(std::chrono::system_clock::now() +
                     std::chrono::milliseconds(config_.timeout_ms));

    auto status = master_stub_->ListDirectory(&ctx, req, &resp);
    if (!status.ok()) {
        spdlog::error("ListDirectory RPC failed: {}", status.error_message());
        return false;
    }

    if (resp.status().code() != 0) {
        spdlog::error("ListDirectory failed: {}", resp.status().message());
        return false;
    }

    out.clear();
    for (int i = 0; i < resp.entries_size(); ++i) {
        FileInfo fi;
        fi.path = resp.entries(i).path();
        fi.file_size = resp.entries(i).file_size();
        fi.is_directory = resp.entries(i).is_directory();
        fi.created_at = resp.entries(i).created_at();
        fi.modified_at = resp.entries(i).modified_at();
        out.push_back(fi);
    }

    return true;
}

bool DFSClient::write_file(const std::string& path, const std::string& data) {
    std::string norm_path = utils::normalize_path(path);
    int64_t chunk_size = config_.chunk_size_bytes;
    int64_t total_size = static_cast<int64_t>(data.size());
    int64_t num_chunks = (total_size + chunk_size - 1) / chunk_size;

    if (num_chunks == 0) num_chunks = 1;

    for (int64_t i = 0; i < num_chunks; ++i) {
        // 1. Ask master to allocate chunk
        dfs::master::AllocateChunkRequest alloc_req;
        alloc_req.set_file_path(norm_path);
        alloc_req.set_chunk_index(i);

        dfs::master::AllocateChunkResponse alloc_resp;
        grpc::ClientContext alloc_ctx;
        alloc_ctx.set_deadline(std::chrono::system_clock::now() +
                               std::chrono::milliseconds(config_.timeout_ms));

        auto alloc_status = master_stub_->AllocateChunk(&alloc_ctx, alloc_req, &alloc_resp);
        if (!alloc_status.ok() || alloc_resp.status().code() != 0) {
            spdlog::error("Failed to allocate chunk {} for {}: {}",
                         i, norm_path,
                         alloc_status.ok() ? alloc_resp.status().message()
                                           : alloc_status.error_message());
            return false;
        }

        if (alloc_resp.locations_size() == 0) {
            spdlog::error("No chunk servers available for chunk {}", i);
            return false;
        }

        // 2. Extract chunk data
        int64_t offset = i * chunk_size;
        int64_t len = std::min(chunk_size, total_size - offset);
        std::string chunk_data = data.substr(offset, len);

        // 3. Write to primary chunk server (with chain replication)
        std::string primary_addr = alloc_resp.locations(0).address();
        auto* stub = get_chunk_stub(primary_addr);

        dfs::chunk::WriteChunkRequest write_req;
        write_req.mutable_handle()->set_chunk_id(alloc_resp.handle().chunk_id());
        write_req.set_offset(0);
        write_req.set_data(chunk_data);
        write_req.set_version(alloc_resp.version());

        // Add remaining locations as forward targets
        for (int j = 1; j < alloc_resp.locations_size(); ++j) {
            auto* fwd = write_req.add_forward_to();
            fwd->set_server_id(alloc_resp.locations(j).server_id());
            fwd->set_address(alloc_resp.locations(j).address());
        }

        dfs::chunk::WriteChunkResponse write_resp;
        grpc::ClientContext write_ctx;
        write_ctx.set_deadline(std::chrono::system_clock::now() +
                               std::chrono::seconds(30));

        auto write_status = stub->WriteChunk(&write_ctx, write_req, &write_resp);
        if (!write_status.ok() || write_resp.status().code() != 0) {
            spdlog::error("Failed to write chunk {} to {}", i, primary_addr);
            return false;
        }

        // 4. Report completed write to master
        dfs::master::ReportCompletedWriteRequest report_req;
        report_req.set_file_path(norm_path);
        report_req.set_chunk_index(i);
        report_req.mutable_handle()->set_chunk_id(alloc_resp.handle().chunk_id());
        report_req.set_bytes_written(len);

        dfs::master::ReportCompletedWriteResponse report_resp;
        grpc::ClientContext report_ctx;
        report_ctx.set_deadline(std::chrono::system_clock::now() +
                                std::chrono::milliseconds(config_.timeout_ms));

        master_stub_->ReportCompletedWrite(&report_ctx, report_req, &report_resp);

        spdlog::debug("Wrote chunk {}/{} ({} bytes) for {}",
                      i + 1, num_chunks, len, norm_path);
    }

    spdlog::debug("Successfully wrote {} bytes to {}", total_size, norm_path);
    return true;
}

bool DFSClient::read_file(const std::string& path, std::string& data) {
    std::string norm_path = utils::normalize_path(path);

    // Get file info with chunk locations in a single RPC
    dfs::master::GetFileInfoRequest info_req;
    info_req.set_path(norm_path);

    dfs::master::GetFileInfoResponse info_resp;
    grpc::ClientContext info_ctx;
    info_ctx.set_deadline(std::chrono::system_clock::now() +
                          std::chrono::milliseconds(config_.timeout_ms));

    auto info_status = master_stub_->GetFileInfo(&info_ctx, info_req, &info_resp);
    if (!info_status.ok() || info_resp.status().code() != 0) {
        spdlog::error("File not found: {}", norm_path);
        return false;
    }

    auto& meta = info_resp.metadata();
    if (meta.is_directory()) {
        spdlog::error("Cannot read directory: {}", norm_path);
        return false;
    }

    if (meta.file_size() == 0) {
        data.clear();
        return true;
    }

    data.clear();
    data.reserve(meta.file_size());
    int64_t chunk_size = config_.chunk_size_bytes;

    // Use chunk info from GetFileInfo response directly (skip GetChunkLocations RPC)
    for (int ci = 0; ci < meta.chunks_size(); ++ci) {
        auto& chunk_info = meta.chunks(ci);
        bool chunk_read = false;

        for (int j = 0; j < chunk_info.locations_size(); ++j) {
            std::string addr = chunk_info.locations(j).address();
            auto* stub = get_chunk_stub(addr);

            dfs::chunk::ReadChunkRequest read_req;
            read_req.mutable_handle()->set_chunk_id(chunk_info.handle().chunk_id());
            read_req.set_offset(0);
            read_req.set_length(chunk_size);
            read_req.set_version(chunk_info.version());

            dfs::chunk::ReadChunkResponse read_resp;
            grpc::ClientContext read_ctx;
            read_ctx.set_deadline(std::chrono::system_clock::now() +
                                  std::chrono::seconds(30));

            auto read_status = stub->ReadChunk(&read_ctx, read_req, &read_resp);
            if (read_status.ok() && read_resp.status().code() == 0) {
                data.append(read_resp.data());
                chunk_read = true;
                break;
            }
        }

        if (!chunk_read) {
            spdlog::error("Failed to read chunk {} from any replica", ci);
            return false;
        }
    }

    spdlog::debug("Successfully read {} bytes from {}", data.size(), norm_path);
    return true;
}

bool DFSClient::append_file(const std::string& path, const std::string& data) {
    // For simplicity: read existing data, append, and write back
    // A production system would optimize this with record append
    std::string existing;
    read_file(path, existing);
    existing.append(data);
    return write_file(path, existing);
}

}  // namespace client
}  // namespace dfs
