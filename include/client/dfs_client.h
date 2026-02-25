#pragma once

#include <string>
#include <vector>
#include <memory>
#include <map>

#include <grpcpp/grpcpp.h>

#include "common/config.h"
#include "master.grpc.pb.h"
#include "chunk.grpc.pb.h"

namespace dfs {
namespace client {

class DFSClient {
public:
    explicit DFSClient(const ClientConfig& config);

    // File operations
    bool create_file(const std::string& path);
    bool delete_file(const std::string& path);
    bool mkdir(const std::string& path);

    struct FileInfo {
        std::string path;
        int64_t file_size;
        bool is_directory;
        int64_t created_at;
        int64_t modified_at;
    };

    bool get_file_info(const std::string& path, FileInfo& out);
    bool list_directory(const std::string& path, std::vector<FileInfo>& out);

    // Data operations
    bool write_file(const std::string& path, const std::string& data);
    bool read_file(const std::string& path, std::string& data);

    // Append to file
    bool append_file(const std::string& path, const std::string& data);

private:
    // Get or create a chunk service stub for a given address
    dfs::chunk::ChunkService::Stub* get_chunk_stub(const std::string& address);

    ClientConfig config_;
    std::unique_ptr<dfs::master::MasterService::Stub> master_stub_;
    std::map<std::string, std::unique_ptr<dfs::chunk::ChunkService::Stub>> chunk_stubs_;
};

}  // namespace client
}  // namespace dfs
