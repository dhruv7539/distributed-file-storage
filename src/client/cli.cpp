#include <iostream>
#include <fstream>
#include <sstream>
#include <string>
#include <vector>
#include <spdlog/spdlog.h>

#include "common/config.h"
#include "client/dfs_client.h"

void print_usage() {
    std::cout << "Usage: dfs_cli [--config <path>] <command> [args...]\n"
              << "\nCommands:\n"
              << "  mkdir <path>              Create a directory\n"
              << "  create <path>             Create an empty file\n"
              << "  delete <path>             Delete a file\n"
              << "  info <path>               Get file/directory info\n"
              << "  ls <path>                 List directory contents\n"
              << "  put <local_file> <path>   Upload a local file\n"
              << "  get <path> <local_file>   Download a file\n"
              << "  write <path> <text>       Write text to a file\n"
              << "  read <path>               Read and print file contents\n"
              << std::endl;
}

int main(int argc, char* argv[]) {
    spdlog::set_level(spdlog::level::warn);

    std::string config_path = "config/client.json";
    int arg_start = 1;

    // Parse --config option
    if (argc > 2 && std::string(argv[1]) == "--config") {
        config_path = argv[2];
        arg_start = 3;
    }

    if (argc - arg_start < 1) {
        print_usage();
        return 1;
    }

    std::string command = argv[arg_start];

    try {
        dfs::ClientConfig config;
        try {
            config = dfs::load_client_config(config_path);
        } catch (...) {
            // Use defaults
            config.master_address = "localhost:50051";
        }

        dfs::client::DFSClient client(config);

        if (command == "mkdir" && argc - arg_start >= 2) {
            bool ok = client.mkdir(argv[arg_start + 1]);
            std::cout << (ok ? "Directory created" : "Failed to create directory") << std::endl;
            return ok ? 0 : 1;
        }
        else if (command == "create" && argc - arg_start >= 2) {
            bool ok = client.create_file(argv[arg_start + 1]);
            std::cout << (ok ? "File created" : "Failed to create file") << std::endl;
            return ok ? 0 : 1;
        }
        else if (command == "delete" && argc - arg_start >= 2) {
            bool ok = client.delete_file(argv[arg_start + 1]);
            std::cout << (ok ? "File deleted" : "Failed to delete file") << std::endl;
            return ok ? 0 : 1;
        }
        else if (command == "info" && argc - arg_start >= 2) {
            dfs::client::DFSClient::FileInfo fi;
            if (client.get_file_info(argv[arg_start + 1], fi)) {
                std::cout << "Path:      " << fi.path << "\n"
                          << "Type:      " << (fi.is_directory ? "directory" : "file") << "\n"
                          << "Size:      " << fi.file_size << " bytes\n"
                          << "Created:   " << fi.created_at << "\n"
                          << "Modified:  " << fi.modified_at << "\n";
            } else {
                std::cout << "Not found" << std::endl;
                return 1;
            }
        }
        else if (command == "ls" && argc - arg_start >= 2) {
            std::vector<dfs::client::DFSClient::FileInfo> entries;
            if (client.list_directory(argv[arg_start + 1], entries)) {
                for (auto& e : entries) {
                    std::cout << (e.is_directory ? "d " : "f ")
                              << e.file_size << "\t"
                              << e.path << "\n";
                }
                if (entries.empty()) {
                    std::cout << "(empty)" << std::endl;
                }
            } else {
                std::cout << "Failed to list directory" << std::endl;
                return 1;
            }
        }
        else if (command == "put" && argc - arg_start >= 3) {
            std::string local_path = argv[arg_start + 1];
            std::string remote_path = argv[arg_start + 2];

            std::ifstream file(local_path, std::ios::binary);
            if (!file.is_open()) {
                std::cerr << "Cannot open local file: " << local_path << std::endl;
                return 1;
            }

            std::ostringstream ss;
            ss << file.rdbuf();
            std::string data = ss.str();

            // Create file first
            client.create_file(remote_path);

            bool ok = client.write_file(remote_path, data);
            std::cout << (ok ? "Upload complete" : "Upload failed")
                      << " (" << data.size() << " bytes)" << std::endl;
            return ok ? 0 : 1;
        }
        else if (command == "get" && argc - arg_start >= 3) {
            std::string remote_path = argv[arg_start + 1];
            std::string local_path = argv[arg_start + 2];

            std::string data;
            if (!client.read_file(remote_path, data)) {
                std::cerr << "Failed to read remote file" << std::endl;
                return 1;
            }

            std::ofstream file(local_path, std::ios::binary);
            file.write(data.data(), data.size());
            std::cout << "Download complete (" << data.size() << " bytes)" << std::endl;
        }
        else if (command == "write" && argc - arg_start >= 3) {
            std::string path = argv[arg_start + 1];
            std::string text = argv[arg_start + 2];

            // Concatenate remaining args as text
            for (int i = arg_start + 3; i < argc; ++i) {
                text += " ";
                text += argv[i];
            }

            // Create file if it doesn't exist
            client.create_file(path);

            bool ok = client.write_file(path, text);
            std::cout << (ok ? "Write complete" : "Write failed") << std::endl;
            return ok ? 0 : 1;
        }
        else if (command == "read" && argc - arg_start >= 2) {
            std::string data;
            if (client.read_file(argv[arg_start + 1], data)) {
                std::cout << data << std::endl;
            } else {
                std::cerr << "Failed to read file" << std::endl;
                return 1;
            }
        }
        else {
            print_usage();
            return 1;
        }

    } catch (const std::exception& ex) {
        std::cerr << "Error: " << ex.what() << std::endl;
        return 1;
    }

    return 0;
}
