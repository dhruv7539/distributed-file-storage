#include <iostream>
#include <string>
#include <vector>
#include <thread>
#include <atomic>
#include <chrono>
#include <random>
#include <mutex>
#include <spdlog/spdlog.h>

#include "common/config.h"
#include "client/dfs_client.h"

struct BenchmarkConfig {
    std::string master_address = "localhost:50051";
    int num_clients = 8;
    int ops_per_client = 2500;
    int data_size_bytes = 4096;       // 4KB per write
    double write_ratio = 0.5;         // 50% writes, 50% reads
    int warmup_files = 100;           // pre-create this many files
    std::string mode = "mixed";       // "mixed" or "metadata"
};

struct BenchmarkResult {
    int64_t total_ops = 0;
    int64_t successful_ops = 0;
    int64_t failed_ops = 0;
    double elapsed_sec = 0.0;
    double ops_per_sec = 0.0;
    double avg_latency_ms = 0.0;
    double p99_latency_ms = 0.0;
    int64_t total_bytes = 0;
};

std::string random_data(int size) {
    static thread_local std::mt19937 rng(
        std::chrono::steady_clock::now().time_since_epoch().count());
    std::string data(size, 0);
    for (auto& c : data) {
        c = 'A' + (rng() % 26);
    }
    return data;
}

void run_client_workload(
    int client_id,
    const BenchmarkConfig& cfg,
    std::atomic<int64_t>& total_ops,
    std::atomic<int64_t>& successful_ops,
    std::atomic<int64_t>& failed_ops,
    std::atomic<int64_t>& total_bytes,
    std::vector<double>& latencies,
    std::mutex& latencies_mutex)
{
    dfs::ClientConfig client_cfg;
    client_cfg.master_address = cfg.master_address;
    client_cfg.timeout_ms = 10000;

    dfs::client::DFSClient client(client_cfg);

    std::mt19937 rng(client_id * 1000 + 42);
    std::uniform_real_distribution<double> op_dist(0.0, 1.0);
    std::uniform_int_distribution<int> file_dist(0, cfg.warmup_files - 1);

    std::string data = random_data(cfg.data_size_bytes);

    int write_counter = 0;
    for (int i = 0; i < cfg.ops_per_client; ++i) {
        auto start = std::chrono::high_resolution_clock::now();
        bool success = false;

        double op_type = op_dist(rng);

        if (op_type < cfg.write_ratio) {
            // Write to a unique file (avoids contention with concurrent reads)
            std::string path = "/benchmark/w_" + std::to_string(client_id)
                             + "_" + std::to_string(write_counter++);
            success = client.write_file(path, data);
            if (success) {
                total_bytes += cfg.data_size_bytes;
            }
        } else {
            // Read from warmup files (guaranteed to have data)
            int file_idx = file_dist(rng);
            std::string path = "/benchmark/file_" + std::to_string(file_idx);
            std::string read_data;
            success = client.read_file(path, read_data);
            if (success) {
                total_bytes += read_data.size();
            }
        }

        auto end = std::chrono::high_resolution_clock::now();
        double latency_ms = std::chrono::duration<double, std::milli>(end - start).count();

        {
            std::lock_guard<std::mutex> lock(latencies_mutex);
            latencies.push_back(latency_ms);
        }

        total_ops++;
        if (success) {
            successful_ops++;
        } else {
            failed_ops++;
        }
    }
}

// Metadata-only workload: single-RPC ops (create, info, list, delete)
// Measures pure master throughput without chunk server involvement
void run_metadata_workload(
    int client_id,
    const BenchmarkConfig& cfg,
    std::atomic<int64_t>& total_ops,
    std::atomic<int64_t>& successful_ops,
    std::atomic<int64_t>& failed_ops,
    std::atomic<int64_t>& total_bytes,
    std::vector<double>& latencies,
    std::mutex& latencies_mutex)
{
    dfs::ClientConfig client_cfg;
    client_cfg.master_address = cfg.master_address;
    client_cfg.timeout_ms = 10000;

    dfs::client::DFSClient client(client_cfg);

    std::mt19937 rng(client_id * 1000 + 42);
    std::uniform_real_distribution<double> op_dist(0.0, 1.0);
    std::uniform_int_distribution<int> file_dist(0, cfg.warmup_files - 1);

    int counter = 0;
    for (int i = 0; i < cfg.ops_per_client; ++i) {
        auto start = std::chrono::high_resolution_clock::now();
        bool success = false;
        double op_type = op_dist(rng);

        if (op_type < cfg.write_ratio * 0.5) {
            // Create file (single Raft propose)
            std::string path = "/benchmark/m_" + std::to_string(client_id)
                             + "_" + std::to_string(counter++);
            success = client.create_file(path);
        } else if (op_type < cfg.write_ratio) {
            // Delete file (single Raft propose)
            if (counter > 0) {
                std::string path = "/benchmark/m_" + std::to_string(client_id)
                                 + "_" + std::to_string(--counter);
                success = client.delete_file(path);
            } else {
                success = true;  // nothing to delete, count as success
            }
        } else {
            // Get file info (pure read, no Raft)
            int file_idx = file_dist(rng);
            std::string path = "/benchmark/file_" + std::to_string(file_idx);
            dfs::client::DFSClient::FileInfo fi;
            success = client.get_file_info(path, fi);
        }

        auto end = std::chrono::high_resolution_clock::now();
        double latency_ms = std::chrono::duration<double, std::milli>(end - start).count();

        {
            std::lock_guard<std::mutex> lock(latencies_mutex);
            latencies.push_back(latency_ms);
        }

        total_ops++;
        if (success) {
            successful_ops++;
        } else {
            failed_ops++;
        }
    }
}

int main(int argc, char* argv[]) {
    spdlog::set_level(spdlog::level::warn);

    BenchmarkConfig cfg;

    // Parse command-line args
    for (int i = 1; i < argc; i += 2) {
        std::string arg = argv[i];
        if (i + 1 >= argc) break;
        std::string val = argv[i + 1];

        if (arg == "--master") cfg.master_address = val;
        else if (arg == "--clients") cfg.num_clients = std::stoi(val);
        else if (arg == "--ops") cfg.ops_per_client = std::stoi(val);
        else if (arg == "--size") cfg.data_size_bytes = std::stoi(val);
        else if (arg == "--write-ratio") cfg.write_ratio = std::stod(val);
        else if (arg == "--warmup") cfg.warmup_files = std::stoi(val);
        else if (arg == "--mode") cfg.mode = val;
    }

    std::cout << "====================================\n"
              << "  DFS Benchmark\n"
              << "====================================\n"
              << "Master:        " << cfg.master_address << "\n"
              << "Clients:       " << cfg.num_clients << "\n"
              << "Ops/client:    " << cfg.ops_per_client << "\n"
              << "Data size:     " << cfg.data_size_bytes << " bytes\n"
              << "Write ratio:   " << (cfg.write_ratio * 100) << "%\n"
              << "Warmup files:  " << cfg.warmup_files << "\n"
              << "Mode:          " << cfg.mode << "\n"
              << "====================================\n" << std::endl;

    // Phase 1: Warmup — create directory and files
    std::cout << "Phase 1: Warming up..." << std::endl;
    {
        dfs::ClientConfig client_cfg;
        client_cfg.master_address = cfg.master_address;
        client_cfg.timeout_ms = 10000;
        dfs::client::DFSClient warmup_client(client_cfg);

        warmup_client.mkdir("/benchmark");

        if (cfg.mode == "mixed") {
            std::string warmup_data = random_data(cfg.data_size_bytes);
            for (int i = 0; i < cfg.warmup_files; ++i) {
                std::string path = "/benchmark/file_" + std::to_string(i);
                warmup_client.create_file(path);
                warmup_client.write_file(path, warmup_data);

                if ((i + 1) % 10 == 0) {
                    std::cout << "  Created " << (i + 1) << "/" << cfg.warmup_files << " files\r" << std::flush;
                }
            }
            std::cout << "  Created " << cfg.warmup_files << " files.            " << std::endl;
        } else {
            // Metadata mode: create lightweight warmup files (no data)
            for (int i = 0; i < cfg.warmup_files; ++i) {
                std::string path = "/benchmark/file_" + std::to_string(i);
                warmup_client.create_file(path);
            }
            std::cout << "  Created " << cfg.warmup_files << " metadata entries." << std::endl;
        }
    }

    // Phase 2: Benchmark
    std::cout << "Phase 2: Running benchmark..." << std::endl;

    std::atomic<int64_t> total_ops{0};
    std::atomic<int64_t> successful_ops{0};
    std::atomic<int64_t> failed_ops{0};
    std::atomic<int64_t> total_bytes{0};
    std::vector<double> latencies;
    std::mutex latencies_mutex;

    auto start_time = std::chrono::high_resolution_clock::now();

    std::vector<std::thread> threads;
    for (int i = 0; i < cfg.num_clients; ++i) {
        if (cfg.mode == "metadata") {
            threads.emplace_back(run_metadata_workload,
                i, std::ref(cfg),
                std::ref(total_ops), std::ref(successful_ops),
                std::ref(failed_ops), std::ref(total_bytes),
                std::ref(latencies), std::ref(latencies_mutex));
        } else {
            threads.emplace_back(run_client_workload,
                i, std::ref(cfg),
                std::ref(total_ops), std::ref(successful_ops),
                std::ref(failed_ops), std::ref(total_bytes),
                std::ref(latencies), std::ref(latencies_mutex));
        }
    }

    for (auto& t : threads) {
        t.join();
    }

    auto end_time = std::chrono::high_resolution_clock::now();
    double elapsed = std::chrono::duration<double>(end_time - start_time).count();

    // Calculate results
    BenchmarkResult result;
    result.total_ops = total_ops;
    result.successful_ops = successful_ops;
    result.failed_ops = failed_ops;
    result.elapsed_sec = elapsed;
    result.ops_per_sec = total_ops / elapsed;
    result.total_bytes = total_bytes;

    // Sort latencies for percentile calculation
    std::sort(latencies.begin(), latencies.end());
    if (!latencies.empty()) {
        double sum = 0;
        for (auto& l : latencies) sum += l;
        result.avg_latency_ms = sum / latencies.size();

        size_t p99_idx = static_cast<size_t>(latencies.size() * 0.99);
        if (p99_idx >= latencies.size()) p99_idx = latencies.size() - 1;
        result.p99_latency_ms = latencies[p99_idx];
    }

    // Print results
    std::cout << "\n====================================\n"
              << "  Results\n"
              << "====================================\n"
              << "Total operations:   " << result.total_ops << "\n"
              << "Successful:         " << result.successful_ops << "\n"
              << "Failed:             " << result.failed_ops << "\n"
              << "Elapsed time:       " << result.elapsed_sec << "s\n"
              << "Throughput:         " << result.ops_per_sec << " ops/sec\n"
              << "Avg latency:        " << result.avg_latency_ms << " ms\n"
              << "P99 latency:        " << result.p99_latency_ms << " ms\n"
              << "Total data xfer:    " << (result.total_bytes / (1024.0 * 1024.0)) << " MB\n"
              << "Bandwidth:          " << (result.total_bytes / elapsed / (1024.0 * 1024.0)) << " MB/s\n"
              << "====================================" << std::endl;

    return 0;
}
