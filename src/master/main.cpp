#include <iostream>
#include <csignal>
#include <atomic>
#include <thread>
#include <spdlog/spdlog.h>

#include "common/config.h"
#include "master/master_server.h"

static std::atomic<bool> g_shutdown{false};

void signal_handler(int /*sig*/) {
    g_shutdown.store(true);
}

int main(int argc, char* argv[]) {
    spdlog::set_level(spdlog::level::info);

    std::string config_path = "config/master.json";
    if (argc > 1) {
        config_path = argv[1];
    }

    try {
        auto config = dfs::load_master_config(config_path);
        dfs::master::MasterServer server(config);

        std::signal(SIGINT, signal_handler);
        std::signal(SIGTERM, signal_handler);

        server.start();
        spdlog::info("Master server running. Press Ctrl+C to stop.");

        // Poll for shutdown signal instead of blocking on wait()
        while (!g_shutdown.load()) {
            std::this_thread::sleep_for(std::chrono::milliseconds(100));
        }

        spdlog::info("Received shutdown signal, stopping...");
        server.stop();
    } catch (const std::exception& ex) {
        spdlog::error("Fatal error: {}", ex.what());
        return 1;
    }

    return 0;
}
