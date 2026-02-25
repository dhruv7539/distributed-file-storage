#include "common/utils.h"

#include <sys/stat.h>
#include <cstring>
#include <algorithm>
#include <random>
#include <fstream>
#include <thread>

namespace dfs {
namespace utils {

static std::mt19937& get_rng() {
    static thread_local std::mt19937 rng(
        std::chrono::steady_clock::now().time_since_epoch().count() ^
        std::hash<std::thread::id>{}(std::this_thread::get_id()));
    return rng;
}

std::string generate_uuid() {
    static const char hex[] = "0123456789abcdef";
    auto& rng = get_rng();
    std::uniform_int_distribution<int> dist(0, 15);

    std::string uuid(36, '-');
    // Format: 8-4-4-4-12
    for (int i = 0; i < 36; i++) {
        if (i == 8 || i == 13 || i == 18 || i == 23) continue;
        uuid[i] = hex[dist(rng)];
    }
    return uuid;
}

int64_t now_ms() {
    return std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::system_clock::now().time_since_epoch()
    ).count();
}

int64_t now_sec() {
    return std::chrono::duration_cast<std::chrono::seconds>(
        std::chrono::system_clock::now().time_since_epoch()
    ).count();
}

int random_int(int lo, int hi) {
    auto& rng = get_rng();
    std::uniform_int_distribution<int> dist(lo, hi);
    return dist(rng);
}

std::string normalize_path(const std::string& path) {
    if (path.empty()) return "/";
    std::string result = path;
    // Ensure leading /
    if (result[0] != '/') {
        result = "/" + result;
    }
    // Remove trailing / (unless root)
    while (result.size() > 1 && result.back() == '/') {
        result.pop_back();
    }
    return result;
}

std::string parent_path(const std::string& path) {
    std::string norm = normalize_path(path);
    if (norm == "/") return "/";
    auto pos = norm.rfind('/');
    if (pos == 0) return "/";
    return norm.substr(0, pos);
}

std::string basename(const std::string& path) {
    std::string norm = normalize_path(path);
    if (norm == "/") return "/";
    auto pos = norm.rfind('/');
    return norm.substr(pos + 1);
}

bool ensure_directory(const std::string& path) {
    // Simple recursive mkdir
    struct stat st;
    if (stat(path.c_str(), &st) == 0) {
        return S_ISDIR(st.st_mode);
    }

    // Try creating parent first
    auto pos = path.rfind('/');
    if (pos != std::string::npos && pos > 0) {
        ensure_directory(path.substr(0, pos));
    }

    return mkdir(path.c_str(), 0755) == 0 || errno == EEXIST;
}

int64_t file_size(const std::string& path) {
    struct stat st;
    if (stat(path.c_str(), &st) != 0) return -1;
    return st.st_size;
}

}  // namespace utils
}  // namespace dfs
