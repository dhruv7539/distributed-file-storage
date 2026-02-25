#pragma once

#include <string>
#include <chrono>
#include <random>
#include <sstream>
#include <iomanip>
#include <functional>

namespace dfs {
namespace utils {

// Generate a UUID-like unique ID
std::string generate_uuid();

// Get current timestamp in milliseconds
int64_t now_ms();

// Get current timestamp in seconds
int64_t now_sec();

// Random integer in [lo, hi]
int random_int(int lo, int hi);

// Normalize a file path (remove trailing /, ensure leading /)
std::string normalize_path(const std::string& path);

// Get parent directory path
std::string parent_path(const std::string& path);

// Get filename from path
std::string basename(const std::string& path);

// Ensure directory exists (creates recursively)
bool ensure_directory(const std::string& path);

// File size on disk
int64_t file_size(const std::string& path);

}  // namespace utils
}  // namespace dfs
