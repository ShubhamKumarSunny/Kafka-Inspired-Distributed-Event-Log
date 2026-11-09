// POSIX file helpers.
#pragma once

#include <string>
#include <vector>

namespace elog {

void make_dirs(const std::string& path);               // mkdir -p; throws on failure
bool file_exists(const std::string& path);
bool read_file(const std::string& path, std::string* out);
// Write to path.tmp, fsync, rename over path, fsync the directory.
void write_file_atomic(const std::string& path, const std::string& data);
void fsync_dir(const std::string& dir);
std::vector<std::string> list_dir(const std::string& dir);  // names only, no . / ..
std::string parent_dir(const std::string& path);

}  // namespace elog
