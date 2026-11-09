#include "raft/raft_storage.h"

#include <fcntl.h>
#include <unistd.h>

#include <cerrno>
#include <cstring>
#include <sstream>
#include <stdexcept>

#include "common/crc32.h"
#include "common/fileutil.h"
#include "common/util.h"
#include "storage/record.h"

namespace elog {

RaftStorage::RaftStorage(std::string dir) : dir_(std::move(dir)) {
  make_dirs(dir_);
  std::string meta;
  if (read_file(dir_ + "/raft-meta", &meta)) {
    std::istringstream in(meta);
    in >> term_ >> voted_for_;
  }
  std::string path = dir_ + "/raft-log";
  fd_ = ::open(path.c_str(), O_RDWR | O_CREAT, 0644);
  if (fd_ < 0) throw std::runtime_error("open " + path + ": " + std::strerror(errno));
  std::string data;
  read_file(path, &data);
  size_t pos = 0;
  while (pos + 8 <= data.size()) {
    uint32_t len = get_u32(data.data() + pos);
    uint32_t crc = get_u32(data.data() + pos + 4);
    if (pos + 8 + len > data.size() || crc32(data.data() + pos + 8, len) != crc) break;
    pb::LogEntry e;
    if (!e.ParseFromArray(data.data() + pos + 8, int(len))) break;
    positions_.push_back(pos);
    entries_.push_back(std::move(e));
    pos += 8 + len;
  }
  if (pos != data.size()) {
    ELOG(WARN) << "raft log: dropping torn tail at byte " << pos << " of " << data.size();
    if (::ftruncate(fd_, off_t(pos)) != 0) throw std::runtime_error("ftruncate raft-log");
    ::fsync(fd_);
  }
  file_size_ = pos;
}

RaftStorage::~RaftStorage() {
  if (fd_ >= 0) ::close(fd_);
}

void RaftStorage::save_meta(int64_t term, int32_t voted_for) {
  if (term == term_ && voted_for == voted_for_) return;
  term_ = term;
  voted_for_ = voted_for;
  write_file_atomic(dir_ + "/raft-meta", std::to_string(term) + " " + std::to_string(voted_for) + "\n");
}

void RaftStorage::append(const std::vector<pb::LogEntry>& entries) {
  if (entries.empty()) return;
  std::string buf;
  std::vector<uint64_t> pos;
  for (const auto& e : entries) {
    std::string body = e.SerializeAsString();
    char hdr[8];
    put_u32(hdr, uint32_t(body.size()));
    put_u32(hdr + 4, crc32(body.data(), body.size()));
    pos.push_back(file_size_ + buf.size());
    buf.append(hdr, 8);
    buf += body;
  }
  size_t done = 0;
  while (done < buf.size()) {
    ssize_t n = ::pwrite(fd_, buf.data() + done, buf.size() - done, off_t(file_size_ + done));
    if (n < 0) {
      if (errno == EINTR) continue;
      throw std::runtime_error(std::string("raft-log write: ") + std::strerror(errno));
    }
    done += size_t(n);
  }
  ::fsync(fd_);
  file_size_ += buf.size();
  for (size_t i = 0; i < entries.size(); i++) {
    entries_.push_back(entries[i]);
    positions_.push_back(pos[i]);
  }
}

void RaftStorage::truncate_from(int64_t index) {
  if (index > last_index()) return;
  if (index < 1) index = 1;
  uint64_t pos = positions_[size_t(index - 1)];
  if (::ftruncate(fd_, off_t(pos)) != 0) throw std::runtime_error("ftruncate raft-log");
  ::fsync(fd_);
  file_size_ = pos;
  entries_.resize(size_t(index - 1));
  positions_.resize(size_t(index - 1));
}

}  // namespace elog
