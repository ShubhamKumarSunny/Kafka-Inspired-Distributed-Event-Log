#include "raft/raft_storage.h"

#include <fcntl.h>
#include <unistd.h>

#include <cerrno>
#include <cstdio>
#include <cstring>
#include <sstream>
#include <stdexcept>

#include "common/crc32.h"
#include "common/fileutil.h"
#include "common/util.h"
#include "storage/record.h"

namespace elog {

namespace {

// CRC-framed entry: u32 length | u32 crc | LogEntry bytes.
void frame(std::string* buf, const pb::LogEntry& e) {
  std::string body = e.SerializeAsString();
  char hdr[8];
  put_u32(hdr, uint32_t(body.size()));
  put_u32(hdr + 4, crc32(body.data(), body.size()));
  buf->append(hdr, 8);
  *buf += body;
}

void write_all(int fd, const std::string& buf, uint64_t at) {
  size_t done = 0;
  while (done < buf.size()) {
    ssize_t n = ::pwrite(fd, buf.data() + done, buf.size() - done, off_t(at + done));
    if (n < 0) {
      if (errno == EINTR) continue;
      throw std::runtime_error(std::string("raft-log write: ") + std::strerror(errno));
    }
    done += size_t(n);
  }
}

}  // namespace

RaftStorage::RaftStorage(std::string dir) : dir_(std::move(dir)) {
  make_dirs(dir_);
  std::string meta;
  if (read_file(dir_ + "/raft-meta", &meta)) {
    std::istringstream in(meta);
    in >> term_ >> voted_for_;
  }
  // raft-snapshot: u32 crc | i64 index | i64 term | data
  std::string snap;
  if (read_file(dir_ + "/raft-snapshot", &snap)) {
    if (snap.size() < 20 || get_u32(snap.data()) != crc32(snap.data() + 4, snap.size() - 4)) {
      throw std::runtime_error("raft-snapshot in " + dir_ + " is corrupt");
    }
    snap_index_ = int64_t(get_u64(snap.data() + 4));
    snap_term_ = int64_t(get_u64(snap.data() + 12));
    snap_data_ = snap.substr(20);
  }
  open_log();
}

RaftStorage::~RaftStorage() {
  if (fd_ >= 0) ::close(fd_);
}

void RaftStorage::open_log() {
  std::string path = dir_ + "/raft-log";
  fd_ = ::open(path.c_str(), O_RDWR | O_CREAT, 0644);
  if (fd_ < 0) throw std::runtime_error("open " + path + ": " + std::strerror(errno));
  std::string data;
  read_file(path, &data);
  size_t pos = 0;
  int64_t expected = -1;
  while (pos + 8 <= data.size()) {
    uint32_t len = get_u32(data.data() + pos);
    uint32_t crc = get_u32(data.data() + pos + 4);
    if (pos + 8 + len > data.size() || crc32(data.data() + pos + 8, len) != crc) break;
    pb::LogEntry e;
    if (!e.ParseFromArray(data.data() + pos + 8, int(len))) break;
    if (expected < 0) expected = e.index() > 0 ? e.index() : 1;
    if (e.index() == 0) e.set_index(expected);  // written before entries carried their index
    if (e.index() != expected) break;
    positions_.push_back(pos);
    entries_.push_back(std::move(e));
    pos += 8 + len;
    expected++;
  }
  if (pos != data.size()) {
    ELOG(WARN) << "raft log: dropping torn tail at byte " << pos << " of " << data.size();
    if (::ftruncate(fd_, off_t(pos)) != 0) throw std::runtime_error("ftruncate raft-log");
    ::fsync(fd_);
  }
  file_size_ = pos;
  first_index_ = entries_.empty() ? snap_index_ + 1 : entries_.front().index();
  if (first_index_ > snap_index_ + 1) {
    throw std::runtime_error("raft log in " + dir_ + " starts at " + std::to_string(first_index_) +
                             " but the snapshot ends at " + std::to_string(snap_index_));
  }
  if (last_index() < snap_index_) {
    // Crashed after writing a newer snapshot but before rewriting the log.
    entries_.clear();
    first_index_ = snap_index_ + 1;
    rewrite_log();
  }
}

int64_t RaftStorage::term_at(int64_t index) const {
  if (index == 0 || index > last_index()) return 0;
  if (index >= first_index_) return entries_[size_t(index - first_index_)].term();
  if (index == snap_index_) return snap_term_;
  return -1;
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
  std::vector<pb::LogEntry> indexed = entries;
  for (size_t i = 0; i < indexed.size(); i++) {
    indexed[i].set_index(last_index() + 1 + int64_t(i));
    pos.push_back(file_size_ + buf.size());
    frame(&buf, indexed[i]);
  }
  write_all(fd_, buf, file_size_);
  ::fsync(fd_);
  file_size_ += buf.size();
  for (size_t i = 0; i < indexed.size(); i++) {
    entries_.push_back(std::move(indexed[i]));
    positions_.push_back(pos[i]);
  }
}

void RaftStorage::truncate_from(int64_t index) {
  if (index > last_index()) return;
  if (index <= snap_index_) throw std::logic_error("raft: truncating into the snapshot");
  if (index < first_index_) index = first_index_;
  size_t keep = size_t(index - first_index_);
  uint64_t pos = positions_[keep];
  if (::ftruncate(fd_, off_t(pos)) != 0) throw std::runtime_error("ftruncate raft-log");
  ::fsync(fd_);
  file_size_ = pos;
  entries_.resize(keep);
  positions_.resize(keep);
}

void RaftStorage::save_snapshot(int64_t index, int64_t term, std::string data) {
  std::string buf(20, '\0');
  put_u64(&buf[4], uint64_t(index));
  put_u64(&buf[12], uint64_t(term));
  buf += data;
  put_u32(&buf[0], crc32(buf.data() + 4, buf.size() - 4));
  write_file_atomic(dir_ + "/raft-snapshot", buf);
  snap_index_ = index;
  snap_term_ = term;
  snap_data_ = std::move(data);
}

void RaftStorage::compact(int64_t index, int64_t term, std::string data, int64_t keep) {
  if (index <= snap_index_ || index > last_index()) return;
  save_snapshot(index, term, std::move(data));
  int64_t new_first = std::max(first_index_, index - std::max<int64_t>(keep, 0) + 1);
  if (new_first > first_index_) {
    entries_.erase(entries_.begin(), entries_.begin() + (new_first - first_index_));
    first_index_ = new_first;
    rewrite_log();
  }
}

void RaftStorage::install_snapshot(int64_t index, int64_t term, std::string data) {
  bool keep_suffix = has_entry(index) && entry(index).term() == term;
  save_snapshot(index, term, std::move(data));
  if (keep_suffix) {
    entries_.erase(entries_.begin(), entries_.begin() + (index + 1 - first_index_));
  } else {
    entries_.clear();
  }
  first_index_ = index + 1;
  rewrite_log();
}

void RaftStorage::rewrite_log() {
  std::string buf;
  std::vector<uint64_t> pos;
  for (const auto& e : entries_) {
    pos.push_back(buf.size());
    frame(&buf, e);
  }
  std::string path = dir_ + "/raft-log", tmp = path + ".tmp";
  int fd = ::open(tmp.c_str(), O_RDWR | O_CREAT | O_TRUNC, 0644);
  if (fd < 0) throw std::runtime_error("open " + tmp + ": " + std::strerror(errno));
  write_all(fd, buf, 0);
  ::fsync(fd);
  if (std::rename(tmp.c_str(), path.c_str()) != 0) {
    ::close(fd);
    throw std::runtime_error("rename " + tmp + ": " + std::strerror(errno));
  }
  fsync_dir(dir_);
  if (fd_ >= 0) ::close(fd_);
  fd_ = fd;
  positions_ = std::move(pos);
  file_size_ = buf.size();
}

}  // namespace elog
