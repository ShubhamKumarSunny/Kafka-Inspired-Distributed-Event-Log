#include "storage/log.h"

#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>

#include <algorithm>
#include <cerrno>
#include <cinttypes>
#include <cstdio>
#include <cstring>
#include <stdexcept>
#include <tuple>

#include "common/fileutil.h"
#include "common/util.h"
#include "storage/record.h"

namespace elog {
namespace {

std::string pread_all(int fd, uint64_t pos, size_t len) {
  std::string buf(len, '\0');
  size_t got = 0;
  while (got < len) {
    ssize_t n = ::pread(fd, &buf[got], len - got, static_cast<off_t>(pos + got));
    if (n < 0) {
      if (errno == EINTR) continue;
      throw std::runtime_error(std::string("pread: ") + std::strerror(errno));
    }
    if (n == 0) break;
    got += static_cast<size_t>(n);
  }
  buf.resize(got);
  return buf;
}

void pwrite_all(int fd, const char* p, size_t n, uint64_t pos) {
  size_t done = 0;
  while (done < n) {
    ssize_t w = ::pwrite(fd, p + done, n - done, static_cast<off_t>(pos + done));
    if (w < 0) {
      if (errno == EINTR) continue;
      throw std::runtime_error(std::string("pwrite: ") + std::strerror(errno));
    }
    done += static_cast<size_t>(w);
  }
}

bool parse_base(const std::string& name, int64_t* base) {
  if (name.size() != 24 || name.compare(20, 4, ".log") != 0) return false;
  for (int i = 0; i < 20; i++) {
    if (name[i] < '0' || name[i] > '9') return false;
  }
  *base = std::strtoll(name.substr(0, 20).c_str(), nullptr, 10);
  return true;
}

}  // namespace

Log::Log(std::string dir, LogConfig cfg)
    : dir_(std::move(dir)), cfg_(cfg), epochs_(dir_ + "/leader-epoch-checkpoint") {
  make_dirs(dir_);
  if (cfg_.segment_bytes > (1ll << 30)) cfg_.segment_bytes = 1ll << 30;  // u32 positions
  std::vector<int64_t> bases;
  for (const auto& name : list_dir(dir_)) {
    int64_t b;
    if (parse_base(name, &b)) bases.push_back(b);
  }
  std::sort(bases.begin(), bases.end());
  if (bases.empty()) {
    segments_.push_back(open_segment(0, true));
  } else {
    for (size_t i = 0; i < bases.size(); i++) {
      auto seg = open_segment(bases[i], false);
      if (i + 1 < bases.size()) {
        load_sealed(seg.get(), bases[i + 1]);
      } else {
        scan_and_repair(seg.get());
      }
      segments_.push_back(std::move(seg));
    }
  }
  next_offset_ = segments_.back()->end;
  epochs_.truncate_from_end(next_offset_);
  load_producer_state();
}

std::string Log::producer_snapshot_path() const { return dir_ + "/producer-snapshot"; }

void Log::load_producer_state() {
  std::string text;
  int64_t upto = -1;
  ProducerState snap;
  if (read_file(producer_snapshot_path(), &text) && ProducerState::decode(text, &upto, &snap) &&
      upto >= start_offset() && upto <= next_offset_) {
    producers_ = snap;
    snapshot_ = snap;
    snapshot_offset_ = upto;
    scan_producers(upto);
  } else {
    // Unusable (e.g. recovery cut the log below it): delete it, or a later
    // restart could trust it once new records pass its offset again.
    if (!text.empty()) ::unlink(producer_snapshot_path().c_str());
    producers_.clear();
    snapshot_offset_ = -1;
    scan_producers(start_offset());
  }
}

void Log::scan_producers(int64_t from) {
  int64_t off = from;
  while (off < next_offset_) {
    std::string buf = read(off, next_offset_, 1 << 20);
    if (buf.empty()) break;
    RecordIterator it(buf, false);
    RecordView rv;
    while (it.next(&rv)) {
      if (rv.producer_id > 0) producers_.apply(rv.producer_id, rv.sequence, rv.offset);
      off = rv.offset + 1;
    }
  }
}

Log::~Log() {
  for (auto& s : segments_) {
    if (s->log_fd >= 0) ::close(s->log_fd);
    if (s->idx_fd >= 0) ::close(s->idx_fd);
  }
}

std::string Log::seg_path(int64_t base, const char* ext) const {
  char name[40];
  std::snprintf(name, sizeof(name), "%020" PRId64 "%s", base, ext);
  return dir_ + "/" + name;
}

std::unique_ptr<Log::Segment> Log::open_segment(int64_t base, bool create) {
  auto s = std::make_unique<Segment>();
  s->base = base;
  s->end = base;
  std::string lp = seg_path(base, ".log"), ip = seg_path(base, ".index");
  s->log_fd = ::open(lp.c_str(), O_RDWR | O_CREAT, 0644);
  s->idx_fd = ::open(ip.c_str(), O_RDWR | O_CREAT, 0644);
  if (s->log_fd < 0 || s->idx_fd < 0) {
    throw std::runtime_error("open segment " + lp + ": " + std::strerror(errno));
  }
  struct stat st;
  ::fstat(s->log_fd, &st);
  s->size = static_cast<uint32_t>(st.st_size);
  if (create) fsync_dir(dir_);
  return s;
}

void Log::load_sealed(Segment* s, int64_t next_base) {
  s->end = next_base;
  struct stat st;
  ::fstat(s->idx_fd, &st);
  std::string raw = pread_all(s->idx_fd, 0, static_cast<size_t>(st.st_size));
  bool ok = (raw.size() % 8 == 0) && (s->size == 0 || !raw.empty());
  uint32_t prev_rel = 0, prev_pos = 0;
  for (size_t i = 0; ok && i + 8 <= raw.size(); i += 8) {
    IndexEntry e{get_u32(raw.data() + i), get_u32(raw.data() + i + 4)};
    if (e.position >= s->size || e.rel_offset >= uint64_t(next_base - s->base) ||
        (i > 0 && (e.rel_offset <= prev_rel || e.position <= prev_pos))) {
      ok = false;
      break;
    }
    prev_rel = e.rel_offset;
    prev_pos = e.position;
    s->index.push_back(e);
  }
  if (!ok) {
    ELOG(WARN) << "rebuilding index of " << seg_path(s->base, ".log");
    s->index.clear();
    scan_and_repair(s);
    if (s->end != next_base) {
      ELOG(ERROR) << "segment " << s->base << " ends at " << s->end << " but next segment starts at "
                  << next_base;
    }
    s->end = next_base;
  }
}

void Log::scan_and_repair(Segment* s) {
  std::string data = pread_all(s->log_fd, 0, s->size);
  s->index.clear();
  s->bytes_since_index = 0;
  int64_t expected = s->base;
  size_t pos = 0;
  RecordView rv;
  while (pos < data.size()) {
    DecodeResult r = decode_record(data.data() + pos, data.size() - pos, &rv, true);
    if (r != DecodeResult::kOk || rv.offset != expected) break;
    if (s->index.empty() || s->bytes_since_index >= uint32_t(cfg_.index_interval_bytes)) {
      s->index.push_back({uint32_t(rv.offset - s->base), uint32_t(pos)});
      s->bytes_since_index = 0;
    }
    s->bytes_since_index += uint32_t(rv.size);
    pos += rv.size;
    expected++;
  }
  if (pos < data.size()) {
    ELOG(WARN) << "truncating corrupt/torn tail of " << seg_path(s->base, ".log") << " at byte "
               << pos << " (file has " << data.size() << " bytes)";
    if (::ftruncate(s->log_fd, static_cast<off_t>(pos)) != 0) {
      throw std::runtime_error(std::string("ftruncate: ") + std::strerror(errno));
    }
    ::fsync(s->log_fd);
  }
  s->size = uint32_t(pos);
  s->end = expected;
  rewrite_index(s);
}

void Log::rewrite_index(Segment* s) {
  std::string raw(s->index.size() * 8, '\0');
  for (size_t i = 0; i < s->index.size(); i++) {
    put_u32(&raw[i * 8], s->index[i].rel_offset);
    put_u32(&raw[i * 8 + 4], s->index[i].position);
  }
  if (::ftruncate(s->idx_fd, 0) != 0) {
    throw std::runtime_error(std::string("ftruncate index: ") + std::strerror(errno));
  }
  pwrite_all(s->idx_fd, raw.data(), raw.size(), 0);
}

void Log::roll(int64_t base) {
  Segment* old = segments_.back().get();
  ::fsync(old->log_fd);
  ::fsync(old->idx_fd);
  segments_.push_back(open_segment(base, true));
}

int64_t Log::start_offset() const { return segments_.front()->base; }

int64_t Log::size_bytes() const {
  int64_t total = 0;
  for (const auto& s : segments_) total += s->size;
  return total;
}

int64_t Log::append(const std::vector<RecordInput>& records, int32_t epoch, int64_t timestamp_ms,
                    int64_t producer_id, int32_t base_sequence) {
  int64_t base = next_offset_;
  if (records.empty()) return base;
  if (epoch > epochs_.latest_epoch()) epochs_.assign(epoch, base);
  std::string buf;
  size_t total = 0;
  for (const auto& r : records) total += kRecordOverhead + r.key.size() + r.value.size();
  buf.reserve(total);
  std::vector<std::pair<int64_t, uint32_t>> positions;
  positions.reserve(records.size());
  for (size_t i = 0; i < records.size(); i++) {
    positions.emplace_back(base + int64_t(i), uint32_t(buf.size()));
    const auto& r = records[i];
    int32_t seq = producer_id > 0 ? base_sequence + int32_t(i) : -1;
    encode_record(&buf, base + int64_t(i), epoch, r.timestamp_ms ? r.timestamp_ms : timestamp_ms,
                  r.key, r.value, producer_id > 0 ? producer_id : -1, seq);
  }
  write_active(buf, positions);
  if (producer_id > 0) {
    for (size_t i = 0; i < records.size(); i++)
      producers_.apply(producer_id, base_sequence + int32_t(i), base + int64_t(i));
  }
  return base;
}

bool Log::append_raw(std::string_view bytes, std::string* error) {
  std::vector<std::pair<int64_t, uint32_t>> positions;
  std::vector<std::pair<int32_t, int64_t>> new_epochs;
  std::vector<std::tuple<int64_t, int32_t, int64_t>> produced;  // (producer, sequence, offset)
  int32_t last_epoch = epochs_.latest_epoch();
  int64_t expected = next_offset_;
  RecordIterator it(bytes, true);
  RecordView rv;
  size_t pos = 0;
  while (it.next(&rv)) {
    if (rv.offset != expected) {
      *error = "non-contiguous offset " + std::to_string(rv.offset) + ", expected " +
               std::to_string(expected);
      return false;
    }
    if (rv.epoch < last_epoch) {
      *error = "record epoch " + std::to_string(rv.epoch) + " older than " + std::to_string(last_epoch);
      return false;
    }
    if (rv.epoch > last_epoch) {
      new_epochs.emplace_back(rv.epoch, rv.offset);
      last_epoch = rv.epoch;
    }
    positions.emplace_back(rv.offset, uint32_t(pos));
    if (rv.producer_id > 0) produced.emplace_back(rv.producer_id, rv.sequence, rv.offset);
    pos = it.position();
    expected++;
  }
  if (it.corrupt()) {
    *error = "corrupt record at byte " + std::to_string(pos);
    return false;
  }
  if (positions.empty()) return true;
  for (const auto& e : new_epochs) epochs_.assign(e.first, e.second);
  write_active(std::string(bytes), positions);
  for (const auto& [pid, seq, off] : produced) producers_.apply(pid, seq, off);
  return true;
}

void Log::write_active(const std::string& buf,
                       const std::vector<std::pair<int64_t, uint32_t>>& positions) {
  Segment* s = segments_.back().get();
  if (s->size > 0 && int64_t(s->size) + int64_t(buf.size()) > cfg_.segment_bytes) {
    roll(positions.front().first);
    s = segments_.back().get();
  }
  pwrite_all(s->log_fd, buf.data(), buf.size(), s->size);
  size_t first_new = s->index.size();
  for (size_t i = 0; i < positions.size(); i++) {
    uint32_t rel_pos = positions[i].second;
    uint32_t rec_size = uint32_t((i + 1 < positions.size() ? positions[i + 1].second : buf.size()) - rel_pos);
    if (s->index.empty() || s->bytes_since_index >= uint32_t(cfg_.index_interval_bytes)) {
      s->index.push_back({uint32_t(positions[i].first - s->base), s->size + rel_pos});
      s->bytes_since_index = 0;
    }
    s->bytes_since_index += rec_size;
  }
  if (s->index.size() > first_new) {
    std::string raw((s->index.size() - first_new) * 8, '\0');
    for (size_t i = first_new; i < s->index.size(); i++) {
      put_u32(&raw[(i - first_new) * 8], s->index[i].rel_offset);
      put_u32(&raw[(i - first_new) * 8 + 4], s->index[i].position);
    }
    pwrite_all(s->idx_fd, raw.data(), raw.size(), uint64_t(first_new) * 8);
  }
  s->size += uint32_t(buf.size());
  s->end = positions.back().first + 1;
  next_offset_ = s->end;
  if (cfg_.fsync_each_append) ::fsync(s->log_fd);
}

const Log::Segment* Log::segment_for(int64_t offset) const {
  auto it = std::upper_bound(segments_.begin(), segments_.end(), offset,
                             [](int64_t o, const std::unique_ptr<Segment>& s) { return o < s->base; });
  if (it == segments_.begin()) return nullptr;
  const Segment* s = (it - 1)->get();
  return offset < s->end ? s : nullptr;
}

uint32_t Log::find_position(const Segment& s, int64_t offset) const {
  if (offset >= s.end) return s.size;
  uint32_t rel = uint32_t(offset - s.base);
  uint32_t pos = 0;
  for (const auto& e : s.index) {  // linear is fine: only used by truncate_to
    if (e.rel_offset > rel) break;
    pos = e.position;
  }
  size_t chunk = 1 << 20;
  while (pos < s.size) {
    std::string buf = pread_all(s.log_fd, pos, std::min<size_t>(chunk, s.size - pos));
    size_t i = 0;
    RecordView rv;
    while (i < buf.size()) {
      DecodeResult r = decode_record(buf.data() + i, buf.size() - i, &rv, false);
      if (r == DecodeResult::kIncomplete) break;
      if (r == DecodeResult::kCorrupt) return pos + uint32_t(i);
      if (rv.offset >= offset) return pos + uint32_t(i);
      i += rv.size;
    }
    if (i == 0) chunk = std::max(chunk * 2, rv.size);  // single huge record
    pos += uint32_t(i);
  }
  return s.size;
}

std::string Log::read(int64_t offset, int64_t max_offset, size_t max_bytes) const {
  if (offset >= next_offset_ || offset >= max_offset) return "";
  const Segment* s = segment_for(offset);
  if (!s) return "";
  // Sparse index: last entry at or before the target.
  uint32_t rel = uint32_t(offset - s->base);
  auto it = std::upper_bound(s->index.begin(), s->index.end(), rel,
                             [](uint32_t r, const IndexEntry& e) { return r < e.rel_offset; });
  uint32_t pos = (it == s->index.begin()) ? 0 : (it - 1)->position;

  size_t want = max_bytes + size_t(cfg_.index_interval_bytes) + 4096;
  std::string buf;
  bool started = false;
  size_t start_i = 0, end_i = 0;
  while (pos < s->size) {
    buf = pread_all(s->log_fd, pos, std::min<size_t>(want, s->size - pos));
    size_t i = 0;
    bool incomplete = false;
    RecordView rv;
    bool stop = false;
    while (i < buf.size()) {
      DecodeResult r = decode_record(buf.data() + i, buf.size() - i, &rv, false);
      if (r == DecodeResult::kIncomplete) {
        incomplete = true;
        break;
      }
      if (r == DecodeResult::kCorrupt || rv.offset >= max_offset) {
        stop = true;
        break;
      }
      if (rv.offset >= offset) {
        if (!started) {
          started = true;
          start_i = i;
        } else if (i + rv.size - start_i > max_bytes) {
          stop = true;
          break;
        }
      }
      i += rv.size;
      if (started) end_i = i;
    }
    if (started || stop) break;
    // Target not reached yet: continue after the records scanned so far.
    if (incomplete) {
      if (rv.size > 0 && pos + i + rv.size > s->size) break;  // torn record
      want = std::max(want, rv.size);
    }
    pos += uint32_t(i);
  }
  if (!started) return "";
  return buf.substr(start_i, end_i - start_i);
}

void Log::truncate_to(int64_t offset) {
  if (offset >= next_offset_) {
    epochs_.truncate_from_end(offset);
    return;
  }
  if (offset < start_offset()) offset = start_offset();
  while (segments_.size() > 1 && segments_.back()->base >= offset) {
    Segment* s = segments_.back().get();
    ::close(s->log_fd);
    ::close(s->idx_fd);
    ::unlink(seg_path(s->base, ".log").c_str());
    ::unlink(seg_path(s->base, ".index").c_str());
    segments_.pop_back();
  }
  Segment* s = segments_.back().get();
  uint32_t pos = find_position(*s, offset);
  if (::ftruncate(s->log_fd, static_cast<off_t>(pos)) != 0) {
    throw std::runtime_error(std::string("ftruncate: ") + std::strerror(errno));
  }
  s->size = pos;
  s->end = std::min(s->end, offset);
  while (!s->index.empty() && s->index.back().rel_offset >= uint32_t(offset - s->base)) {
    s->index.pop_back();
  }
  if (::ftruncate(s->idx_fd, static_cast<off_t>(s->index.size() * 8)) != 0) {
    throw std::runtime_error(std::string("ftruncate index: ") + std::strerror(errno));
  }
  s->bytes_since_index = s->index.empty() ? 0 : pos - s->index.back().position;
  next_offset_ = s->end;
  ::fsync(s->log_fd);
  fsync_dir(dir_);
  epochs_.truncate_from_end(next_offset_);
  // Rebuild the producer state without the removed records: from the
  // snapshot if it is still below the new end, otherwise from scratch (the
  // snapshot then describes records that no longer exist and must go).
  if (snapshot_offset_ >= 0 && snapshot_offset_ <= next_offset_) {
    producers_ = snapshot_;
    scan_producers(snapshot_offset_);
  } else {
    if (snapshot_offset_ >= 0) ::unlink(producer_snapshot_path().c_str());
    snapshot_offset_ = -1;
    producers_.clear();
    scan_producers(start_offset());
  }
}

void Log::flush() {
  Segment* s = segments_.back().get();
  ::fsync(s->log_fd);
  ::fsync(s->idx_fd);
  // Every record below next_offset_ is now durable, so a snapshot at
  // next_offset_ never refers to records a crash could lose.
  if (producers_.size() > 0 && snapshot_offset_ != next_offset_) {
    write_file_atomic(producer_snapshot_path(), producers_.encode(next_offset_));
    snapshot_ = producers_;
    snapshot_offset_ = next_offset_;
  }
}

}  // namespace elog
