#include "storage/epoch_cache.h"

#include <cstdlib>
#include <sstream>

#include "common/fileutil.h"

namespace elog {

EpochCache::EpochCache(std::string path) : path_(std::move(path)) {
  std::string data;
  if (!read_file(path_, &data)) return;
  std::istringstream in(data);
  int32_t e;
  int64_t s;
  while (in >> e >> s) entries_.emplace_back(e, s);
}

void EpochCache::assign(int32_t epoch, int64_t start_offset) {
  if (!entries_.empty() && epoch <= entries_.back().first) return;
  while (!entries_.empty() && entries_.back().second >= start_offset) entries_.pop_back();
  entries_.emplace_back(epoch, start_offset);
  persist();
}

std::pair<int32_t, int64_t> EpochCache::end_offset_for(int32_t epoch, int64_t log_end) const {
  if (entries_.empty()) return {-1, log_end};
  for (size_t i = entries_.size(); i-- > 0;) {
    if (entries_[i].first <= epoch) {
      int64_t end = (i + 1 < entries_.size()) ? entries_[i + 1].second : log_end;
      return {entries_[i].first, end};
    }
  }
  return {-1, entries_.front().second};
}

int64_t EpochCache::start_offset_of(int32_t epoch) const {
  for (const auto& e : entries_) {
    if (e.first == epoch) return e.second;
  }
  return -1;
}

void EpochCache::truncate_from_end(int64_t end_offset) {
  bool changed = false;
  // An entry starting exactly at end_offset has no records left; this also
  // drops an epoch this replica assigned as leader but never wrote to.
  while (!entries_.empty() && entries_.back().second >= end_offset) {
    entries_.pop_back();
    changed = true;
  }
  if (changed) persist();
}

std::string EpochCache::to_string() const {
  std::ostringstream out;
  for (size_t i = 0; i < entries_.size(); i++) {
    if (i) out << " ";
    out << "e" << entries_[i].first << "@" << entries_[i].second;
  }
  return out.str();
}

void EpochCache::persist() {
  std::ostringstream out;
  for (const auto& e : entries_) out << e.first << " " << e.second << "\n";
  write_file_atomic(path_, out.str());
}

}  // namespace elog
