#include "storage/producer_state.h"

#include <map>
#include <sstream>

namespace elog {

void ProducerState::apply(int64_t producer_id, int32_t sequence, int64_t offset) {
  auto [it, inserted] = runs_.try_emplace(producer_id);
  Run& r = it->second;
  if (!inserted && sequence == r.last_seq + 1 && offset == r.last_offset + 1) {
    r.last_seq = sequence;
    r.last_offset = offset;
    return;
  }
  r = Run{sequence, sequence, offset, offset};
}

ProducerState::Verdict ProducerState::check(int64_t producer_id, int32_t base_sequence, int32_t count,
                                            int64_t* dup_base, int32_t* dup_count) const {
  *dup_base = -1;
  *dup_count = 0;
  auto it = runs_.find(producer_id);
  if (it == runs_.end() || base_sequence > it->second.last_seq) return Verdict::kNew;
  const Run& r = it->second;
  int64_t last_sequence = int64_t(base_sequence) + count - 1;
  if (base_sequence < r.first_seq) {
    // Older than the newest run: fully a duplicate, or not a batch we know.
    if (last_sequence > r.last_seq) return Verdict::kOutOfOrder;
    *dup_count = count;
    return Verdict::kDuplicate;
  }
  *dup_base = r.first_offset + (base_sequence - r.first_seq);
  if (last_sequence <= r.last_seq) {
    *dup_count = count;
    return Verdict::kDuplicate;
  }
  *dup_count = r.last_seq - base_sequence + 1;
  return Verdict::kPartial;
}

bool ProducerState::operator==(const ProducerState& o) const {
  if (runs_.size() != o.runs_.size()) return false;
  for (const auto& [pid, r] : runs_) {
    auto it = o.runs_.find(pid);
    if (it == o.runs_.end()) return false;
    const Run& q = it->second;
    if (r.first_seq != q.first_seq || r.last_seq != q.last_seq || r.first_offset != q.first_offset ||
        r.last_offset != q.last_offset)
      return false;
  }
  return true;
}

std::string ProducerState::encode(int64_t upto) const {
  std::ostringstream ss;
  ss << "elog-producer-state 1 " << upto << " " << runs_.size() << "\n";
  std::map<int64_t, Run> sorted(runs_.begin(), runs_.end());
  for (const auto& [pid, r] : sorted)
    ss << pid << " " << r.first_seq << " " << r.last_seq << " " << r.first_offset << " " << r.last_offset << "\n";
  return ss.str();
}

bool ProducerState::decode(const std::string& text, int64_t* upto, ProducerState* out) {
  std::istringstream ss(text);
  std::string magic;
  int version = 0;
  size_t n = 0;
  if (!(ss >> magic >> version >> *upto >> n) || magic != "elog-producer-state" || version != 1) return false;
  out->clear();
  for (size_t i = 0; i < n; i++) {
    int64_t pid;
    Run r;
    if (!(ss >> pid >> r.first_seq >> r.last_seq >> r.first_offset >> r.last_offset)) return false;
    out->runs_[pid] = r;
  }
  return true;
}

}  // namespace elog
