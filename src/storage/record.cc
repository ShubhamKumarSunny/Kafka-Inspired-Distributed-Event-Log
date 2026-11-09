#include "storage/record.h"

#include <cstring>

#include "common/crc32.h"

namespace elog {

void encode_record(std::string* out, int64_t offset, int32_t epoch, int64_t timestamp_ms,
                   std::string_view key, std::string_view value, int64_t producer_id, int32_t sequence) {
  size_t total = kRecordOverhead + key.size() + value.size();
  size_t start = out->size();
  out->resize(start + total);
  char* p = &(*out)[start];
  put_u32(p, static_cast<uint32_t>(total - 4));
  // p + 4: crc, filled below
  put_u64(p + 8, static_cast<uint64_t>(offset));
  put_u32(p + 16, static_cast<uint32_t>(epoch));
  put_u64(p + 20, static_cast<uint64_t>(timestamp_ms));
  put_u64(p + 28, static_cast<uint64_t>(producer_id));
  put_u32(p + 36, static_cast<uint32_t>(sequence));
  put_u32(p + 40, static_cast<uint32_t>(key.size()));
  char* q = p + 44;
  if (!key.empty()) std::memcpy(q, key.data(), key.size());
  q += key.size();
  put_u32(q, static_cast<uint32_t>(value.size()));
  q += 4;
  if (!value.empty()) std::memcpy(q, value.data(), value.size());
  put_u32(p + 4, crc32(p + 8, total - 8));
}

DecodeResult decode_record(const char* data, size_t n, RecordView* rec, bool verify_crc) {
  if (n < 4) return DecodeResult::kIncomplete;
  uint32_t len = get_u32(data);
  if (len < kRecordOverhead - 4 || len > kMaxRecordSize) return DecodeResult::kCorrupt;
  rec->size = size_t(len) + 4;
  if (n < rec->size) return DecodeResult::kIncomplete;
  if (verify_crc && get_u32(data + 4) != crc32(data + 8, rec->size - 8)) {
    return DecodeResult::kCorrupt;
  }
  rec->offset = static_cast<int64_t>(get_u64(data + 8));
  rec->epoch = static_cast<int32_t>(get_u32(data + 16));
  rec->timestamp_ms = static_cast<int64_t>(get_u64(data + 20));
  rec->producer_id = static_cast<int64_t>(get_u64(data + 28));
  rec->sequence = static_cast<int32_t>(get_u32(data + 36));
  uint32_t klen = get_u32(data + 40);
  if (size_t(klen) + kRecordOverhead > rec->size) return DecodeResult::kCorrupt;
  rec->key = std::string_view(data + 44, klen);
  const char* q = data + 44 + klen;
  uint32_t vlen = get_u32(q);
  if (size_t(klen) + size_t(vlen) + kRecordOverhead != rec->size) return DecodeResult::kCorrupt;
  rec->value = std::string_view(q + 4, vlen);
  return DecodeResult::kOk;
}

bool RecordIterator::next(RecordView* rec) {
  if (pos_ >= buf_.size()) return false;
  DecodeResult r = decode_record(buf_.data() + pos_, buf_.size() - pos_, rec, verify_);
  if (r != DecodeResult::kOk) {
    corrupt_ = true;
    return false;
  }
  pos_ += rec->size;
  return true;
}

}  // namespace elog
