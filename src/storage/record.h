// On-disk (and on-wire, for fetches) record encoding. All integers little-endian.
//
//   u32 length      bytes that follow this field
//   u32 crc         CRC-32 of every byte after this field
//   i64 offset
//   i32 leader_epoch
//   i64 timestamp_ms
//   i64 producer_id  -1 for records from a non-idempotent producer
//   i32 sequence     producer's per-partition sequence number (-1 if none)
//   i32 key_length  followed by key bytes
//   i32 value_length followed by value bytes
#pragma once

#include <cstddef>
#include <cstdint>
#include <string>
#include <string_view>

namespace elog {

constexpr size_t kRecordOverhead = 4 + 4 + 8 + 4 + 8 + 8 + 4 + 4 + 4;  // 48 bytes
constexpr uint32_t kMaxRecordSize = 16u << 20;

struct RecordView {
  int64_t offset = 0;
  int32_t epoch = 0;
  int64_t timestamp_ms = 0;
  int64_t producer_id = -1;
  int32_t sequence = -1;
  std::string_view key;
  std::string_view value;
  size_t size = 0;  // total encoded bytes, including the length field
};

void encode_record(std::string* out, int64_t offset, int32_t epoch, int64_t timestamp_ms,
                   std::string_view key, std::string_view value, int64_t producer_id = -1,
                   int32_t sequence = -1);

enum class DecodeResult { kOk, kIncomplete, kCorrupt };

// Decodes the record starting at data[0]. kIncomplete means more bytes are
// needed (rec->size holds the full size when the length field was readable).
DecodeResult decode_record(const char* data, size_t n, RecordView* rec, bool verify_crc = true);

// Little-endian helpers.
inline void put_u32(char* p, uint32_t v) {
  for (int i = 0; i < 4; i++) p[i] = static_cast<char>((v >> (8 * i)) & 0xff);
}
inline void put_u64(char* p, uint64_t v) {
  for (int i = 0; i < 8; i++) p[i] = static_cast<char>((v >> (8 * i)) & 0xff);
}
inline uint32_t get_u32(const char* p) {
  const auto* u = reinterpret_cast<const unsigned char*>(p);
  return uint32_t(u[0]) | (uint32_t(u[1]) << 8) | (uint32_t(u[2]) << 16) | (uint32_t(u[3]) << 24);
}
inline uint64_t get_u64(const char* p) {
  return uint64_t(get_u32(p)) | (uint64_t(get_u32(p + 4)) << 32);
}

// Iterates over a buffer of concatenated encoded records.
class RecordIterator {
 public:
  RecordIterator(std::string_view buf, bool verify_crc = true) : buf_(buf), verify_(verify_crc) {}
  // Returns false at the end of the buffer or on a corrupt/partial record
  // (check corrupt() to tell them apart).
  bool next(RecordView* rec);
  bool corrupt() const { return corrupt_; }
  size_t position() const { return pos_; }

 private:
  std::string_view buf_;
  bool verify_;
  size_t pos_ = 0;
  bool corrupt_ = false;
};

}  // namespace elog
