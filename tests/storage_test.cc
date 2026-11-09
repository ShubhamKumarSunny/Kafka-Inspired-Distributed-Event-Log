#include <fcntl.h>
#include <unistd.h>

#include <string>
#include <vector>

#include "common/crc32.h"
#include "common/fileutil.h"
#include "storage/log.h"
#include "storage/record.h"
#include "test_util.h"

namespace elog {
namespace {

struct Rec {
  int64_t offset;
  int32_t epoch;
  int64_t timestamp_ms;
  std::string key, value;
};

std::vector<Rec> decode_all(const std::string& buf) {
  std::vector<Rec> out;
  RecordIterator it(buf);
  RecordView rv;
  while (it.next(&rv)) {
    out.push_back({rv.offset, rv.epoch, rv.timestamp_ms, std::string(rv.key), std::string(rv.value)});
  }
  EXPECT_FALSE(it.corrupt());
  return out;
}

void append_n(Log* log, int n, int32_t epoch, const std::string& prefix = "v") {
  std::vector<std::string> vals;
  for (int i = 0; i < n; i++) vals.push_back(prefix + std::to_string(log->end_offset() + i));
  std::vector<RecordInput> in;
  for (const auto& v : vals) in.push_back({"key", v, 0});
  log->append(in, epoch, 1000);
}

std::string last_segment_path(const std::string& dir) {
  std::string best;
  for (const auto& n : list_dir(dir)) {
    if (n.size() == 24 && n.substr(20) == ".log" && n > best) best = n;
  }
  return dir + "/" + best;
}

TEST(Crc32, KnownVector) { EXPECT_EQ(crc32("123456789", 9), 0xCBF43926u); }

TEST(Record, RoundTripAndCorruption) {
  std::string buf;
  encode_record(&buf, 42, 7, 123456, "k1", "hello");
  encode_record(&buf, 43, 7, 123457, "", std::string(1000, 'z'));
  auto recs = decode_all(buf);
  ASSERT_EQ(recs.size(), 2u);
  EXPECT_EQ(recs[0].offset, 42);
  EXPECT_EQ(recs[0].epoch, 7);
  EXPECT_EQ(recs[0].timestamp_ms, 123456);
  EXPECT_EQ(recs[0].key, "k1");
  EXPECT_EQ(recs[0].value, "hello");
  EXPECT_EQ(recs[1].key, "");
  EXPECT_EQ(recs[1].value.size(), 1000u);

  RecordView rv;
  EXPECT_EQ(decode_record(buf.data(), 10, &rv), DecodeResult::kIncomplete);
  buf[40] ^= 1;  // flip a payload bit of the first record
  EXPECT_EQ(decode_record(buf.data(), buf.size(), &rv), DecodeResult::kCorrupt);
}

TEST(EpochCache, EndOffsetsAndTruncation) {
  std::string dir = fresh_dir("epochs");
  make_dirs(dir);
  {
    EpochCache c(dir + "/cp");
    c.assign(0, 0);
    c.assign(2, 10);
    c.assign(1, 5);  // older than latest: ignored
    c.assign(5, 20);
    EXPECT_EQ(c.latest_epoch(), 5);
    EXPECT_EQ(c.end_offset_for(0, 30), std::make_pair(0, int64_t(10)));
    EXPECT_EQ(c.end_offset_for(1, 30), std::make_pair(0, int64_t(10)));  // largest epoch <= 1 is 0
    EXPECT_EQ(c.end_offset_for(3, 30), std::make_pair(2, int64_t(20)));
    EXPECT_EQ(c.end_offset_for(9, 30), std::make_pair(5, int64_t(30)));
    EXPECT_EQ(c.end_offset_for(-1, 30), std::make_pair(-1, int64_t(0)));
    c.assign(6, 20);  // epoch 5 never got records: replaced
    EXPECT_EQ(c.to_string(), "e0@0 e2@10 e6@20");
    c.truncate_from_end(20);
    EXPECT_EQ(c.to_string(), "e0@0 e2@10");
  }
  EpochCache reloaded(dir + "/cp");
  EXPECT_EQ(reloaded.to_string(), "e0@0 e2@10");
}

TEST(Log, AppendReadAndBounds) {
  Log log(fresh_dir("log1"), LogConfig{});
  append_n(&log, 100, 0);
  EXPECT_EQ(log.end_offset(), 100);
  auto recs = decode_all(log.read(10, 100, 1 << 20));
  ASSERT_EQ(recs.size(), 90u);
  EXPECT_EQ(recs.front().offset, 10);
  EXPECT_EQ(recs.front().value, "v10");
  // max_offset bounds the read (consumers read only below the HW).
  EXPECT_EQ(decode_all(log.read(10, 15, 1 << 20)).size(), 5u);
  // max_bytes bounds it too, but at least one record is returned.
  EXPECT_EQ(decode_all(log.read(10, 100, 1)).size(), 1u);
  EXPECT_TRUE(log.read(100, 200, 1 << 20).empty());
}

TEST(Log, SegmentsIndexAndRecovery) {
  std::string dir = fresh_dir("log2");
  LogConfig cfg;
  cfg.segment_bytes = 4096;
  cfg.index_interval_bytes = 256;
  {
    Log log(dir, cfg);
    for (int i = 0; i < 50; i++) append_n(&log, 20, i < 25 ? 0 : 3);
    EXPECT_EQ(log.end_offset(), 1000);
    EXPECT_GT(log.segment_count(), 5u);
  }
  Log log(dir, cfg);  // reopen: sealed segments from index files, active segment rescanned
  EXPECT_EQ(log.end_offset(), 1000);
  EXPECT_EQ(log.epochs().to_string(), "e0@0 e3@500");
  for (int64_t off : {0, 1, 137, 499, 500, 777, 999}) {
    auto recs = decode_all(log.read(off, 1000, 64));
    ASSERT_FALSE(recs.empty()) << off;
    EXPECT_EQ(recs[0].offset, off);
    EXPECT_EQ(recs[0].value, "v" + std::to_string(off));
    EXPECT_EQ(recs[0].epoch, off < 500 ? 0 : 3);
  }
}

TEST(Log, TornTailIsTruncatedOnRecovery) {
  std::string dir = fresh_dir("log3");
  {
    Log log(dir, LogConfig{});
    append_n(&log, 10, 0);
  }
  // Simulate a crash in the middle of a write: half a record at the end.
  std::string partial;
  encode_record(&partial, 10, 0, 0, "key", "this record was torn");
  int fd = ::open(last_segment_path(dir).c_str(), O_WRONLY | O_APPEND);
  ASSERT_GE(fd, 0);
  ASSERT_EQ(::write(fd, partial.data(), partial.size() / 2), ssize_t(partial.size() / 2));
  ::close(fd);
  Log log(dir, LogConfig{});
  EXPECT_EQ(log.end_offset(), 10);
  append_n(&log, 1, 0);
  auto recs = decode_all(log.read(9, 100, 1 << 20));
  ASSERT_EQ(recs.size(), 2u);
  EXPECT_EQ(recs[1].offset, 10);
  EXPECT_EQ(recs[1].value, "v10");
}

TEST(Log, CorruptRecordIsTruncatedOnRecovery) {
  std::string dir = fresh_dir("log4");
  {
    Log log(dir, LogConfig{});
    append_n(&log, 10, 0);
  }
  std::string path = last_segment_path(dir);
  std::string data;
  ASSERT_TRUE(read_file(path, &data));
  int fd = ::open(path.c_str(), O_WRONLY);
  char c = char(data[data.size() - 3] ^ 0x55);  // corrupt the last record's value
  ASSERT_EQ(::pwrite(fd, &c, 1, off_t(data.size() - 3)), 1);
  ::close(fd);
  Log log(dir, LogConfig{});
  EXPECT_EQ(log.end_offset(), 9);
}

TEST(Log, TruncateAcrossSegments) {
  std::string dir = fresh_dir("log5");
  LogConfig cfg;
  cfg.segment_bytes = 2048;
  Log log(dir, cfg);
  for (int i = 0; i < 10; i++) append_n(&log, 20, i < 5 ? 1 : 2);
  size_t segs = log.segment_count();
  log.truncate_to(30);
  EXPECT_EQ(log.end_offset(), 30);
  EXPECT_LT(log.segment_count(), segs);
  EXPECT_EQ(log.epochs().to_string(), "e1@0");
  append_n(&log, 5, 4);
  auto recs = decode_all(log.read(28, 100, 1 << 20));
  ASSERT_EQ(recs.size(), 7u);
  EXPECT_EQ(recs[2].offset, 30);
  EXPECT_EQ(recs[2].epoch, 4);
  EXPECT_EQ(log.epochs().to_string(), "e1@0 e4@30");
}

TEST(Log, AppendRawValidatesContiguityAndCrc) {
  Log leader(fresh_dir("log6a"), LogConfig{});
  Log follower(fresh_dir("log6b"), LogConfig{});
  append_n(&leader, 10, 0);
  append_n(&leader, 10, 1);
  std::string err;
  std::string chunk = leader.read(0, 20, 1 << 20);
  ASSERT_TRUE(follower.append_raw(chunk, &err)) << err;
  EXPECT_EQ(follower.end_offset(), 20);
  EXPECT_EQ(follower.epochs().to_string(), "e0@0 e1@10");
  // Re-sending the same records is a gap/overlap: rejected.
  EXPECT_FALSE(follower.append_raw(chunk, &err));
  append_n(&leader, 1, 1);
  std::string next = leader.read(20, 21, 1 << 20);
  next[next.size() - 1] ^= 1;
  EXPECT_FALSE(follower.append_raw(next, &err));
  EXPECT_EQ(follower.end_offset(), 20);
}

}  // namespace
}  // namespace elog
