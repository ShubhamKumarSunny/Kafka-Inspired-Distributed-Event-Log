#include "common/crc32.h"

namespace elog {
namespace {

struct Tables {
  uint32_t t[8][256];
  Tables() {
    for (uint32_t i = 0; i < 256; i++) {
      uint32_t c = i;
      for (int k = 0; k < 8; k++) c = (c & 1) ? 0xEDB88320u ^ (c >> 1) : (c >> 1);
      t[0][i] = c;
    }
    for (uint32_t i = 0; i < 256; i++) {
      for (int s = 1; s < 8; s++) t[s][i] = (t[s - 1][i] >> 8) ^ t[0][t[s - 1][i] & 0xff];
    }
  }
};

const Tables& tables() {
  static const Tables tables;
  return tables;
}

inline uint32_t load_le32(const unsigned char* p) {
  return uint32_t(p[0]) | (uint32_t(p[1]) << 8) | (uint32_t(p[2]) << 16) | (uint32_t(p[3]) << 24);
}

}  // namespace

uint32_t crc32(const void* data, size_t n, uint32_t crc) {
  const auto& T = tables().t;
  const unsigned char* p = static_cast<const unsigned char*>(data);
  crc = ~crc;
  while (n >= 8) {
    uint32_t one = load_le32(p) ^ crc;
    uint32_t two = load_le32(p + 4);
    crc = T[7][one & 0xff] ^ T[6][(one >> 8) & 0xff] ^ T[5][(one >> 16) & 0xff] ^ T[4][one >> 24] ^
          T[3][two & 0xff] ^ T[2][(two >> 8) & 0xff] ^ T[1][(two >> 16) & 0xff] ^ T[0][two >> 24];
    p += 8;
    n -= 8;
  }
  while (n--) crc = T[0][(crc ^ *p++) & 0xff] ^ (crc >> 8);
  return ~crc;
}

}  // namespace elog
