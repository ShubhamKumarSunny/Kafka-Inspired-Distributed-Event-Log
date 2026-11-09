// CRC-32 (IEEE 802.3 polynomial, same as zlib), slicing-by-8.
#pragma once

#include <cstddef>
#include <cstdint>

namespace elog {

uint32_t crc32(const void* data, size_t n, uint32_t crc = 0);

}  // namespace elog
