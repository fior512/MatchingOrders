#pragma once

// Layouts verified against real NASDAQ ITCH 5.0 file (testdata/itch_sample.gz):
// field widths matched length prefix exactly over 4.37M messages.
// itch_wire.h is a narrower synthetic model, not byte-exact; this checks it
// against ground truth.
//
// Framing: 2-byte big-endian length prefix, then body starting with
// 1-char type tag (NASDAQ file format, not MoldUDP64 wire framing).

#include <cstdint>
#include <cstring>

namespace itch_real {

inline uint16_t get_u16(const uint8_t* p) {
  return static_cast<uint16_t>((p[0] << 8) | p[1]);
}
inline uint32_t get_u32(const uint8_t* p) {
  return (static_cast<uint32_t>(p[0]) << 24) |
         (static_cast<uint32_t>(p[1]) << 16) |
         (static_cast<uint32_t>(p[2]) << 8) | p[3];
}
inline uint64_t get_u48(const uint8_t* p) {
  uint64_t v = 0;
  for (int i = 0; i < 6; ++i) v = (v << 8) | p[i];
  return v;
}
inline uint64_t get_u64(const uint8_t* p) {
  uint64_t v = 0;
  for (int i = 0; i < 8; ++i) v = (v << 8) | p[i];
  return v;
}

struct Header {
  uint16_t stock_locate;
  uint16_t tracking_number;
  uint64_t timestamp_ns;  // nanoseconds since midnight, 48-bit on the wire
};

inline Header decode_header(const uint8_t* body) {
  return Header{get_u16(body + 1), get_u16(body + 3), get_u48(body + 5)};
}

// A: no MPID, 36 bytes. F: with MPID, 40 bytes.
// price_x10000: u32, 4 implied decimals (1234500 = $123.4500).
struct AddOrder {
  Header h;
  uint64_t order_ref;
  char side;  // 'B' or 'S'
  uint32_t shares;
  char stock[8];
  uint32_t price_x10000;
};

inline AddOrder decode_add(const uint8_t* body) {
  AddOrder m;
  m.h = decode_header(body);
  m.order_ref = get_u64(body + 11);
  m.side = static_cast<char>(body[19]);
  m.shares = get_u32(body + 20);
  std::memcpy(m.stock, body + 24, 8);
  m.price_x10000 = get_u32(body + 32);
  return m;
}

struct OrderExecuted {
  Header h;
  uint64_t order_ref;
  uint32_t executed_shares;
  uint64_t match_number;
};
inline OrderExecuted decode_executed(const uint8_t* body) {
  return OrderExecuted{decode_header(body),
                       get_u64(body + 11),
                       get_u32(body + 19),
                       get_u64(body + 23)};
}

struct OrderExecutedWithPrice {
  Header h;
  uint64_t order_ref;
  uint32_t executed_shares;
  uint64_t match_number;
  char printable;
  uint32_t price_x10000;
};
inline OrderExecutedWithPrice decode_executed_price(const uint8_t* body) {
  return OrderExecutedWithPrice{decode_header(body),
                                get_u64(body + 11),
                                get_u32(body + 19),
                                get_u64(body + 23),
                                static_cast<char>(body[31]),
                                get_u32(body + 32)};
}

struct OrderCancel {
  Header h;
  uint64_t order_ref;
  uint32_t cancelled_shares;
};
inline OrderCancel decode_cancel(const uint8_t* body) {
  return OrderCancel{
      decode_header(body), get_u64(body + 11), get_u32(body + 19)};
}

struct OrderDelete {
  Header h;
  uint64_t order_ref;
};
inline OrderDelete decode_delete(const uint8_t* body) {
  return OrderDelete{decode_header(body), get_u64(body + 11)};
}

struct OrderReplace {
  Header h;
  uint64_t original_order_ref;
  uint64_t new_order_ref;
  uint32_t shares;
  uint32_t price_x10000;
};
inline OrderReplace decode_replace(const uint8_t* body) {
  return OrderReplace{decode_header(body),
                      get_u64(body + 11),
                      get_u64(body + 19),
                      get_u32(body + 27),
                      get_u32(body + 31)};
}

struct Trade {
  Header h;
  uint64_t order_ref;
  char side;
  uint32_t shares;
  char stock[8];
  uint32_t price_x10000;
  uint64_t match_number;
};
inline Trade decode_trade(const uint8_t* body) {
  Trade m;
  m.h = decode_header(body);
  m.order_ref = get_u64(body + 11);
  m.side = static_cast<char>(body[19]);
  m.shares = get_u32(body + 20);
  std::memcpy(m.stock, body + 24, 8);
  m.price_x10000 = get_u32(body + 32);
  m.match_number = get_u64(body + 36);
  return m;
}

struct StockDirectory {
  Header h;
  char stock[8];
};
inline StockDirectory decode_directory(const uint8_t* body) {
  StockDirectory m;
  m.h = decode_header(body);
  std::memcpy(m.stock, body + 11, 8);
  return m;
}

// Verified fixed per type over 4.37M real messages, none varied.
// Mismatch means desync (corrupt stream or unknown type); caller in
// bench_itch_real.cpp treats it as fatal, not skippable.
inline int expected_len(char type) {
  switch (type) {
    case 'S':
      return 12;
    case 'R':
      return 39;
    case 'H':
      return 25;
    case 'Y':
      return 20;
    case 'L':
      return 26;
    case 'A':
      return 36;
    case 'F':
      return 40;
    case 'E':
      return 31;
    case 'C':
      return 36;
    case 'X':
      return 23;
    case 'D':
      return 19;
    case 'U':
      return 35;
    case 'P':
      return 44;
    case 'V':
      return 35;
    default:
      return -1;
  }
}

}  // namespace itch_real
