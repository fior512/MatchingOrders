#pragma once

// Real NASDAQ ITCH 5.0 decoder, byte layouts verified against a genuine
// exchange file (testdata/itch_sample.gz, 08302019 session, NASDAQ's own
// emi.nasdaq.com/ITCH archive): every message type's summed field widths
// matched the file's own length prefix exactly on a 4.37M-message pass,
// not just recalled from the spec PDF. Separate from itch_wire.h, which is
// intentionally narrower/synthetic and was never meant to be byte-exact
// (see PERFORMANCE.md's ingestion sections). This header exists to check
// that narrower model against ground truth, not to replace it.
//
// File framing (NASDAQ's distributed binary format, not the MoldUDP64
// wire framing real feed handlers see): each message is a 2-byte
// big-endian length prefix followed by that many bytes, first byte of
// which is the 1-character type tag.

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

// Fields every message shares (locate/tracking/timestamp), factored out so
// the per-type structs below only add what's actually new.
struct Header {
  uint16_t stock_locate;
  uint16_t tracking_number;
  uint64_t timestamp_ns;  // nanoseconds since midnight, 48-bit on the wire
};

inline Header decode_header(const uint8_t* body) {
  return Header{get_u16(body + 1), get_u16(body + 3), get_u48(body + 5)};
}

// Add Order, both variants (A: no MPID, 36 bytes; F: with MPID, 40 bytes).
// Real price: u32, 4 implied decimal digits (e.g. 1234500 = $123.4500).
// Real stock: 8-byte space-padded ASCII, vs this engine's 4-char Field.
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

// Fixed body length (including the 1-byte type tag) per message type,
// verified against the real file: every instance of a type in the 4.37M
// message sample matched this exact length, none varied. A length seen
// on the wire that doesn't match its type's entry here means either a
// corrupt stream or a type this table doesn't know - both are treated as
// desync, not silently skipped, by the caller in bench_itch_real.cpp.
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
