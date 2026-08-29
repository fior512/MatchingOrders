#pragma once

/* ITCH-modeled wire encode/decode, shared by bench_ingest.cpp (decode-only
 * cost) and bench_ingest_rx.cpp (syscall/RX amortization). See
 * PERFORMANCE.md's "Ingestion decode cost" section for what this is and
 * is not modeling: field widths match this engine's own types, not real
 * ITCH's wider price/symbol fields.
 */

#include <cstdint>
#include <cstring>
#include <unordered_map>
#include <vector>

#include "types.h"

namespace itch {

constexpr uint8_t kStockDirectory = 'R';
constexpr uint8_t kAdd = 'A';
constexpr uint8_t kDelete = 'D';

/* Locate-code registry: locate -> symbol. Fixed-size array indexed
   directly by locate code, same shape as ITCH implementations use (locates
   are small dense integers assigned by the venue), not a hash lookup. */
constexpr size_t kMaxLocates = 256;

inline void put_u16(uint8_t* buf, uint16_t v) {
  buf[0] = static_cast<uint8_t>(v >> 8);
  buf[1] = static_cast<uint8_t>(v);
}
inline void put_u32(uint8_t* buf, uint32_t v) {
  buf[0] = static_cast<uint8_t>(v >> 24);
  buf[1] = static_cast<uint8_t>(v >> 16);
  buf[2] = static_cast<uint8_t>(v >> 8);
  buf[3] = static_cast<uint8_t>(v);
}
inline uint16_t get_u16(const uint8_t* buf) {
  return static_cast<uint16_t>((static_cast<uint16_t>(buf[0]) << 8) | buf[1]);
}
inline uint32_t get_u32(const uint8_t* buf) {
  return (static_cast<uint32_t>(buf[0]) << 24) |
         (static_cast<uint32_t>(buf[1]) << 16) |
         (static_cast<uint32_t>(buf[2]) << 8) | static_cast<uint32_t>(buf[3]);
}

struct Encoder {
  std::unordered_map<uint32_t, uint16_t> symbol_to_locate;
  uint16_t next_locate = 0;

  uint16_t locate_for(const Field& symbol) {
    uint32_t key;
    std::memcpy(&key, symbol.data(), 4);
    auto it = symbol_to_locate.find(key);
    if (it != symbol_to_locate.end()) return it->second;
    const uint16_t locate = next_locate++;
    symbol_to_locate.emplace(key, locate);
    return locate;
  }
};

/* Stock Directory: type(1) + locate(2) + symbol(4) = 7 bytes. */
inline size_t encode_stock_directory(uint8_t* buf,
                                     uint16_t locate,
                                     const Field& symbol) {
  buf[0] = kStockDirectory;
  put_u16(buf + 1, locate);
  std::memcpy(buf + 3, symbol.data(), 4);
  return 7;
}

/* Add Order: type(1) + locate(2) + trader(4) + side(1) + price(2) +
   size(4) = 14 bytes. Cancel's target orderid rides in raw_feed's
   t_order.size (see score_feed.h's header comment); the engine's own
   limit() assigns the real order id sequentially as it processes Adds, so
   the wire feed doesn't need to invent one - it only needs to echo what
   score_feed.h already encodes for the matching Delete. */
inline size_t encode_add(uint8_t* buf, uint16_t locate, const t_order& o) {
  buf[0] = kAdd;
  put_u16(buf + 1, locate);
  std::memcpy(buf + 3, o.trader.data(), 4);
  buf[7] = o.side;
  put_u16(buf + 8, o.price);
  put_u32(buf + 10, o.size);
  return 14;
}

/* Delete: type(1) + locate(2) + orderid(4) = 7 bytes. locate is carried
   for realism (real ITCH Delete messages include it) but unused on decode:
   the engine's cancel() takes only an order id. */
inline size_t encode_delete(uint8_t* buf, uint16_t locate, uint32_t orderid) {
  buf[0] = kDelete;
  put_u16(buf + 1, locate);
  put_u32(buf + 3, orderid);
  return 7;
}

/* Encodes a full raw_feed[]-shaped array into a byte stream: 1 Stock
   Directory message per newly-seen symbol, then 1 Add or Delete per
   order, in feed order. Returns the wire bytes; order_offsets[i] is the
   byte offset of order i's message (skips directory messages). */
inline std::vector<uint8_t> encode_feed(const t_order* orders,
                                        int n,
                                        std::vector<size_t>* order_offsets) {
  Encoder enc;
  std::vector<uint8_t> wire;
  wire.reserve(static_cast<size_t>(n) * 14 + kMaxLocates * 7);
  if (order_offsets) order_offsets->reserve(static_cast<size_t>(n));

  for (int i = 0; i < n; ++i) {
    const t_order& o = orders[i];
    uint32_t key;
    std::memcpy(&key, o.symbol.data(), 4);
    const bool first_seen =
        enc.symbol_to_locate.find(key) == enc.symbol_to_locate.end();
    const uint16_t locate = enc.locate_for(o.symbol);
    uint8_t tmp[14];
    if (first_seen) {
      const size_t len = encode_stock_directory(tmp, locate, o.symbol);
      wire.insert(wire.end(), tmp, tmp + len);
    }
    if (order_offsets) order_offsets->push_back(wire.size());
    const size_t len = (o.price == 0) ? encode_delete(tmp, locate, o.size)
                                      : encode_add(tmp, locate, o);
    wire.insert(wire.end(), tmp, tmp + len);
  }
  return wire;
}

struct Decoder {
  Field locate_to_symbol[kMaxLocates];

  /* Returns bytes consumed, 0 for a Stock Directory message (registers a
     locate, produces no order). */
  size_t decode(const uint8_t* buf, t_order& out) {
    if (buf[0] == kStockDirectory) {
      const uint16_t locate = get_u16(buf + 1);
      std::memcpy(locate_to_symbol[locate].data(), buf + 3, 4);
      return 7;
    }
    if (buf[0] == kDelete) {
      const uint16_t locate = get_u16(buf + 1);
      out.symbol = locate_to_symbol[locate];
      out.trader = Field{};
      out.side = 0;
      out.price = 0;
      out.size = get_u32(buf + 3);
      return 7;
    }
    const uint16_t locate = get_u16(buf + 1);
    out.symbol = locate_to_symbol[locate];
    std::memcpy(out.trader.data(), buf + 3, 4);
    out.side = buf[7];
    out.price = static_cast<t_price>(get_u16(buf + 8));
    out.size = get_u32(buf + 10);
    return 14;
  }
};

}  // namespace itch
