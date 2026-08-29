#pragma once

// order-entry wire protocol for gateway.cpp, not ITCH (market data): closer to OUCH
// framing: [u16 BE length][type byte][payload], length covers type+payload

#include <cstdint>
#include <cstring>

#include "types.h"

namespace gw {

constexpr uint8_t kNewOrder = 'N';
constexpr uint8_t kCancelOrder = 'C';
constexpr uint8_t kAck = 'A';
constexpr uint8_t kReject = 'J';
constexpr uint8_t kExecution = 'E';
constexpr uint8_t kCancelAck = 'K';
constexpr uint8_t kCancelReject = 'L';

enum class RejectReason : uint8_t {
  kUnknownSymbol = 1,
  kBadPrice = 2,
  kArenaFull = 3,  // symbol's order arena (kMaxNumOrders) would overflow
  kUnknownOrder =
      4,  // cancel referenced an order this session never got an ack for
  kNotOwner = 5,  // cancel referenced another session's order
  kPriceCollar =
      6,  // limit price too far from last traded price for the symbol
  kMaxOrderSize = 7,  // order size over the fixed per-order cap
  kMaxNotional = 8,   // price * size over the fixed per-order notional cap
  kPositionLimit =
      9,  // would push this session's resting exposure over the cap
};

inline void put_u16(uint8_t* p, uint16_t v) {
  p[0] = static_cast<uint8_t>(v >> 8);
  p[1] = static_cast<uint8_t>(v);
}
inline void put_u32(uint8_t* p, uint32_t v) {
  p[0] = static_cast<uint8_t>(v >> 24);
  p[1] = static_cast<uint8_t>(v >> 16);
  p[2] = static_cast<uint8_t>(v >> 8);
  p[3] = static_cast<uint8_t>(v);
}
inline void put_u64(uint8_t* p, uint64_t v) {
  for (int i = 0; i < 8; ++i) p[i] = static_cast<uint8_t>(v >> (56 - 8 * i));
}
inline uint16_t get_u16(const uint8_t* p) {
  return static_cast<uint16_t>((p[0] << 8) | p[1]);
}
inline uint32_t get_u32(const uint8_t* p) {
  return (static_cast<uint32_t>(p[0]) << 24) |
         (static_cast<uint32_t>(p[1]) << 16) |
         (static_cast<uint32_t>(p[2]) << 8) | p[3];
}
inline uint64_t get_u64(const uint8_t* p) {
  uint64_t v = 0;
  for (int i = 0; i < 8; ++i) v = (v << 8) | p[i];
  return v;
}

// symbol is 4 bytes, matches Field exactly: no ITCH-style 8-to-4 narrowing
struct NewOrderMsg {
  char symbol[4];
  uint8_t side;  // 0 = buy, 1 = sell, matches t_side
  uint16_t price;
  uint32_t size;
  uint32_t clientOrderId;  // session-local, echoed back in the Ack/Reject
};
constexpr int kNewOrderLen = 1 + 4 + 1 + 2 + 4 + 4;  // type + payload = 16

inline void encode_new_order(uint8_t* out, const NewOrderMsg& m) {
  put_u16(out, kNewOrderLen);
  out[2] = kNewOrder;
  std::memcpy(out + 3, m.symbol, 4);
  out[7] = m.side;
  put_u16(out + 8, m.price);
  put_u32(out + 10, m.size);
  put_u32(out + 14, m.clientOrderId);
}
inline NewOrderMsg decode_new_order(const uint8_t* body) {
  NewOrderMsg m;
  std::memcpy(m.symbol, body + 1, 4);
  m.side = body[5];
  m.price = get_u16(body + 6);
  m.size = get_u32(body + 8);
  m.clientOrderId = get_u32(body + 12);
  return m;
}

// targets the exchange-assigned id from a prior Ack, not clientOrderId
struct CancelOrderMsg {
  uint64_t exchangeOrderId;
};
constexpr int kCancelOrderLen = 1 + 8;  // 9

inline void encode_cancel_order(uint8_t* out, uint64_t exchangeOrderId) {
  put_u16(out, kCancelOrderLen);
  out[2] = kCancelOrder;
  put_u64(out + 3, exchangeOrderId);
}
inline uint64_t decode_cancel_order(const uint8_t* body) {
  return get_u64(body + 1);
}

// accepted into the book, not matched: matching happens asynchronously after
struct AckMsg {
  uint32_t clientOrderId;
  uint64_t exchangeOrderId;
};
constexpr int kAckLen = 1 + 4 + 8;  // 13

inline void encode_ack(uint8_t* out, const AckMsg& m) {
  put_u16(out, kAckLen);
  out[2] = kAck;
  put_u32(out + 3, m.clientOrderId);
  put_u64(out + 7, m.exchangeOrderId);
}

inline AckMsg decode_ack(const uint8_t* body) {
  AckMsg m;
  m.clientOrderId = get_u32(body + 1);
  m.exchangeOrderId = get_u64(body + 5);
  return m;
}

struct RejectMsg {
  uint32_t clientOrderId;
  RejectReason reason;
};
constexpr int kRejectLen = 1 + 4 + 1;  // 6

inline void encode_reject(uint8_t* out, const RejectMsg& m) {
  put_u16(out, kRejectLen);
  out[2] = kReject;
  put_u32(out + 3, m.clientOrderId);
  out[7] = static_cast<uint8_t>(m.reason);
}

// separate from Ack/Reject: cancel carries no clientOrderId, only the 64bit id
struct CancelAckMsg {
  uint64_t exchangeOrderId;
};
constexpr int kCancelAckLen = 1 + 8;  // 9
inline void encode_cancel_ack(uint8_t* out, uint64_t exchangeOrderId) {
  put_u16(out, kCancelAckLen);
  out[2] = kCancelAck;
  put_u64(out + 3, exchangeOrderId);
}

struct CancelRejectMsg {
  uint64_t exchangeOrderId;
  RejectReason reason;
};
constexpr int kCancelRejectLen = 1 + 8 + 1;  // 10
inline void encode_cancel_reject(uint8_t* out, const CancelRejectMsg& m) {
  put_u16(out, kCancelRejectLen);
  out[2] = kCancelReject;
  put_u64(out + 3, m.exchangeOrderId);
  out[11] = static_cast<uint8_t>(m.reason);
}

// no order id: t_execution is t_order, carries only symbol/trader/side/price/size.
// a session with 2+ live orders at the same symbol+price can't tell which one filled.
struct ExecutionMsg {
  char symbol[4];
  uint8_t side;
  uint16_t price;
  uint32_t size;
};
constexpr int kExecutionLen = 1 + 4 + 1 + 2 + 4;  // 12

inline void encode_execution(uint8_t* out, const ExecutionMsg& m) {
  put_u16(out, kExecutionLen);
  out[2] = kExecution;
  std::memcpy(out + 3, m.symbol, 4);
  out[7] = m.side;
  put_u16(out + 8, m.price);
  put_u32(out + 10, m.size);
}
inline ExecutionMsg decode_execution(const uint8_t* body) {
  ExecutionMsg m;
  std::memcpy(m.symbol, body + 1, 4);
  m.side = body[5];
  m.price = get_u16(body + 6);
  m.size = get_u32(body + 8);
  return m;
}

}  // namespace gw
