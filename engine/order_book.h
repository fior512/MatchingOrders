#pragma once

#include <cstdint>

#include "types.h"

namespace OB {

// Fixed C arrays, not std::vector: with 7 vector members the compiler
// couldn't prove stores don't alias vector headers, reloading base
// pointers through the whole matching loop.
//
// Instance scoped, not a singleton: shard.h builds one per shard for
// symbol-sharded matching. get() wraps a function-local static so
// single-book callers (engine.cpp, score.cpp, test.cpp) are unaffected.
class OrderBook {
 public:
  OrderBook();
  OrderBook(const OrderBook&) = delete;
  OrderBook& operator=(const OrderBook&) = delete;

  static OrderBook& get();

  void initialize();

  void shutdown();

  t_orderid limit(const t_order& order);

  void cancel(t_orderid orderid);

  // Return true to prevent the trade (resting order cancelled, no fill).
  // nullptr (default) skips the check. Static: exchange-wide policy, set
  // once by gateway.cpp, applies to every OrderBook including shards.
  using SelfTradeCheck = bool (*)(const Field& incoming, const Field& resting);
  static void setSelfTradeCheck(SelfTradeCheck fn) { s_selfTradeCheck = fn; }

 private:
  // head/tail interleaved into one 8-byte record: written together per
  // price, so 8 consecutive levels share a cache line instead of 2 each.
  struct Level {
    uint32_t head;
    uint32_t tail;
  };

  struct SideLadder {
    // kMaxPrice+1: prices inclusive of kMaxPrice itself.
    Level level[kMaxPrice + 1];
    // Levels dirtied this run, so initialize() resets only these instead
    // of re-zeroing the whole 64K ladder.
    t_price touched[kMaxTouchedLevels];
    uint32_t nTouched;
  };

  void appendOrder(SideLadder& ladder, t_price price, uint32_t id);

  static void resetLadder(SideLadder& ladder);

  static SelfTradeCheck s_selfTradeCheck;

  uint32_t size_[kMaxNumOrders];
  Field trader_[kMaxNumOrders];
  uint32_t next_[kMaxNumOrders];

  SideLadder bid_;
  SideLadder ask_;

  uint32_t curOrderID_;
  t_price askMin_;
  t_price bidMax_;
};
}  // namespace OB
