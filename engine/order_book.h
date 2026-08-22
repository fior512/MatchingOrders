#pragma once

#include <cstdint>

#include "types.h"

namespace OB {

// Flat limit order book, split bid/ask ladders.
//
// Order state: static arena, indexed by order id.
//
//   size_[id]    remaining size (0 = cancelled/consumed)
//   trader_[id]  trader tag
//   next_[id]    next order id at same price (FIFO link)
//
// Per side, a price ladder holds the FIFO of live order ids at each price.
// Bid and ask ladders are fully independent: a buy only touches ask state,
// a sell only touches bid state.
//
// Fixed C arrays, not std::vector. Arrays never resize after startup, so
// vector's _M_start indirection bought nothing and cost a dependent load
// per access. With 7 vector members the compiler could not prove stores
// don't alias the vector headers, so it reloaded base pointers through
// the whole matching loop. Plain arrays address rip relative and stay in
// registers.
//
// Instance scoped, not a singleton. Each OrderBook is one symbol's book.
// get() keeps the single-book call sites (engine.cpp, score.cpp, test.cpp)
// unchanged via a function-local static instance. shard.h builds one
// instance per shard directly for symbol-sharded, multi-core matching.
// A function-local static has static storage duration, so members
// zero-init before OrderBook() runs, same as the old class-static arrays.
// Instances shard.h builds have automatic/dynamic storage instead, so the
// constructor zeroes them explicitly.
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

  // Optional self-trade-prevention hook, checked on every potential match:
  // return true to PREVENT the trade (the resting order gets cancelled
  // instead, no fill). nullptr (default): no check runs, matching behaves
  // exactly as before this existed - every existing caller (test.cpp,
  // score.cpp, every bench_*) is unaffected, since none of them opt in.
  // Static, not per-instance: this is exchange-wide policy, applies to
  // every OrderBook (shard.h's multi-book shards included), set once by
  // whichever caller wants it (gateway.cpp), not per book.
  using SelfTradeCheck = bool (*)(const Field& incoming, const Field& resting);
  static void setSelfTradeCheck(SelfTradeCheck fn) { s_selfTradeCheck = fn; }

 private:

  // One price level: FIFO of live order ids at that price
  // (head == 0 means empty).
  //
  // head and tail are always read/written together for the same price, so
  // they're interleaved into one 8-byte record. As two parallel arrays
  // they'd cost two cache lines per level touched. Interleaved, 8
  // consecutive levels share one line.
  struct Level {
    uint32_t head;
    uint32_t tail;
  };

  // Per-side price ladder plus the list of levels dirtied this run.
  struct SideLadder {
    /* kMaxPrice + 1 entries: prices are inclusive of kMaxPrice itself, and
       the old vector sizing (kMaxPrice) left the top price out of bounds. */
    Level level[kMaxPrice + 1];
    // Levels that went non-empty this run. initialize() resets only these
    // instead of re-zeroing the whole 64K-entry ladder (feed touches ~50
    // distinct prices, so this turns a 512 KB memset into a few dozen
    // stores). Plain array + counter, not a vector: push_back's capacity
    // check was a branch and two loads on the resting path.
    t_price touched[kMaxTouchedLevels];
    uint32_t nTouched;
  };

  // Append order `id` to the tail of the FIFO resting at `price` in `ladder`.
  void appendOrder(SideLadder& ladder, t_price price, uint32_t id);

  // Reset the levels this ladder dirtied during the previous run.
  static void resetLadder(SideLadder& ladder);

  static SelfTradeCheck s_selfTradeCheck;

  // Order arena, indexed by order id.
  uint32_t size_[kMaxNumOrders];  /* remaining size; 0 => cancelled */
  Field trader_[kMaxNumOrders];   /* trader tag */
  uint32_t next_[kMaxNumOrders];  /* next order id in the price FIFO */

  SideLadder bid_;  /* resting bids */
  SideLadder ask_;  /* resting asks */

  // Monotonically-increasing orderID
  uint32_t curOrderID_;
  // Minimum Ask price
  t_price askMin_;
  // Maximum Bid price
  t_price bidMax_;
};
}  // namespace OB
