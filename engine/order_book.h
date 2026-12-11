#pragma once

#include <cstdint>
#include <type_traits>

#include "level_index.h"
#include "types.h"

// Compile definition picks the default variant: -DOB_LEVEL_INDEX=bitmap3
#ifndef OB_LEVEL_INDEX
#define OB_LEVEL_INDEX flat_scan
#endif

namespace OB {

// Fixed C arrays, not std::vector: with 7 vector members the compiler
// couldn't prove stores don't alias vector headers, reloading base
// pointers through the whole matching loop.
//
// Instance scoped, not a singleton: shard.h builds one per shard for
// symbol-sharded matching. get() wraps a function-local static so
// single-book callers (engine.cpp, score.cpp, test.cpp) are unaffected.
template <LevelIndex c_index>
class BasicOrderBook {
 public:
  BasicOrderBook();
  BasicOrderBook(const BasicOrderBook&) = delete;
  BasicOrderBook& operator=(const BasicOrderBook&) = delete;

  static BasicOrderBook& get();

  void initialize();

  void shutdown();

  t_orderid limit(const t_order& order);

  void cancel(t_orderid orderid);

  // Cold audit queries. Empty book: BestBid() == 0, BestAsk() == kMaxPrice.
  // side: 0 bid, 1 ask.
  t_price BestBid() const;
  t_price BestAsk() const;
  uint64_t DepthAt(t_price price, uint8_t side) const;

  // Return true to prevent the trade (resting order cancelled, no fill).
  // nullptr (default) skips the check. Static: exchange-wide policy, set
  // once by gateway.cpp, applies to every OrderBook including shards.
  using SelfTradeCheck = bool (*)(const Field& incoming, const Field& resting);
  static void setSelfTradeCheck(SelfTradeCheck fn) { s_selfTradeCheck = fn; }

 private:
  static constexpr Membership c_membership = LEVEL_INDEX_RECIPE[size_t(c_index)].membership;
  static constexpr bool c_tracked = c_membership == Membership::tracked;

  // slot_[id] = price | side bit, so cancel finds its level (tracked only)
  static constexpr uint32_t SLOT_ASK_BIT = 1u << 31;
  static constexpr uint32_t SLOT_PRICE_MASK = kNumPricePoints - 1;
  static_assert((kNumPricePoints & (kNumPricePoints - 1)) == 0, "slot price mask");

  // head/tail interleaved into one 8-byte record: written together per
  // price, so 8 consecutive levels share a cache line instead of 2 each.
  struct PlainLevel {
    uint32_t head;
    uint32_t tail;
  };
  struct CountedLevel {
    uint32_t head;
    uint32_t tail;
    uint32_t live;  // orders with size_ != 0 in this list
    uint32_t pad;
  };
  using Level = std::conditional_t<c_tracked, CountedLevel, PlainLevel>;

  struct SideLadder {
    Level level[kNumPricePoints];
    KeyIndex<c_index> index;
    // Levels dirtied this run, so initialize() resets only these instead
    // of re-zeroing the whole ladder.
    t_price touched[kMaxTouchedLevels];
    uint32_t nTouched;
  };

  // c_side: side of the incoming order, rests on that ladder, matches the other
  template <Side c_side>
  t_orderid Execute(const t_order& order);

  template <Side c_side>
  void AppendOrder(SideLadder& ladder, t_price price, uint32_t id);

  // level list head after a fill, drop the level from the index when empty
  void SettleLevel(SideLadder& ladder, Level& lvl, uint32_t key, uint32_t next_head);

  template <Side c_side>
  void ReleaseOrder(SideLadder& ladder, t_price price);

  template <Side c_side>
  t_price BestPrice(const SideLadder& ladder) const;

  static void resetLadder(SideLadder& ladder);

  bool levelHasLive(const SideLadder& ladder, t_price price) const;

  inline static SelfTradeCheck s_selfTradeCheck = nullptr;

  uint32_t size_[kMaxNumOrders];
  Field trader_[kMaxNumOrders];
  uint32_t next_[kMaxNumOrders];
  uint32_t slot_[kMaxNumOrders];

  SideLadder bid_;
  SideLadder ask_;

  uint32_t curOrderID_;
};

using OrderBook = BasicOrderBook<LevelIndex::OB_LEVEL_INDEX>;
}  // namespace OB
