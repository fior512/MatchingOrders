#pragma once

#include <cstdint>
#include <type_traits>

#include "client_map.h"
#include "level_index.h"
#include "order_flow.h"
#include "types.h"

// Compile definition picks the default variant: -DOB_LEVEL_INDEX=bitmap3
#ifndef OB_LEVEL_INDEX
#define OB_LEVEL_INDEX bitmap3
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

  // initialize() + client id map for up to max_live_count resting orders.
  // Native ops only, never mixed with limit()/cancel() on one book.
  void InitializeNative(uint32_t max_live_count = kMaxLiveOrders);

  void shutdown();

  // Legacy QuantCup path: dense internal ids, execution() callback.
  t_orderid limit(const t_order& order);

  void cancel(t_orderid orderid);

  // Native path, Sink::Emit(const Report&) per report. Definitions: order_book_impl.h.
  // NewOrder: order_ack, trades, ioc residual -> cancel_ack. Aborts (failLoud) if the gtc
  // residual finds no room (live count > max_live_count) or client_id is already resting:
  // the API defines no reject for either. Ids are recycled, rests per run are unbounded.
  template <typename Sink>
  void NewOrder(const Order& order, Sink& sink);

  // cancel_ack or cancel_reject (id not resting)
  template <typename Sink>
  void Cancel(uint64_t sequence, uint64_t client_id, Sink& sink);

  // cancel + reinsert (loses priority): trades, modify_ack. modify_reject if the id is
  // not resting or the price is out of range.
  template <typename Sink>
  void Modify(const Order& order, Sink& sink);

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

  static_assert((size_t(1) << ClientMap::CapacityLog2(kMaxLiveOrders)) >= 2 * size_t(kMaxLiveOrders), "map load <= 1/2");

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

  // Match loop is shared, the Taker policy supplies the fill and self-trade behavior.
  struct LegacyTaker {
    static constexpr bool c_native = false;
    const t_order& order;

    template <Side c_side>
    void Fill(BasicOrderBook& book, uint32_t maker_id, t_price price, t_size size, bool maker_consumed);
  };

  template <typename Sink>
  struct NativeTaker {
    static constexpr bool c_native = true;
    const Order& order;
    Sink& sink;

    template <Side c_side>
    void Fill(BasicOrderBook& book, uint32_t maker_id, t_price price, t_size size, bool maker_consumed);
  };

  // c_side: side of the incoming order, matches the other ladder. Returns unfilled qty.
  template <Side c_side, typename Taker>
  uint32_t Match(Taker& taker, t_price price, uint32_t size);

  // legacy: always allocates the taker slot, rests the remainder
  template <Side c_side>
  t_orderid Execute(const t_order& order);

  template <Side c_side, typename Sink>
  uint32_t MatchNative(const Order& order, Sink& sink);

  // rests qty on the own ladder + map, aborts if the map is full
  template <Side c_side>
  void RestNative(const Order& order, uint32_t qty);

  // unlinks the order from its FIFO, frees its id, level count for tracked. Map entry stays for the caller
  void RemoveResting(const ClientMap::Entry& entry);

  template <Side c_side, typename Sink>
  void ModifyOn(const Order& order, Sink& sink);

  // c_flow native: no touched[] record (levels are bulk reset by InitializeNative, rests are not bounded by ids)
  template <Flow c_flow, Side c_side>
  void AppendOrder(SideLadder& ladder, t_price price, uint32_t id);

  // native ids: LIFO free list chained through next_[], bump curOrderID_ when empty
  uint32_t AllocId();
  void FreeId(uint32_t id);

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
  uint64_t client_id_[kMaxNumOrders];  // native path only
  uint32_t next_[kMaxNumOrders];
  uint32_t prev_[kMaxNumOrders];  // native path only
  uint32_t slot_[kMaxNumOrders];

  SideLadder bid_;
  SideLadder ask_;

  ClientMap client_map_;
  uint32_t curOrderID_;
  uint32_t free_head_;  // native free id list, 0 = empty
};

using OrderBook = BasicOrderBook<LevelIndex::OB_LEVEL_INDEX>;
}  // namespace OB
