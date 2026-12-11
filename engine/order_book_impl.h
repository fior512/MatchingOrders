#pragma once

#include "order_book.h"

#include <cstring>

#include "assume.h"
#include "constants.h"
#include "engine.h"

namespace OB {

namespace {

void executeTrade(const Field& symbol,
                  const Field& buyTrader,
                  const Field& sellTrader,
                  t_price tradePrice,
                  t_size tradeSize) {
  t_execution exec;

  if (tradeSize == 0) {  // size 0 = already cancelled
    return;
  }

  exec.symbol = symbol;

  exec.price = tradePrice;
  exec.size = tradeSize;

  exec.side = 0;
  exec.trader = buyTrader;
  execution(exec);

  exec.side = 1;
  exec.trader = sellTrader;
  execution(exec);
}
}  // namespace

template <LevelIndex c_index>
BasicOrderBook<c_index>::BasicOrderBook() {
  // Only levels need zeroing: size_/trader_/next_ are only read via a
  // reachable level head, and shard.h's instances lack static zero-init.
  std::memset(bid_.level, 0, sizeof(bid_.level));
  std::memset(ask_.level, 0, sizeof(ask_.level));
  bid_.nTouched = 0;
  ask_.nTouched = 0;
  bid_.index.Reset();
  ask_.index.Reset();
}

template <LevelIndex c_index>
BasicOrderBook<c_index>& BasicOrderBook<c_index>::get() {
  static BasicOrderBook ob;
  return ob;
}

template <LevelIndex c_index>
void BasicOrderBook<c_index>::resetLadder(SideLadder& ladder) {
  // Resets only dirtied levels: 2MB memset would dwarf the ~50 touched.
  const uint32_t n = ladder.nTouched;
  for (uint32_t i = 0; i < n; ++i) {
    ladder.level[ladder.touched[i]] = Level{};
  }
  ladder.nTouched = 0;
  ladder.index.Reset();
}

template <LevelIndex c_index>
void BasicOrderBook<c_index>::initialize() {
  resetLadder(bid_);
  resetLadder(ask_);

  curOrderID_ = 0;
  free_head_ = 0;
}

template <LevelIndex c_index>
void BasicOrderBook<c_index>::InitializeNative(uint32_t max_live_count) {
  ASSUME(max_live_count < static_cast<uint32_t>(kMaxNumOrders));
  initialize();
  // native rests record no touched[] levels
  std::memset(bid_.level, 0, sizeof(bid_.level));
  std::memset(ask_.level, 0, sizeof(ask_.level));
  client_map_.Init(max_live_count);
}

template <LevelIndex c_index>
void BasicOrderBook<c_index>::shutdown() {}

template <LevelIndex c_index>
template <Flow c_flow, Side c_side>
void BasicOrderBook<c_index>::AppendOrder(SideLadder& ladder, t_price price, uint32_t id) {
  Level& lvl = ladder.level[price];
  const uint32_t tail = lvl.tail;
  next_[id] = 0;
  if (tail != 0) {
    next_[tail] = id;
  } else {
    lvl.head = id;
    if constexpr (c_flow == Flow::legacy) ladder.touched[ladder.nTouched++] = price;  // mark for resetLadder
  }
  lvl.tail = id;

  // index
  if constexpr (c_tracked) {
    slot_[id] = price | (c_side == Side::ask ? SLOT_ASK_BIT : 0);
    if (lvl.live++ != 0) return;
  }
  ladder.index.Insert(KeyOf<c_side>(price));
}

template <LevelIndex c_index>
void BasicOrderBook<c_index>::SettleLevel(SideLadder& ladder, Level& lvl, uint32_t key, uint32_t next_head) {
  if constexpr (c_tracked) {
    if (lvl.live == 0) {
      lvl.head = 0;
      lvl.tail = 0;
      ladder.index.Erase(key);
      return;
    }
    lvl.head = next_head;
  } else {
    lvl.head = next_head;
    if (next_head == 0) lvl.tail = 0;
  }
}

template <LevelIndex c_index>
template <Side c_side>
void BasicOrderBook<c_index>::LegacyTaker::Fill(BasicOrderBook& book, uint32_t maker_id, t_price price,
                                                t_size size, bool) {
  if constexpr (c_side == Side::bid) {
    executeTrade(order.symbol, order.trader, book.trader_[maker_id], price, size);
  } else {
    executeTrade(order.symbol, book.trader_[maker_id], order.trader, price, size);
  }
}

template <LevelIndex c_index>
template <typename Sink>
template <Side c_side>
void BasicOrderBook<c_index>::NativeTaker<Sink>::Fill(BasicOrderBook& book, uint32_t maker_id, t_price price,
                                                      t_size size, bool maker_consumed) {
  if (size == 0) return;  // size 0 = already cancelled
  Report report{};
  report.type = ReportType::trade;
  report.sequence = order.sequence;
  report.price = price;
  report.qty = size;
  report.maker_order_id = book.client_id_[maker_id];
  report.taker_order_id = order.client_id;
  sink.Emit(report);
  if (maker_consumed) book.client_map_.Erase(report.maker_order_id);
}

template <LevelIndex c_index>
template <Side c_side, typename Taker>
uint32_t BasicOrderBook<c_index>::Match(Taker& taker, t_price price, uint32_t order_size) {
  constexpr Side c_resting = c_side == Side::bid ? Side::ask : Side::bid;
  SideLadder& book = c_side == Side::bid ? ask_ : bid_;
  Level* const levels = book.level;
  KeyIndex<c_index>& index = book.index;

  // crossing: Next >= limit_key, key 0 = "no level" never crosses
  const uint32_t price_key = KeyOf<c_resting>(price);
  const uint32_t limit_key = price_key != 0 ? price_key : 1;

  for (;;) {
    const uint32_t key = index.template Next<c_resting>(levels, limit_key);
    if (key < limit_key) break;

    const t_price p = KeyOf<c_resting>(key);
    Level& lvl = levels[p];
    uint32_t id = lvl.head;
    while (id != 0) {
      // Opt-in check (nullptr default = no-op). Cancels the resting
      // order instead of matching. No notification path exists for
      // that session: t_execution carries no order id.
      if constexpr (!Taker::c_native) {
        if (s_selfTradeCheck != nullptr && s_selfTradeCheck(taker.order.trader, trader_[id])) {
          if constexpr (c_tracked) lvl.live -= size_[id] != 0;
          size_[id] = 0;
        }
      }
      const uint32_t sz = size_[id];
      if (sz < order_size) {
        taker.template Fill<c_side>(*this, id, p, sz, true);
        order_size -= sz;
        if constexpr (c_tracked) {
          lvl.live -= sz != 0;
          size_[id] = 0;
        }
        const uint32_t consumed = id;
        id = next_[id];
        if constexpr (Taker::c_native) FreeId(consumed);
      } else {
        taker.template Fill<c_side>(*this, id, p, order_size, sz == order_size);
        if (sz > order_size) {
          size_[id] = sz - order_size;
        } else {
          if constexpr (c_tracked) {
            lvl.live -= sz != 0;
            size_[id] = 0;
          }
          const uint32_t consumed = id;
          id = next_[id];
          if constexpr (Taker::c_native) FreeId(consumed);
        }
        if constexpr (Taker::c_native) {
          if (id != 0) prev_[id] = 0;
        }
        SettleLevel(book, lvl, key, id);
        return 0;
      }
    }
    if constexpr (c_tracked) ASSUME(lvl.live == 0);
    SettleLevel(book, lvl, key, 0);
  }
  return order_size;
}

template <LevelIndex c_index>
template <Side c_side>
t_orderid BasicOrderBook<c_index>::Execute(const t_order& order) {
  SideLadder& own = c_side == Side::bid ? bid_ : ask_;
  LegacyTaker taker{order};
  const uint32_t remaining = Match<c_side>(taker, order.price, order.size);

  // taker slot
  const uint32_t id = ++curOrderID_;
  if (remaining == 0) {
    if constexpr (c_tracked) size_[id] = 0;
    return static_cast<t_orderid>(id);
  }

  // rest remainder
  size_[id] = remaining;
  trader_[id] = order.trader;
  AppendOrder<Flow::legacy, c_side>(own, order.price, id);
  return static_cast<t_orderid>(id);
}

template <LevelIndex c_index>
t_orderid BasicOrderBook<c_index>::limit(const t_order& order) {
  const Side side = order.side == 0 ? Side::bid : Side::ask;
  switch (side) {
    case Side::bid: return Execute<Side::bid>(order);
    case Side::ask: return Execute<Side::ask>(order);
  }
  __builtin_unreachable();
}

template <LevelIndex c_index>
template <Side c_side>
void BasicOrderBook<c_index>::ReleaseOrder(SideLadder& ladder, t_price price) {
  Level& lvl = ladder.level[price];
  if (--lvl.live != 0) return;
  SettleLevel(ladder, lvl, KeyOf<c_side>(price), 0);
}

template <LevelIndex c_index>
void BasicOrderBook<c_index>::cancel(t_orderid orderid) {
  // Lazy: entry stays linked in its FIFO, skipped (size 0) during matching.
  if constexpr (!c_tracked) {
    size_[orderid] = 0;
  } else {
    // ids above curOrderID_ carry stale size_ from an earlier run
    if (orderid > curOrderID_ || size_[orderid] == 0) return;
    size_[orderid] = 0;
    const uint32_t slot = slot_[orderid];
    const t_price price = slot & SLOT_PRICE_MASK;
    const Side side = (slot & SLOT_ASK_BIT) != 0 ? Side::ask : Side::bid;
    switch (side) {
      case Side::bid: ReleaseOrder<Side::bid>(bid_, price); return;
      case Side::ask: ReleaseOrder<Side::ask>(ask_, price); return;
    }
  }
}

template <LevelIndex c_index>
bool BasicOrderBook<c_index>::levelHasLive(const SideLadder& ladder, t_price price) const {
  for (uint32_t id = ladder.level[price].head; id != 0; id = next_[id]) {
    if (size_[id] != 0) return true;
  }
  return false;
}

// implicit: best_key is an upper bound on any live key, scan down from it
template <LevelIndex c_index>
template <Side c_side>
t_price BasicOrderBook<c_index>::BestPrice(const SideLadder& ladder) const {
  if constexpr (c_tracked) {
    return KeyOf<c_side>(ladder.index.Max());
  } else {
    for (uint32_t key = ladder.index.Max(); key >= 1; --key) {
      if (levelHasLive(ladder, KeyOf<c_side>(key))) return KeyOf<c_side>(key);
    }
    return KeyOf<c_side>(0);
  }
}

template <LevelIndex c_index>
t_price BasicOrderBook<c_index>::BestBid() const {
  return BestPrice<Side::bid>(bid_);
}

template <LevelIndex c_index>
t_price BasicOrderBook<c_index>::BestAsk() const {
  return BestPrice<Side::ask>(ask_);
}

template <LevelIndex c_index>
uint64_t BasicOrderBook<c_index>::DepthAt(t_price price, uint8_t side) const {
  if (price >= kNumPricePoints) return 0;
  const SideLadder& ladder = side == 0 ? bid_ : ask_;
  uint64_t depth = 0;
  for (uint32_t id = ladder.level[price].head; id != 0; id = next_[id]) {
    depth += size_[id];
  }
  return depth;
}

template <LevelIndex c_index>
template <Side c_side, typename Sink>
uint32_t BasicOrderBook<c_index>::MatchNative(const Order& order, Sink& sink) {
  if (order.qty == 0) return 0;
  NativeTaker<Sink> taker{order, sink};
  return Match<c_side>(taker, order.price, order.qty);
}

template <LevelIndex c_index>
uint32_t BasicOrderBook<c_index>::AllocId() {
  if (free_head_ != 0) {
    const uint32_t id = free_head_;
    free_head_ = next_[id];
    return id;
  }
  if (curOrderID_ + 1 >= static_cast<uint32_t>(kMaxNumOrders)) failLoud("order arena full");
  return ++curOrderID_;
}

template <LevelIndex c_index>
void BasicOrderBook<c_index>::FreeId(uint32_t id) {
  next_[id] = free_head_;
  free_head_ = id;
}

template <LevelIndex c_index>
template <Side c_side>
void BasicOrderBook<c_index>::RestNative(const Order& order, uint32_t qty) {
  SideLadder& ladder = c_side == Side::bid ? bid_ : ask_;
  const uint32_t id = AllocId();
  size_[id] = qty;
  client_id_[id] = order.client_id;
  prev_[id] = ladder.level[order.price].tail;
  AppendOrder<Flow::native, c_side>(ladder, order.price, id);
  client_map_.Insert(order.client_id, id, order.price | (c_side == Side::ask ? SLOT_ASK_BIT : 0));
}

template <LevelIndex c_index>
void BasicOrderBook<c_index>::RemoveResting(const ClientMap::Entry& entry) {
  const uint32_t id = entry.slot;
  const t_price price = entry.price_side & SLOT_PRICE_MASK;
  const bool is_ask = (entry.price_side & SLOT_ASK_BIT) != 0;
  Level& lvl = (is_ask ? ask_ : bid_).level[price];

  // unlink
  const uint32_t prev = prev_[id];
  const uint32_t next = next_[id];
  if (prev != 0) {
    next_[prev] = next;
  } else {
    lvl.head = next;
  }
  if (next != 0) {
    prev_[next] = prev;
  } else {
    lvl.tail = prev;
  }
  FreeId(id);

  if constexpr (c_tracked) {
    switch (is_ask ? Side::ask : Side::bid) {
      case Side::bid: ReleaseOrder<Side::bid>(bid_, price); return;
      case Side::ask: ReleaseOrder<Side::ask>(ask_, price); return;
    }
  }
}

template <LevelIndex c_index>
template <typename Sink>
void BasicOrderBook<c_index>::NewOrder(const Order& order, Sink& sink) {
  ASSUME(order.price >= kMinPrice && order.price < kMaxPrice);
  const uint8_t side = static_cast<uint8_t>(order.side);
  sink.Emit(makeReport(ReportType::order_ack, order.sequence, order.client_id, side, order.price, order.qty));

  uint32_t remaining = 0;
  switch (order.side) {
    case Side::bid: remaining = MatchNative<Side::bid>(order, sink); break;
    case Side::ask: remaining = MatchNative<Side::ask>(order, sink); break;
  }
  if (remaining == 0) return;

  switch (order.tif) {
    case Tif::gtc:
      if (order.side == Side::bid) {
        RestNative<Side::bid>(order, remaining);
      } else {
        RestNative<Side::ask>(order, remaining);
      }
      return;
    case Tif::ioc: break;
  }
  sink.Emit(makeReport(ReportType::cancel_ack, order.sequence, order.client_id, side, order.price, remaining));
}

template <LevelIndex c_index>
template <typename Sink>
void BasicOrderBook<c_index>::Cancel(uint64_t sequence, uint64_t client_id, Sink& sink) {
  ClientMap::Entry* const entry = client_map_.Find(client_id);
  if (entry == nullptr) {
    sink.Emit(makeReport(ReportType::cancel_reject, sequence, client_id, 0, 0, 0));
    return;
  }
  const uint32_t price_side = entry->price_side;
  RemoveResting(*entry);
  client_map_.EraseAt(entry);
  sink.Emit(makeReport(ReportType::cancel_ack, sequence, client_id, (price_side & SLOT_ASK_BIT) != 0,
                       price_side & SLOT_PRICE_MASK, 0));
}

template <LevelIndex c_index>
template <Side c_side, typename Sink>
void BasicOrderBook<c_index>::ModifyOn(const Order& order, Sink& sink) {
  const uint32_t remaining = MatchNative<c_side>(order, sink);
  if (remaining != 0) RestNative<c_side>(order, remaining);
}

template <LevelIndex c_index>
template <typename Sink>
void BasicOrderBook<c_index>::Modify(const Order& order, Sink& sink) {
  ClientMap::Entry* const entry = client_map_.Find(order.client_id);
  if (entry == nullptr || order.price < kMinPrice || order.price >= kMaxPrice) {
    sink.Emit(makeReport(ReportType::modify_reject, order.sequence, order.client_id, 0, 0, 0));
    return;
  }
  RemoveResting(*entry);
  client_map_.EraseAt(entry);

  switch (order.side) {
    case Side::bid: ModifyOn<Side::bid>(order, sink); break;
    case Side::ask: ModifyOn<Side::ask>(order, sink); break;
  }
  sink.Emit(makeReport(ReportType::modify_ack, order.sequence, order.client_id, static_cast<uint8_t>(order.side),
                       order.price, order.qty));
}
}  // namespace OB
