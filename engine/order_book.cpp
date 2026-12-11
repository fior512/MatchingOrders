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
}

template <LevelIndex c_index>
void BasicOrderBook<c_index>::shutdown() {}

template <LevelIndex c_index>
template <Side c_side>
void BasicOrderBook<c_index>::AppendOrder(SideLadder& ladder, t_price price, uint32_t id) {
  Level& lvl = ladder.level[price];
  const uint32_t tail = lvl.tail;
  next_[id] = 0;
  if (tail != 0) {
    next_[tail] = id;
  } else {
    lvl.head = id;
    ladder.touched[ladder.nTouched++] = price;  // mark for resetLadder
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
t_orderid BasicOrderBook<c_index>::Execute(const t_order& order) {
  constexpr Side c_resting = c_side == Side::bid ? Side::ask : Side::bid;
  SideLadder& book = c_side == Side::bid ? ask_ : bid_;
  SideLadder& own = c_side == Side::bid ? bid_ : ask_;

  const t_price price = order.price;
  t_size orderSize = order.size;
  const Field& symbol = order.symbol;
  const Field& trader = order.trader;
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
      if (s_selfTradeCheck != nullptr && s_selfTradeCheck(trader, trader_[id])) {
        if constexpr (c_tracked) lvl.live -= size_[id] != 0;
        size_[id] = 0;
      }
      const uint32_t sz = size_[id];
      if (sz < orderSize) {
        if constexpr (c_side == Side::bid) {
          executeTrade(symbol, trader, trader_[id], p, sz);
        } else {
          executeTrade(symbol, trader_[id], trader, p, sz);
        }
        orderSize -= sz;
        if constexpr (c_tracked) {
          lvl.live -= sz != 0;
          size_[id] = 0;
        }
        id = next_[id];
      } else {
        if constexpr (c_side == Side::bid) {
          executeTrade(symbol, trader, trader_[id], p, orderSize);
        } else {
          executeTrade(symbol, trader_[id], trader, p, orderSize);
        }
        if (sz > orderSize) {
          size_[id] = sz - orderSize;
        } else {
          if constexpr (c_tracked) {
            lvl.live -= sz != 0;
            size_[id] = 0;
          }
          id = next_[id];
        }
        SettleLevel(book, lvl, key, id);

        // taker fully filled
        const uint32_t taker_id = ++curOrderID_;
        if constexpr (c_tracked) size_[taker_id] = 0;
        return static_cast<t_orderid>(taker_id);
      }
    }
    if constexpr (c_tracked) ASSUME(lvl.live == 0);
    SettleLevel(book, lvl, key, 0);
  }

  // unfilled remainder rests on own side
  const uint32_t id = ++curOrderID_;
  size_[id] = static_cast<uint32_t>(orderSize);
  trader_[id] = trader;
  if constexpr (c_tracked) {
    if (orderSize == 0) return static_cast<t_orderid>(id);
  }
  AppendOrder<c_side>(own, price, id);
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

template class BasicOrderBook<LevelIndex::flat_scan>;
template class BasicOrderBook<LevelIndex::bitmap3>;
template class BasicOrderBook<LevelIndex::sorted_vector>;
template class BasicOrderBook<LevelIndex::root_range>;
template class BasicOrderBook<LevelIndex::rbtree>;
template class BasicOrderBook<LevelIndex::root_eytzinger>;
template class BasicOrderBook<LevelIndex::root_eytzinger_prefetch>;
template class BasicOrderBook<LevelIndex::root_tern_global>;
template class BasicOrderBook<LevelIndex::root_tern_subtree>;
template class BasicOrderBook<LevelIndex::root_tern_global_branchy>;
template class BasicOrderBook<LevelIndex::root_stree16>;
}  // namespace OB
