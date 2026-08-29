#include "order_book.h"

#include <cstring>

#include "constants.h"
#include "engine.h"

namespace OB {

namespace {

/* Report trade execution */
void executeTrade(const Field& symbol,
                  const Field& buyTrader,
                  const Field& sellTrader,
                  t_price tradePrice,
                  t_size tradeSize) {
  t_execution exec;

  if (tradeSize == 0) { /* Skip orders that have been cancelled */
    return;
  }

  exec.symbol = symbol;

  exec.price = tradePrice;
  exec.size = tradeSize;

  exec.side = 0;
  exec.trader = buyTrader;
  execution(exec); /* Report the buy-side trade */

  exec.side = 1;
  exec.trader = sellTrader;
  execution(exec); /* Report the sell-side trade */
}
}  // namespace

OrderBook::OrderBook() {
  /* size_/trader_/next_ are only ever read for an id reachable from a
     level's head, and every level starts empty (head == 0), so only the
     levels themselves (and nTouched) need zeroing here, not the full
     order arena. get()'s single instance is a function-local static, so
     this runs on top of storage that's already zero (static storage
     duration zero-inits before the constructor body). shard.h's instances
     have automatic/dynamic storage, where that guarantee doesn't hold, so
     this makes a fresh OrderBook safe to use either way. */
  std::memset(bid_.level, 0, sizeof(bid_.level));
  std::memset(ask_.level, 0, sizeof(ask_.level));
  bid_.nTouched = 0;
  ask_.nTouched = 0;
}

OrderBook& OrderBook::get() {
  static OrderBook ob;
  return ob;
}

OrderBook::SelfTradeCheck OrderBook::s_selfTradeCheck = nullptr;

void OrderBook::resetLadder(SideLadder& ladder) {
  /* Reset only the levels dirtied by the previous run, then forget the touch
     list. This replaces a 512 KB memset with a handful of stores: the feed
     only ever touches ~50 distinct price levels. */
  const uint32_t n = ladder.nTouched;
  for (uint32_t i = 0; i < n; ++i) {
    Level& lvl = ladder.level[ladder.touched[i]];
    lvl.head = 0;
    lvl.tail = 0;
  }
  ladder.nTouched = 0;
}

void OrderBook::initialize() {
  resetLadder(bid_);
  resetLadder(ask_);

  curOrderID_ = 0;
  askMin_ = kMaxPrice;
  bidMax_ = kMinPrice;
}

void OrderBook::shutdown() {}

void OrderBook::appendOrder(SideLadder& ladder, t_price price, uint32_t id) {
  Level& lvl = ladder.level[price];
  const uint32_t tail = lvl.tail;
  next_[id] = 0;
  if (tail != 0) {
    next_[tail] = id; /* append after the current tail */
  } else {
    lvl.head = id;                             /* first order at this price */
    ladder.touched[ladder.nTouched++] = price; /* level to reset next run */
  }
  lvl.tail = id;
}

t_orderid OrderBook::limit(const t_order& order) {
  const t_price price = order.price;
  t_size orderSize = order.size;
  const Field& symbol = order.symbol;
  const Field& trader = order.trader;

  if (order.side == 0) { /* Buy order: match against the ask ladder */
    /* askMin_ is carried in a local across the level walk: the stores into
       the ladder and the arena below would otherwise force the compiler to
       reload the member on every iteration. */
    uint32_t p = askMin_;
    if (price >= p) {
      Level* const levels = ask_.level;
      for (;;) {
        if (p >= kMaxPrice) break; /* no ladder slot left */
        Level& lvl = levels[p];
        uint32_t id = lvl.head;
        while (id != 0) {
          /* Self-trade prevention, opt-in (s_selfTradeCheck defaults to
             nullptr - every existing caller unaffected). Cancel the
             resting order instead of matching it: size 0, lazy-cancelled
             exactly like an explicit cancel(), skipped below the same way
             (executeTrade no-ops on size 0). No notification path exists
             for the affected session (t_execution carries no order id,
             see gateway_wire.h's ExecutionMsg comment) - a real gap, not
             hidden. */
          if (s_selfTradeCheck != nullptr &&
              s_selfTradeCheck(trader, trader_[id])) {
            size_[id] = 0;
          }
          const uint32_t sz = size_[id];
          if (sz < orderSize) {
            /* Book entry fully consumed by this order */
            executeTrade(symbol, trader, trader_[id], price, sz);
            orderSize -= sz;
            id = next_[id];
          } else {
            /* Incoming order fully filled at this entry */
            executeTrade(symbol, trader, trader_[id], price, orderSize);
            if (sz > orderSize) {
              size_[id] = sz - orderSize; /* entry stays, partially filled */
            } else {
              id = next_[id]; /* entry fully consumed */
            }
            lvl.head = id;
            if (id == 0) lvl.tail = 0;
            askMin_ = static_cast<t_price>(p);
            return static_cast<t_orderid>(++curOrderID_);
          }
        }
        /* We have exhausted all orders at this price point. Move on to
           the next price level. */
        lvl.head = 0;
        lvl.tail = 0;
        ++p;
        if (price < p) break;
      }
      askMin_ = static_cast<t_price>(p);
    }

    /* Remainder rests on the bid side */
    const uint32_t id = ++curOrderID_;
    size_[id] = static_cast<uint32_t>(orderSize);
    trader_[id] = trader;
    appendOrder(bid_, price, id);
    if (bidMax_ < price) bidMax_ = price;
    return static_cast<t_orderid>(id);

  } else { /* Sell order: match against the bid ladder */
    int p = bidMax_;
    if (price <= p) {
      Level* const levels = bid_.level;
      for (;;) {
        if (p < kMinPrice) break; /* no ladder slot left */
        Level& lvl = levels[p];
        uint32_t id = lvl.head;
        while (id != 0) {
          /* Self-trade prevention: see the buy-side branch's comment above. */
          if (s_selfTradeCheck != nullptr &&
              s_selfTradeCheck(trader, trader_[id])) {
            size_[id] = 0;
          }
          const uint32_t sz = size_[id];
          if (sz < orderSize) {
            /* Book entry fully consumed by this order */
            executeTrade(symbol, trader_[id], trader, price, sz);
            orderSize -= sz;
            id = next_[id];
          } else {
            /* Incoming order fully filled at this entry */
            executeTrade(symbol, trader_[id], trader, price, orderSize);
            if (sz > orderSize) {
              size_[id] = sz - orderSize; /* entry stays, partially filled */
            } else {
              id = next_[id]; /* entry fully consumed */
            }
            lvl.head = id;
            if (id == 0) lvl.tail = 0;
            bidMax_ = static_cast<t_price>(p);
            return static_cast<t_orderid>(++curOrderID_);
          }
        }
        /* We have exhausted all orders at this price point. Move on to
           the next price level. */
        lvl.head = 0;
        lvl.tail = 0;
        --p;
        if (price > p) break;
      }
      bidMax_ = static_cast<t_price>(p);
    }

    /* Remainder rests on the ask side */
    const uint32_t id = ++curOrderID_;
    size_[id] = static_cast<uint32_t>(orderSize);
    trader_[id] = trader;
    appendOrder(ask_, price, id);
    if (askMin_ > price) askMin_ = price;
    return static_cast<t_orderid>(id);
  }
}

void OrderBook::cancel(t_orderid orderid) {
  /* Lazy cancellation: the entry stays linked in its FIFO and is skipped
     (size 0) during matching. One store, exactly like the old layout. */
  size_[orderid] = 0;
}
}  // namespace OB
