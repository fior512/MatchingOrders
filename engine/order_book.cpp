#include "order_book.h"

#include <cstring>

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

OrderBook::OrderBook() {
  // Only levels need zeroing: size_/trader_/next_ are only read via a
  // reachable level head, and shard.h's instances lack static zero-init.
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
  // Resets only dirtied levels: 512KB memset would dwarf the ~50 touched.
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
    next_[tail] = id;
  } else {
    lvl.head = id;
    ladder.touched[ladder.nTouched++] = price;  // mark for resetLadder
  }
  lvl.tail = id;
}

t_orderid OrderBook::limit(const t_order& order) {
  const t_price price = order.price;
  t_size orderSize = order.size;
  const Field& symbol = order.symbol;
  const Field& trader = order.trader;

  if (order.side == 0) {  // buy: match against ask ladder
    // Local copy: stores below would otherwise force a member reload
    // every iteration.
    uint32_t p = askMin_;
    if (price >= p) {
      Level* const levels = ask_.level;
      for (;;) {
        if (p >= kMaxPrice) break;
        Level& lvl = levels[p];
        uint32_t id = lvl.head;
        while (id != 0) {
          // Opt-in check (nullptr default = no-op). Cancels the resting
          // order instead of matching. No notification path exists for
          // that session: t_execution carries no order id.
          if (s_selfTradeCheck != nullptr &&
              s_selfTradeCheck(trader, trader_[id])) {
            size_[id] = 0;
          }
          const uint32_t sz = size_[id];
          if (sz < orderSize) {
            executeTrade(symbol, trader, trader_[id], price, sz);
            orderSize -= sz;
            id = next_[id];
          } else {
            executeTrade(symbol, trader, trader_[id], price, orderSize);
            if (sz > orderSize) {
              size_[id] = sz - orderSize;
            } else {
              id = next_[id];
            }
            lvl.head = id;
            if (id == 0) lvl.tail = 0;
            askMin_ = static_cast<t_price>(p);
            return static_cast<t_orderid>(++curOrderID_);
          }
        }
        lvl.head = 0;
        lvl.tail = 0;
        ++p;
        if (price < p) break;
      }
      askMin_ = static_cast<t_price>(p);
    }

    // Unfilled remainder rests on the bid side.
    const uint32_t id = ++curOrderID_;
    size_[id] = static_cast<uint32_t>(orderSize);
    trader_[id] = trader;
    appendOrder(bid_, price, id);
    if (bidMax_ < price) bidMax_ = price;
    return static_cast<t_orderid>(id);

  } else {  // sell: match against bid ladder
    int p = bidMax_;
    if (price <= p) {
      Level* const levels = bid_.level;
      for (;;) {
        if (p < kMinPrice) break;
        Level& lvl = levels[p];
        uint32_t id = lvl.head;
        while (id != 0) {
          // Self-trade prevention: see buy-side branch above.
          if (s_selfTradeCheck != nullptr &&
              s_selfTradeCheck(trader, trader_[id])) {
            size_[id] = 0;
          }
          const uint32_t sz = size_[id];
          if (sz < orderSize) {
            executeTrade(symbol, trader_[id], trader, price, sz);
            orderSize -= sz;
            id = next_[id];
          } else {
            executeTrade(symbol, trader_[id], trader, price, orderSize);
            if (sz > orderSize) {
              size_[id] = sz - orderSize;
            } else {
              id = next_[id];
            }
            lvl.head = id;
            if (id == 0) lvl.tail = 0;
            bidMax_ = static_cast<t_price>(p);
            return static_cast<t_orderid>(++curOrderID_);
          }
        }
        lvl.head = 0;
        lvl.tail = 0;
        --p;
        if (price > p) break;
      }
      bidMax_ = static_cast<t_price>(p);
    }

    // Unfilled remainder rests on the ask side.
    const uint32_t id = ++curOrderID_;
    size_[id] = static_cast<uint32_t>(orderSize);
    trader_[id] = trader;
    appendOrder(ask_, price, id);
    if (askMin_ > price) askMin_ = price;
    return static_cast<t_orderid>(id);
  }
}

void OrderBook::cancel(t_orderid orderid) {
  // Lazy: entry stays linked in its FIFO, skipped (size 0) during matching.
  size_[orderid] = 0;
}
}  // namespace OB
