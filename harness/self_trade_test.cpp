// Tests OrderBook::setSelfTradeCheck(), this repo's own extension, not the QuantCup contract.
// So it goes straight at OB::OrderBook instead of engine.h's limit/cancel/init API.

#include <cstdio>
#include <cstring>
#include <memory>

#include "order_book.h"
#include "types.h"

namespace {

int gExecCount = 0;
t_execution
    gExecs[8]{};  // executeTrade() reports buy side then sell side, per trade

Field field(const char* s) {
  Field f{};
  std::memcpy(f.data(), s, 4);
  return f;
}

bool sameTrader(const Field& a, const Field& b) { return a == b; }

t_order makeOrder(const char* trader,
                  uint8_t side,
                  t_price price,
                  t_size size) {
  t_order o{};
  o.symbol = field("SYM ");
  o.trader = field(trader);
  o.side = side;
  o.price = price;
  o.size = size;
  return o;
}

bool check(const char* label, bool cond) {
  printf("  %s: %s\n", cond ? "ok" : "FAIL", label);
  return cond;
}

}  // namespace


void execution(t_execution exec) {
  if (gExecCount < 8) gExecs[gExecCount] = exec;
  ++gExecCount;
}


int main() {
  printf(
      "Self-trade prevention "
      "correctness\n----------------------------------\n");
  int failures = 0;

  // Hook disabled: same trader crosses normally, existing behavior all other tests depend on.
  {
    auto bookPtr = std::make_unique<OB::OrderBook>();
    OB::OrderBook& book = *bookPtr;
    book.initialize();
    gExecCount = 0;
    book.limit(makeOrder("AAA ", 0, 100, 10));  // resting bid, trader AAA
    book.limit(makeOrder("AAA ", 1, 100, 10));  // crossing ask, same trader AAA
    failures += !check("hook disabled: same-trader cross still fills (2 execs)",
                       gExecCount == 2);
  }

  // Hook enabled: same trader must not cross.
  {
    auto bookPtr = std::make_unique<OB::OrderBook>();
    OB::OrderBook& book = *bookPtr;
    book.initialize();
    OB::OrderBook::setSelfTradeCheck(sameTrader);
    gExecCount = 0;
    book.limit(makeOrder("AAA ", 0, 100, 10));  // resting bid, trader AAA
    book.limit(makeOrder("AAA ", 1, 100, 10));  // crossing ask, same trader
    failures += !check("hook enabled: same-trader cross produces 0 execs",
                       gExecCount == 0);
    // Self-trade-cancelled bid never filled, so the ask now rests.
    // A different trader crossing at the same price should still fill against it.
    gExecCount = 0;
    book.limit(
        makeOrder("BBB ", 0, 100, 10));  // crossing bid, different trader BBB
    failures += !check(
        "hook enabled: different-trader order still crosses the rested ask",
        gExecCount == 2);
  }

  // Hook enabled: different traders still cross normally.
  {
    auto bookPtr = std::make_unique<OB::OrderBook>();
    OB::OrderBook& book = *bookPtr;
    book.initialize();
    OB::OrderBook::setSelfTradeCheck(sameTrader);
    gExecCount = 0;
    book.limit(makeOrder("AAA ", 0, 100, 10));  // resting bid, trader AAA
    book.limit(
        makeOrder("BBB ", 1, 100, 10));  // crossing ask, different trader BBB
    failures +=
        !check("hook enabled: different-trader cross fills normally (2 execs)",
               gExecCount == 2);
  }

  // Hook enabled: self-trade candidate skipped, fills against next FIFO entry instead.
  {
    auto bookPtr = std::make_unique<OB::OrderBook>();
    OB::OrderBook& book = *bookPtr;
    book.initialize();
    OB::OrderBook::setSelfTradeCheck(sameTrader);
    book.limit(makeOrder("AAA ", 0, 100, 10));  // 1st in FIFO, trader AAA
    book.limit(makeOrder("BBB ", 0, 100, 10));  // 2nd in FIFO, trader BBB
    gExecCount = 0;
    book.limit(makeOrder("AAA ", 1, 100, 10));  // crossing ask, trader AAA
    failures += !check(
        "hook enabled: skips self-trade, fills against next FIFO entry (2 "
        "execs)",
        gExecCount == 2);
    // executeTrade() reports buy side first: gExecs[0] must be BBB, not the
    // self-trade-cancelled AAA entry.
    failures +=
        !check("hook enabled: fill is against BBB, not AAA",
               gExecCount >= 1 &&
                   std::memcmp(gExecs[0].trader.data(), "BBB ", 4) == 0);
  }

  OB::OrderBook::setSelfTradeCheck(nullptr);  // leave global state clean

  printf("----------------------------------\n");
  if (failures == 0) {
    printf("PASS\n");
    return 0;
  }
  printf("%d check(s) failed\n", failures);
  return 1;
}
