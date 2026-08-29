// Correctness check for OrderBook::setSelfTradeCheck() (engine/order_book.h).
// Not routed through engine.h's required API (limit()/cancel()/init()):
// the hook is this repo's own extension, not part of the QuantCup
// contract, so it's exercised directly against OB::OrderBook the same way
// sharding/bench.cpp and liquidity_bench.cpp already do.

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

  // Part 1: hook disabled (default) - same trader crosses normally. This
  // is the existing behavior every test.cpp/bench_*/score.cpp case
  // depends on; must stay unchanged.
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

  // Part 2: hook enabled - same trader must NOT cross.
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
    // The self-trade-cancelled bid never filled, so the incoming ask
    // itself now rests (nothing left to match against at this level).
    // A 3rd order from a DIFFERENT trader, crossing at the same price,
    // should fill against that resting ask normally.
    gExecCount = 0;
    book.limit(
        makeOrder("BBB ", 0, 100, 10));  // crossing bid, different trader BBB
    failures += !check(
        "hook enabled: different-trader order still crosses the rested ask",
        gExecCount == 2);
  }

  // Part 3: hook enabled - different traders still cross normally.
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

  // Part 4: hook enabled - self-trade candidate skipped, order still
  // fills against the NEXT resting order in the FIFO from a different
  // trader at the same price.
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
    // executeTrade() reports the buy side first: gExecs[0] is the resting
    // bid's own report, must be BBB (the 2nd, non-self FIFO entry), not
    // AAA (the 1st entry, cancelled by self-trade prevention).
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
