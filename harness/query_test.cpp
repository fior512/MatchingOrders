// Maker-price fills, wide prices, BestBid/BestAsk/DepthAt against OB::OrderBook.

#include <cstdio>
#include <memory>
#include <utility>

#include "order_book.h"
#include "types.h"

namespace {

constexpr t_price WIDE_PRICE = 200000;
constexpr uint8_t BID = 0;
constexpr uint8_t ASK = 1;

t_execution g_execs[16]{};
int g_exec_count = 0;

t_order makeOrder(uint8_t side, t_price price, t_size size) {
  t_order order{};
  order.symbol = Field{'S', 'Y', 'M', ' '};
  order.trader = Field{'T', 'R', 'D', ' '};
  order.side = side;
  order.price = price;
  order.size = size;
  return order;
}

bool check(const char* label, bool cond) {
  printf("  %s: %s\n", cond ? "ok" : "FAIL", label);
  return cond;
}

template <OB::LevelIndex c_index>
std::unique_ptr<OB::BasicOrderBook<c_index>> makeBook() {
  auto book = std::make_unique<OB::BasicOrderBook<c_index>>();
  book->initialize();
  g_exec_count = 0;
  return book;
}

}  // namespace

void execution(t_execution exec) {
  if (g_exec_count < 16) g_execs[g_exec_count] = exec;
  ++g_exec_count;
}

template <OB::LevelIndex c_index>
int runChecks() {
  printf("%s\n", OB::LEVEL_INDEX_RECIPE[size_t(c_index)].name);
  int failures = 0;

  // empty book sentinels
  {
    auto book = makeBook<c_index>();
    failures += !check("empty: BestBid == 0", book->BestBid() == 0);
    failures += !check("empty: BestAsk == kMaxPrice", book->BestAsk() == OB::kMaxPrice);
    failures += !check("empty: DepthAt == 0", book->DepthAt(100, BID) == 0 && book->DepthAt(100, ASK) == 0);
  }

  // wide price, resting + matching, both sides
  {
    auto book = makeBook<c_index>();
    book->limit(makeOrder(ASK, WIDE_PRICE, 10));
    failures += !check("wide: ask rests", book->BestAsk() == WIDE_PRICE && book->DepthAt(WIDE_PRICE, ASK) == 10);
    book->limit(makeOrder(BID, WIDE_PRICE, 4));
    failures += !check("wide: buy matches ask", g_exec_count == 2 && g_execs[0].price == WIDE_PRICE && g_execs[0].size == 4);
    failures += !check("wide: partial fill depth", book->DepthAt(WIDE_PRICE, ASK) == 6);
    g_exec_count = 0;
    book->limit(makeOrder(BID, WIDE_PRICE, 20));
    failures += !check("wide: sweep fills 6", g_exec_count == 2 && g_execs[0].size == 6);
    failures += !check("wide: remainder rests as bid", book->BestBid() == WIDE_PRICE && book->DepthAt(WIDE_PRICE, BID) == 14);
    failures += !check("wide: ask side empty", book->BestAsk() == OB::kMaxPrice);
    g_exec_count = 0;
    book->limit(makeOrder(ASK, WIDE_PRICE, 14));
    failures += !check("wide: sell matches bid", g_exec_count == 2 && g_execs[0].size == 14);
    failures += !check("wide: book empty", book->BestBid() == 0 && book->BestAsk() == OB::kMaxPrice);
  }

  // top usable price
  {
    auto book = makeBook<c_index>();
    book->limit(makeOrder(ASK, OB::kMaxPrice - 1, 5));
    failures += !check("max usable ask rests", book->BestAsk() == OB::kMaxPrice - 1);
    book->limit(makeOrder(BID, OB::kMaxPrice - 1, 5));
    failures += !check("max usable ask matches", g_exec_count == 2 && book->BestAsk() == OB::kMaxPrice);
  }

  // maker price: buy lifts cheaper ask
  {
    auto book = makeBook<c_index>();
    book->limit(makeOrder(ASK, 100, 5));
    book->limit(makeOrder(BID, 105, 5));
    failures += !check("maker price: buy fills at resting ask 100", g_exec_count == 2 && g_execs[0].price == 100 && g_execs[1].price == 100);
  }

  // maker price: sell hits higher bid
  {
    auto book = makeBook<c_index>();
    book->limit(makeOrder(BID, 105, 5));
    book->limit(makeOrder(ASK, 100, 5));
    failures += !check("maker price: sell fills at resting bid 105", g_exec_count == 2 && g_execs[0].price == 105 && g_execs[1].price == 105);
  }

  // maker price across levels
  {
    auto book = makeBook<c_index>();
    book->limit(makeOrder(ASK, 100, 2));
    book->limit(makeOrder(ASK, 101, 2));
    book->limit(makeOrder(BID, 110, 4));
    failures += !check("maker price: sweep prints 100 then 101", g_exec_count == 4 && g_execs[0].price == 100 && g_execs[2].price == 101);
  }

  // cancel whole best level: no phantom
  {
    auto book = makeBook<c_index>();
    book->limit(makeOrder(BID, 100, 5));
    const t_orderid best_bid_id = book->limit(makeOrder(BID, 101, 5));
    const t_orderid best_bid_id2 = book->limit(makeOrder(BID, 101, 7));
    book->limit(makeOrder(ASK, 110, 5));
    const t_orderid best_ask_id = book->limit(makeOrder(ASK, 109, 5));
    failures += !check("cancel: best bid 101 depth 12", book->BestBid() == 101 && book->DepthAt(101, BID) == 12);
    book->cancel(best_bid_id);
    failures += !check("cancel: partial level depth 7", book->BestBid() == 101 && book->DepthAt(101, BID) == 7);
    book->cancel(best_bid_id2);
    failures += !check("cancel: best bid falls to 100", book->BestBid() == 100 && book->DepthAt(101, BID) == 0);
    book->cancel(best_ask_id);
    failures += !check("cancel: best ask falls to 110", book->BestAsk() == 110 && book->DepthAt(109, ASK) == 0);
  }

  // cancel everything: sentinels
  {
    auto book = makeBook<c_index>();
    const t_orderid bid_id = book->limit(makeOrder(BID, WIDE_PRICE, 5));
    const t_orderid ask_id = book->limit(makeOrder(ASK, WIDE_PRICE + 10, 5));
    book->cancel(bid_id);
    book->cancel(ask_id);
    failures += !check("cancel all: sentinels", book->BestBid() == 0 && book->BestAsk() == OB::kMaxPrice);
  }

  // partial fill depth
  {
    auto book = makeBook<c_index>();
    book->limit(makeOrder(BID, 100, 10));
    book->limit(makeOrder(BID, 100, 10));
    book->limit(makeOrder(ASK, 100, 15));
    failures += !check("partial: bid depth 5", book->DepthAt(100, BID) == 5 && book->BestBid() == 100);
  }

  // reinitialize resets wide levels
  {
    auto book = makeBook<c_index>();
    book->limit(makeOrder(ASK, WIDE_PRICE, 10));
    book->limit(makeOrder(BID, 50, 10));
    book->initialize();
    failures += !check("reinit: levels cleared", book->BestBid() == 0 && book->BestAsk() == OB::kMaxPrice && book->DepthAt(WIDE_PRICE, ASK) == 0);
  }

  return failures;
}

template <size_t... idx>
int runAll(std::index_sequence<idx...>) {
  return (runChecks<static_cast<OB::LevelIndex>(idx)>() + ...);
}

int main() {
  const int failures = runAll(std::make_index_sequence<size_t(OB::LevelIndex::count)>{});
  printf(failures == 0 ? "PASS\n" : "%d check(s) failed\n", failures);
  return failures == 0 ? 0 : 1;
}
