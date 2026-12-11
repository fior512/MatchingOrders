// Hand-built scenarios: both adapters must report the same fills.

#include <cstdio>

#include "book_kind.h"
#include "gate.h"

namespace {

struct Scenario {
  const char* name;
  std::vector<Event> events;
};

template <Book c_book>
FillSink runScenario(const Scenario& scenario) {
  Adapter<c_book> adapter(0, 16);
  for (const Event& event : scenario.events) apply(adapter, event);
  return adapter.Fills();
}

}  // namespace

int main() {
  const std::vector<Scenario> scenarios = {
      {"improve",
       {{0, 5, 100, EventKind::add, Side::sell},
        {1, 8, 102, EventKind::add, Side::buy}}},
      {"sweep",
       {{0, 3, 100, EventKind::add, Side::sell},
        {1, 3, 101, EventKind::add, Side::sell},
        {2, 5, 101, EventKind::taker, Side::buy}}},
      {"cancel_then_cross",
       {{0, 3, 100, EventKind::add, Side::sell},
        {0, 0, 0, EventKind::cancel, Side::buy},
        {1, 3, 100, EventKind::taker, Side::buy}}},
      {"leftover_cancelled",
       {{0, 2, 100, EventKind::add, Side::sell},
        {1, 5, 100, EventKind::taker, Side::buy},
        {2, 5, 100, EventKind::taker, Side::sell}}},
      {"fifo",
       {{0, 2, 100, EventKind::add, Side::buy},
        {1, 2, 100, EventKind::add, Side::buy},
        {2, 3, 99, EventKind::add, Side::sell},
        {3, 3, 100, EventKind::taker, Side::sell}}},
      {"maker_price_buy",
       {{0, 5, 100, EventKind::add, Side::sell},
        {1, 5, 105, EventKind::taker, Side::buy}}},
      {"maker_price_sell",
       {{0, 5, 105, EventKind::add, Side::buy},
        {1, 5, 100, EventKind::taker, Side::sell}}},
      {"wide_price",
       {{0, 5, 200000, EventKind::add, Side::sell},
        {1, 5, 200000, EventKind::taker, Side::buy},
        {2, 4, 200000, EventKind::add, Side::buy},
        {3, 4, 199000, EventKind::taker, Side::sell}}},
  };

  int failed = 0;
  for (const Scenario& scenario : scenarios) {
    const FillSink lhs = runScenario<Book::quantcup>(scenario);
    const FillSink rhs = runScenario<Book::liquibook>(scenario);
    const bool ok = lhs.hash == rhs.hash && lhs.fill_count == rhs.fill_count &&
                    lhs.share_count == rhs.share_count;
    std::printf("%-20s %s fills %llu shares %llu\n", scenario.name,
                ok ? "ok" : "FAIL", static_cast<unsigned long long>(lhs.fill_count),
                static_cast<unsigned long long>(lhs.share_count));
    failed += ok ? 0 : 1;
  }
  return failed == 0 ? 0 : 1;
}
