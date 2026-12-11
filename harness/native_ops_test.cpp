// Native ops (NewOrder/Cancel/Modify + reports + client id map) on every LevelIndex,
// directed cases plus differential fuzz against a linear-scan reference.

#include <signal.h>
#include <sys/wait.h>
#include <unistd.h>

#include <cstdio>
#include <cstring>
#include <memory>
#include <random>
#include <unordered_map>
#include <utility>
#include <vector>

#include "order_book_impl.h"

namespace {

using OB::Order;
using OB::Report;
using OB::ReportType;
using OB::Side;
using OB::Tif;

constexpr uint32_t MAX_LIVE_COUNT = 64;

struct VectorSink {
  std::vector<Report> reports;
  void Emit(const Report& report) { reports.push_back(report); }
};

bool check(const char* label, bool cond) {
  printf("  %s: %s\n", cond ? "ok" : "FAIL", label);
  return cond;
}

Order makeOrder(uint64_t sequence, uint64_t client_id, Side side, t_price price, uint32_t qty, Tif tif = Tif::gtc) {
  return Order{sequence, client_id, price, qty, side, tif};
}

bool isReport(const Report& report, ReportType type, uint64_t sequence, uint64_t order_id, int64_t price,
              uint32_t qty) {
  return report.type == type && report.sequence == sequence && report.order_id == order_id &&
         report.price == price && report.qty == qty;
}

bool isTrade(const Report& report, uint64_t sequence, uint64_t maker, uint64_t taker, int64_t price, uint32_t qty) {
  return report.type == ReportType::trade && report.sequence == sequence && report.maker_order_id == maker &&
         report.taker_order_id == taker && report.price == price && report.qty == qty;
}

template <OB::LevelIndex c_index>
std::unique_ptr<OB::BasicOrderBook<c_index>> makeBook() {
  auto book = std::make_unique<OB::BasicOrderBook<c_index>>();
  book->InitializeNative(MAX_LIVE_COUNT);
  return book;
}

template <OB::LevelIndex c_index>
int directedChecks() {
  int failures = 0;

  // gtc rests, ack only
  {
    auto book = makeBook<c_index>();
    VectorSink sink;
    book->NewOrder(makeOrder(1, 7, Side::bid, 100, 5), sink);
    failures += !check("gtc: one order_ack", sink.reports.size() == 1 &&
                                                 isReport(sink.reports[0], ReportType::order_ack, 1, 7, 100, 5));
    failures += !check("gtc: rests", book->BestBid() == 100 && book->DepthAt(100, 0) == 5);
  }

  // ioc residual dropped and reported
  {
    auto book = makeBook<c_index>();
    VectorSink sink;
    book->NewOrder(makeOrder(1, 1, Side::ask, 100, 3), sink);
    sink.reports.clear();
    book->NewOrder(makeOrder(2, 2, Side::bid, 101, 10, Tif::ioc), sink);
    failures += !check("ioc: ack, trade at maker price, cancel_ack residual",
                       sink.reports.size() == 3 && sink.reports[0].type == ReportType::order_ack &&
                           isTrade(sink.reports[1], 2, 1, 2, 100, 3) &&
                           isReport(sink.reports[2], ReportType::cancel_ack, 2, 2, 101, 7) &&
                           sink.reports[2].side == 0);
    failures += !check("ioc: residual not resting", book->BestBid() == 0 && book->BestAsk() == OB::kMaxPrice);
    sink.reports.clear();
    book->Cancel(3, 2, sink);
    failures += !check("ioc: id not cancellable", sink.reports.size() == 1 &&
                                                      isReport(sink.reports[0], ReportType::cancel_reject, 3, 2, 0, 0));
  }

  // ioc without liquidity
  {
    auto book = makeBook<c_index>();
    VectorSink sink;
    book->NewOrder(makeOrder(1, 1, Side::bid, 100, 4, Tif::ioc), sink);
    failures += !check("ioc: no liquidity -> ack + cancel_ack qty 4",
                       sink.reports.size() == 2 && isReport(sink.reports[1], ReportType::cancel_ack, 1, 1, 100, 4));
  }

  // cancel ack, reject unknown, reject twice
  {
    auto book = makeBook<c_index>();
    VectorSink sink;
    book->NewOrder(makeOrder(1, 10, Side::ask, 105, 5), sink);
    sink.reports.clear();
    book->Cancel(2, 10, sink);
    failures += !check("cancel: ack with resting side/price", sink.reports.size() == 1 &&
                                                                isReport(sink.reports[0], ReportType::cancel_ack, 2, 10, 105, 0) &&
                                                                sink.reports[0].side == 1);
    failures += !check("cancel: book empty", book->BestAsk() == OB::kMaxPrice && book->DepthAt(105, 1) == 0);
    sink.reports.clear();
    book->Cancel(3, 10, sink);
    book->Cancel(4, 999, sink);
    failures += !check("cancel: rejects (cancelled, unknown)",
                       sink.reports.size() == 2 && isReport(sink.reports[0], ReportType::cancel_reject, 3, 10, 0, 0) &&
                           isReport(sink.reports[1], ReportType::cancel_reject, 4, 999, 0, 0));
    sink.reports.clear();
    Order stale = makeOrder(5, 10, Side::ask, 105, 5);
    book->Modify(stale, sink);
    failures += !check("modify: reject cancelled id", sink.reports.size() == 1 &&
                                                          isReport(sink.reports[0], ReportType::modify_reject, 5, 10, 0, 0));
  }

  // filled ids rejected, then reusable
  {
    auto book = makeBook<c_index>();
    VectorSink sink;
    book->NewOrder(makeOrder(1, 20, Side::ask, 100, 5), sink);
    book->NewOrder(makeOrder(2, 21, Side::bid, 100, 5), sink);
    sink.reports.clear();
    book->Cancel(3, 20, sink);
    book->Modify(makeOrder(4, 20, Side::ask, 100, 5), sink);
    failures += !check("filled maker: cancel + modify rejected",
                       sink.reports.size() == 2 && sink.reports[0].type == ReportType::cancel_reject &&
                           sink.reports[1].type == ReportType::modify_reject);
    sink.reports.clear();
    book->Cancel(5, 21, sink);
    failures += !check("filled taker never rested: cancel rejected",
                       sink.reports.size() == 1 && sink.reports[0].type == ReportType::cancel_reject);
    sink.reports.clear();
    book->NewOrder(makeOrder(6, 20, Side::bid, 90, 2), sink);
    book->Cancel(7, 20, sink);
    failures += !check("id reuse after fill", sink.reports.size() == 2 && sink.reports[1].type == ReportType::cancel_ack &&
                                                   sink.reports[1].price == 90);
    sink.reports.clear();
    book->NewOrder(makeOrder(8, 20, Side::ask, 120, 2), sink);
    book->Cancel(9, 20, sink);
    book->NewOrder(makeOrder(10, 20, Side::ask, 121, 3), sink);
    failures += !check("id reuse after cancel", book->BestAsk() == 121 && book->DepthAt(120, 1) == 0 && book->DepthAt(121, 1) == 3);
  }

  // modify crossing fills at maker price, loses priority, reports order
  {
    auto book = makeBook<c_index>();
    VectorSink sink;
    book->NewOrder(makeOrder(1, 30, Side::ask, 100, 4), sink);
    book->NewOrder(makeOrder(2, 31, Side::bid, 90, 6), sink);
    sink.reports.clear();
    book->Modify(makeOrder(3, 31, Side::bid, 105, 10), sink);
    failures += !check("modify cross: trade at maker 100, then modify_ack requested qty",
                       sink.reports.size() == 2 && isTrade(sink.reports[0], 3, 30, 31, 100, 4) &&
                           isReport(sink.reports[1], ReportType::modify_ack, 3, 31, 105, 10) &&
                           sink.reports[1].side == 0);
    failures += !check("modify cross: residual rests at new price", book->BestBid() == 105 && book->DepthAt(105, 0) == 6 &&
                                                                        book->DepthAt(90, 0) == 0);
    sink.reports.clear();
    book->Cancel(4, 31, sink);
    failures += !check("modify cross: residual cancellable", sink.reports.size() == 1 &&
                                                                 isReport(sink.reports[0], ReportType::cancel_ack, 4, 31, 105, 0));
  }

  // modify loses time priority
  {
    auto book = makeBook<c_index>();
    VectorSink sink;
    book->NewOrder(makeOrder(1, 40, Side::ask, 100, 5), sink);
    book->NewOrder(makeOrder(2, 41, Side::ask, 100, 5), sink);
    book->Modify(makeOrder(3, 40, Side::ask, 100, 5), sink);
    sink.reports.clear();
    book->NewOrder(makeOrder(4, 42, Side::bid, 100, 5), sink);
    failures += !check("modify: reinserted order behind sibling", isTrade(sink.reports[1], 4, 41, 42, 100, 5));
  }

  // modify full-fill leaves id not resting; out of range price rejected
  {
    auto book = makeBook<c_index>();
    VectorSink sink;
    book->NewOrder(makeOrder(1, 50, Side::ask, 100, 5), sink);
    book->NewOrder(makeOrder(2, 51, Side::bid, 90, 5), sink);
    sink.reports.clear();
    book->Modify(makeOrder(3, 51, Side::bid, 0, 5), sink);
    failures += !check("modify: price 0 rejected, order kept", sink.reports.size() == 1 &&
                                                                  sink.reports[0].type == ReportType::modify_reject &&
                                                                  book->DepthAt(90, 0) == 5);
    sink.reports.clear();
    book->Modify(makeOrder(4, 51, Side::bid, 100, 5), sink);
    failures += !check("modify: full fill, ack after trade", sink.reports.size() == 2 && sink.reports[0].type == ReportType::trade &&
                                                                  sink.reports[1].type == ReportType::modify_ack);
    sink.reports.clear();
    book->Cancel(5, 51, sink);
    failures += !check("modify: fully filled id not resting", sink.reports[0].type == ReportType::cancel_reject);
  }

  // client id 0 and u64 ids
  {
    auto book = makeBook<c_index>();
    VectorSink sink;
    const uint64_t big = 0xFFFFFFFFFFFFFFF0ull;
    book->NewOrder(makeOrder(1, 0, Side::bid, 100, 1), sink);
    book->NewOrder(makeOrder(2, big, Side::bid, 100, 1), sink);
    sink.reports.clear();
    book->Cancel(3, 0, sink);
    book->Cancel(4, big, sink);
    failures += !check("ids 0 and 2^64-16", sink.reports[0].type == ReportType::cancel_ack &&
                                                sink.reports[1].type == ReportType::cancel_ack);
  }

  // report sequence is the op sequence on every report
  {
    auto book = makeBook<c_index>();
    VectorSink sink;
    book->NewOrder(makeOrder(1, 60, Side::ask, 100, 2), sink);
    book->NewOrder(makeOrder(2, 61, Side::ask, 101, 2), sink);
    sink.reports.clear();
    book->NewOrder(makeOrder(77, 62, Side::bid, 105, 10, Tif::ioc), sink);
    bool all = sink.reports.size() == 4;
    for (const Report& report : sink.reports) all = all && report.sequence == 77;
    failures += !check("sequence on ack, 2 trades, cancel_ack", all);
  }

  return failures;
}

// linear-scan reference, same report rules
struct Reference {
  struct Resting {
    uint64_t arrival;
    uint64_t client_id;
    Side side;
    t_price price;
    uint32_t qty;
  };
  std::vector<Resting> resting;
  uint64_t arrival_count = 0;

  Resting* find(uint64_t client_id) {
    for (Resting& order : resting)
      if (order.client_id == client_id) return &order;
    return nullptr;
  }

  uint32_t match(const Order& order, std::vector<Report>& out) {
    uint32_t remaining = order.qty;
    while (remaining != 0) {
      Resting* best = nullptr;
      for (Resting& cand : resting) {
        if (cand.side == order.side) continue;
        const bool crosses = order.side == Side::bid ? cand.price <= order.price : cand.price >= order.price;
        if (!crosses) continue;
        const bool better = best == nullptr ||
                            (order.side == Side::bid ? cand.price < best->price : cand.price > best->price) ||
                            (cand.price == best->price && cand.arrival < best->arrival);
        if (better) best = &cand;
      }
      if (best == nullptr) break;
      const uint32_t fill = remaining < best->qty ? remaining : best->qty;
      Report report{};
      report.type = ReportType::trade;
      report.sequence = order.sequence;
      report.price = best->price;
      report.qty = fill;
      report.maker_order_id = best->client_id;
      report.taker_order_id = order.client_id;
      out.push_back(report);
      remaining -= fill;
      best->qty -= fill;
      if (best->qty == 0) resting.erase(resting.begin() + (best - resting.data()));
    }
    return remaining;
  }

  void rest(const Order& order, uint32_t qty) { resting.push_back({arrival_count++, order.client_id, order.side, order.price, qty}); }

  void newOrder(const Order& order, std::vector<Report>& out) {
    out.push_back(OB::makeReport(ReportType::order_ack, order.sequence, order.client_id, uint8_t(order.side), order.price, order.qty));
    const uint32_t remaining = match(order, out);
    if (remaining == 0) return;
    if (order.tif == Tif::gtc) return rest(order, remaining);
    out.push_back(OB::makeReport(ReportType::cancel_ack, order.sequence, order.client_id, uint8_t(order.side), order.price, remaining));
  }

  void cancel(uint64_t sequence, uint64_t client_id, std::vector<Report>& out) {
    Resting* order = find(client_id);
    if (order == nullptr) return out.push_back(OB::makeReport(ReportType::cancel_reject, sequence, client_id, 0, 0, 0));
    out.push_back(OB::makeReport(ReportType::cancel_ack, sequence, client_id, uint8_t(order->side), order->price, 0));
    resting.erase(resting.begin() + (order - resting.data()));
  }

  void modify(const Order& order, std::vector<Report>& out) {
    Resting* old = find(order.client_id);
    if (old == nullptr) return out.push_back(OB::makeReport(ReportType::modify_reject, order.sequence, order.client_id, 0, 0, 0));
    resting.erase(resting.begin() + (old - resting.data()));
    const uint32_t remaining = match(order, out);
    if (remaining != 0) rest(order, remaining);
    out.push_back(OB::makeReport(ReportType::modify_ack, order.sequence, order.client_id, uint8_t(order.side), order.price, order.qty));
  }

  uint64_t depth(t_price price, Side side) const {
    uint64_t total = 0;
    for (const Resting& order : resting)
      if (order.side == side && order.price == price) total += order.qty;
    return total;
  }
};

// true if f() dies by SIGABRT in a forked child (failLoud), stderr muted
template <typename F>
bool aborts(F&& f) {
  const pid_t pid = fork();
  if (pid == 0) {
    if (std::freopen("/dev/null", "w", stderr) == nullptr) _exit(2);
    f();
    _exit(0);
  }
  int status = 0;
  if (waitpid(pid, &status, 0) != pid) return false;
  return WIFSIGNALED(status) && WTERMSIG(status) == SIGABRT;
}

// ids are recycled: more rests than arena slots, none left resting
enum class Churn : uint8_t { cancel, modify, fill };

bool churnsPastArena(Churn churn) {
  auto book = std::make_unique<OB::OrderBook>();
  book->InitializeNative(MAX_LIVE_COUNT);
  VectorSink sink;
  book->NewOrder(makeOrder(0, 1, Side::bid, 100, 1), sink);
  for (uint64_t op_idx = 1; op_idx < uint64_t(OB::kMaxNumOrders) + 16; ++op_idx) {
    sink.reports.clear();
    switch (churn) {
      case Churn::cancel:
        book->NewOrder(makeOrder(op_idx, 2, Side::bid, 100, 1), sink);
        book->Cancel(op_idx, 2, sink);
        break;
      case Churn::modify: book->Modify(makeOrder(op_idx, 1, Side::bid, 100 + op_idx % 3, 1), sink); break;
      case Churn::fill:
        book->NewOrder(makeOrder(op_idx, 2, Side::ask, 100, 1), sink);
        book->NewOrder(makeOrder(op_idx, 3, Side::bid, 100, 1), sink);
        book->NewOrder(makeOrder(op_idx, 2, Side::ask, 100, 1), sink);
        book->Cancel(op_idx, 2, sink);
        break;
    }
  }
  return book->DepthAt(100, 0) + book->DepthAt(101, 0) + book->DepthAt(102, 0) <= 1 && book->BestAsk() == OB::kMaxPrice;
}

// precondition violations fail loud, never silently orphan or drop an order
int failLoudChecks() {
  int failures = 0;
  auto restDistinct = [](uint32_t max_live_count, uint32_t order_count) {
    auto book = std::make_unique<OB::OrderBook>();
    book->InitializeNative(max_live_count);
    VectorSink sink;
    for (uint32_t idx = 0; idx < order_count; ++idx) book->NewOrder(makeOrder(idx, idx + 1, Side::bid, 100, 1), sink);
  };
  failures += !check("map: max_live_count rests fit", !aborts([&] { restDistinct(8, 8); }));
  failures += !check("map: rest past max_live_count aborts", aborts([&] { restDistinct(8, 9); }));

  auto restTwice = [](Side first, Side second) {
    auto book = std::make_unique<OB::OrderBook>();
    book->InitializeNative(MAX_LIVE_COUNT);
    VectorSink sink;
    book->NewOrder(makeOrder(1, 5, first, 100, 3), sink);
    book->NewOrder(makeOrder(2, 5, second, 101, 3), sink);
  };
  failures += !check("dup id: same side aborts", aborts([&] { restTwice(Side::bid, Side::bid); }));
  failures += !check("dup id: other side aborts", aborts([&] { restTwice(Side::bid, Side::ask); }));
  failures += !check("dup id: taker that fills fully is not a duplicate",
                     !aborts([&] {
                       auto book = std::make_unique<OB::OrderBook>();
                       book->InitializeNative(MAX_LIVE_COUNT);
                       VectorSink sink;
                       book->NewOrder(makeOrder(1, 5, Side::ask, 100, 3), sink);
                       book->NewOrder(makeOrder(2, 5, Side::bid, 100, 3), sink);
                     }));

  failures += !check("ids: rest + cancel churn past kMaxNumOrders", churnsPastArena(Churn::cancel));
  failures += !check("ids: modify churn past kMaxNumOrders", churnsPastArena(Churn::modify));
  failures += !check("ids: rest + fill churn past kMaxNumOrders", churnsPastArena(Churn::fill));
  return failures;
}

bool sameReports(const std::vector<Report>& lhs, const std::vector<Report>& rhs) {
  return lhs.size() == rhs.size() && (lhs.empty() || std::memcmp(lhs.data(), rhs.data(), lhs.size() * sizeof(Report)) == 0);
}

template <OB::LevelIndex c_index>
int fuzzChecks() {
  constexpr t_price PRICE_LO = 90;
  constexpr t_price PRICE_HI = 110;
  constexpr uint32_t ID_RANGE = 48;  // small range: heavy id reuse, rejects, map collisions
  constexpr uint32_t OP_COUNT = 40000;

  auto book = makeBook<c_index>();
  Reference reference;
  std::mt19937_64 rng(12345);
  VectorSink sink;
  std::vector<Report> expected;
  int failures = 0;

  for (uint32_t op_idx = 0; op_idx < OP_COUNT; ++op_idx) {
    sink.reports.clear();
    expected.clear();
    const uint32_t kind = rng() % 10;
    const uint64_t client_id = rng() % ID_RANGE;
    Order order = makeOrder(op_idx, client_id, rng() % 2 ? Side::ask : Side::bid, PRICE_LO + rng() % (PRICE_HI - PRICE_LO + 1),
                            1 + rng() % 12, rng() % 4 == 0 ? Tif::ioc : Tif::gtc);
    if (kind < 5) {
      if (reference.find(client_id) != nullptr) continue;  // resting id reuse is a caller error
      book->NewOrder(order, sink);
      reference.newOrder(order, expected);
    } else if (kind < 8) {
      book->Cancel(op_idx, client_id, sink);
      reference.cancel(op_idx, client_id, expected);
    } else {
      order.tif = Tif::gtc;
      book->Modify(order, sink);
      reference.modify(order, expected);
    }
    if (!sameReports(sink.reports, expected)) {
      printf("  FAIL: report mismatch at op %u kind %u\n", op_idx, kind);
      return 1;
    }
    if (op_idx % 64 == 0) {
      for (t_price price = PRICE_LO; price <= PRICE_HI; ++price) {
        if (book->DepthAt(price, 0) != reference.depth(price, Side::bid) || book->DepthAt(price, 1) != reference.depth(price, Side::ask)) {
          printf("  FAIL: depth mismatch at op %u price %u\n", op_idx, price);
          return 1;
        }
      }
    }
  }
  failures += !check("fuzz: reports + depth match reference", true);
  return failures;
}

// ClientMap vs unordered_map, keys forced into few home buckets (probe chains, wraparound shifts)
int clientMapFuzz() {
  constexpr uint32_t MAX_LIVE = 32;
  OB::ClientMap map;
  map.Init(MAX_LIVE);
  std::unordered_map<uint64_t, uint32_t> model;
  std::mt19937_64 rng(99);
  std::vector<uint64_t> pool;
  // keys with equal low bits of the fibonacci product tend to share buckets: use a dense set and a strided set
  for (uint64_t key = 0; key < 40; ++key) pool.push_back(key);
  for (uint64_t key = 0; key < 40; ++key) pool.push_back(key << 40);
  for (uint32_t step = 0; step < 200000; ++step) {
    const uint64_t key = pool[rng() % pool.size()];
    const uint32_t action = rng() % 3;
    if (action == 0 && model.count(key) == 0 && model.size() < MAX_LIVE) {
      const uint32_t slot = 1 + uint32_t(rng() % 1000);
      map.Insert(key, slot, slot ^ 5u);
      model[key] = slot;
    } else if (action == 1) {
      map.Erase(key);
      model.erase(key);
    }
    for (uint64_t probe : {key, pool[rng() % pool.size()]}) {
      const OB::ClientMap::Entry* entry = map.Find(probe);
      const auto it = model.find(probe);
      if ((entry != nullptr) != (it != model.end()) || (entry != nullptr && (entry->slot != it->second || entry->price_side != (it->second ^ 5u)))) {
        printf("  FAIL: ClientMap mismatch at step %u\n", step);
        return 1;
      }
    }
  }
  return !check("ClientMap fuzz vs unordered_map", true);
}

template <size_t... idx>
int runAll(std::index_sequence<idx...>) {
  int failures = 0;
  ((printf("%s\n", OB::LEVEL_INDEX_RECIPE[idx].name),
    failures += directedChecks<static_cast<OB::LevelIndex>(idx)>() + fuzzChecks<static_cast<OB::LevelIndex>(idx)>()),
   ...);
  return failures;
}

}  // namespace

int main() {
  int failures = clientMapFuzz();
  printf("fail loud\n");
  failures += failLoudChecks();
  failures += runAll(std::make_index_sequence<size_t(OB::LevelIndex::count)>{});
  printf(failures == 0 ? "PASS\n" : "%d check(s) failed\n", failures);
  return failures == 0 ? 0 : 1;
}
