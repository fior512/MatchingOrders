/* Head-to-head matching benchmark: this repo's OB::OrderBook vs
   liquibook's OrderBook<SimpleOrder*>, one identical event stream, one
   identical timing loop, so the ratio means something.

   The old liquibook number came from pt_order_book.cpp: adds only, new
   per order, random prices around a fixed mid. Not comparable to
   bench_engine on any axis. This harness fixes that: both books replay
   the same stream decoded from the same real NASDAQ ITCH file.

   Stream: top symbol by add count. Adds, full cancels (real X/D cancel
   the remaining qty, X's partial-share field is ignored), replaces as
   cancel+add. Executions are not fed: each book matches internally,
   that is the behavior being compared.

   Build (repo root):
     g++ -O3 -flto -std=c++17 -pthread -I engine -I ingest \
         -I third_party/liquibook/src tools/liquibook_compare.cpp \
         engine/order_book.cpp engine/engine.cpp -o build/liquibook_compare
   Run: ./build/liquibook_compare [itch_file]
   third_party/liquibook: git clone https://github.com/enewhuis/liquibook
   (gitignored, see .gitignore). */

#include <new>
#include <sched.h>

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <unordered_map>
#include <unordered_set>
#include <vector>

#include "engine.h"
#include "itch_real.h"
#include "types.h"

#include <book/order_book.h>
#include <book/trade_listener.h>
#include <simple/simple_order.h>

namespace {

constexpr int kDefaultPinCpu = 2;  // same default as bench_engine
constexpr int kWarmupPasses = 50;
constexpr int kMaxPasses = 300;
constexpr double kMinMeasureNs = 2e9;

struct Event {
  uint64_t ref;
  uint8_t kind;    // 0 add, 1 cancel
  uint8_t side;    // engine convention: 0 buy, 1 sell
  uint16_t price;  // cents
  uint32_t qty;
};

struct ExecSink {
  long long calls = 0;
  long long shares = 0;
};

ExecSink* g_exec_sink = nullptr;

Field g_symbol4{};  // 4-char truncation of the top symbol

uint64_t pack_stock(const char s[8]) {
  uint64_t v;
  std::memcpy(&v, s, 8);
  return v;
}

}  // namespace

/* Engine's fill hook, fires twice per trade (once per side). Null during
   measurement, so LTO keeps the check but drops the accounting. Global
   scope: order_book.cpp's executeTrade calls it across TUs. */
void execution(t_execution exec) {
  if (g_exec_sink != nullptr) {
    ++g_exec_sink->calls;
    g_exec_sink->shares += exec.size;
  }
}

namespace {

std::vector<uint8_t> read_file(const char* path) {
  FILE* f = fopen(path, "rb");
  if (f == nullptr) {
    std::perror(path);
    std::exit(1);
  }
  fseek(f, 0, SEEK_END);
  const long n = ftell(f);
  fseek(f, 0, SEEK_SET);
  std::vector<uint8_t> buf(static_cast<size_t>(n));
  const size_t got = fread(buf.data(), 1, buf.size(), f);
  fclose(f);
  if (got != buf.size()) {
    std::fprintf(stderr, "short read on %s\n", path);
    std::exit(1);
  }
  return buf;
}

double median(std::vector<double>& v) {
  std::sort(v.begin(), v.end());
  return v[v.size() / 2];
}

void engine_pass(const std::vector<Event>& ev) {
  init();
  std::unordered_map<uint64_t, uint32_t> ref2id;
  ref2id.reserve(ev.size() / 2 + 16);
  for (const Event& e : ev) {
    if (e.kind == 0) {
      t_order o;
      o.symbol = g_symbol4;
      o.trader = g_symbol4;
      o.side = e.side;
      o.price = e.price;
      o.size = e.qty;
      ref2id.emplace(e.ref, static_cast<uint32_t>(limit(o)));
    } else {
      const auto it = ref2id.find(e.ref);
      if (it != ref2id.end()) {
        cancel(it->second);
        ref2id.erase(it);
      }
    }
  }
  destroy();
}

using SimpleOrder = liquibook::simple::SimpleOrder;
using LBBook = liquibook::book::OrderBook<SimpleOrder*>;

struct NoopTradeListener : liquibook::book::TradeListener<LBBook> {
  void on_trade(const LBBook*, liquibook::book::Quantity,
                liquibook::book::Price) override {}
};

struct CountTradeListener : liquibook::book::TradeListener<LBBook> {
  long long fills = 0;
  long long shares = 0;
  void on_trade(const LBBook*, liquibook::book::Quantity qty,
                liquibook::book::Price) override {
    ++fills;
    shares += static_cast<long long>(qty);
  }
};

/* Order objects are caller-managed in liquibook; the pool is raw storage
   reused across passes, no new/delete on the hot path, mirroring the
   engine's arena. SimpleOrder is trivially destructible, so overwriting
   stale slots is safe. The multimap node allocation inside the book is
   liquibook's own cost and stays. */
void liq_pass(const std::vector<Event>& ev, void* pool,
              NoopTradeListener& tl) {
  LBBook book;
  book.set_trade_listener(&tl);
  SimpleOrder* const base = static_cast<SimpleOrder*>(pool);
  size_t idx = 0;
  std::unordered_map<uint64_t, SimpleOrder*> ref2o;
  ref2o.reserve(ev.size() / 2 + 16);
  for (const Event& e : ev) {
    if (e.kind == 0) {
      SimpleOrder* o = new (base + idx++) SimpleOrder(e.side == 0, e.price,
                                                      e.qty);
      ref2o.emplace(e.ref, o);
      book.add(o);
    } else {
      const auto it = ref2o.find(e.ref);
      if (it != ref2o.end()) {
        book.cancel(it->second);
        ref2o.erase(it);
      }
    }
  }
}

}  // namespace

int main(int argc, char** argv) {
  int pin_cpu = kDefaultPinCpu;
  if (argc > 2) pin_cpu = std::atoi(argv[2]);
  cpu_set_t set;
  CPU_ZERO(&set);
  CPU_SET(pin_cpu, &set);
  sched_setaffinity(0, sizeof(set), &set);

  const char* path = argc > 1 ? argv[1] : "testdata/itch_sample.bin";
  const std::vector<uint8_t> data = read_file(path);
  const uint8_t* const base = data.data();
  const size_t n = data.size();

  /* Walk 1: locate -> stock (R), stock -> add count (A/F), locate ->
     execution count (E/C/P carry locate in the header, not the stock).
     Symbol choice matters: the sample is a byte-range slice of the full
     day, mostly pre-open, so most symbols never trade. A matching
     comparison should exercise the match path, pick the symbol with the
     most executions, tie-break by add count. */
  uint64_t locate_stock[65536] = {0};
  std::unordered_map<uint64_t, long long> stock_adds;
  long long locate_execs[65536] = {0};
  uint64_t min_ts = ~0ULL, max_ts = 0;
  size_t pos = 0;
  while (pos + 2 <= n) {
    const uint16_t len = itch_real::get_u16(base + pos);
    if (pos + 2 + len > n) break;
    const uint8_t* body = base + pos + 2;
    const char type = static_cast<char>(body[0]);
    const itch_real::Header h = itch_real::decode_header(body);
    if (h.timestamp_ns < min_ts) min_ts = h.timestamp_ns;
    if (h.timestamp_ns > max_ts) max_ts = h.timestamp_ns;
    if (type == 'R') {
      const itch_real::StockDirectory m = itch_real::decode_directory(body);
      locate_stock[m.h.stock_locate] = pack_stock(m.stock);
    } else if (type == 'A' || type == 'F') {
      const itch_real::AddOrder m = itch_real::decode_add(body);
      ++stock_adds[pack_stock(m.stock)];
    } else if (type == 'E' || type == 'C' || type == 'P') {
      ++locate_execs[h.stock_locate];
    }
    pos += 2 + len;
  }

  /* Re-rank by executions: symbol with the most, then by adds. The sample
     is a byte-range slice of the full day, mostly pre-open, so most
     symbols never trade; a matching comparison should exercise the match
     path, not just add/cancel churn. */
  uint64_t top_stock = 0;
  long long top_execs = 0;
  long long top_adds = 0;
  for (size_t i = 0; i < 65536; ++i) {
    if (locate_execs[i] == 0) continue;
    const uint64_t st = locate_stock[i];
    if (st == 0) continue;
    const auto it = stock_adds.find(st);
    const long long adds = (it != stock_adds.end()) ? it->second : 0;
    if (locate_execs[i] > top_execs ||
        (locate_execs[i] == top_execs && adds > top_adds)) {
      top_execs = locate_execs[i];
      top_stock = st;
      top_adds = adds;
    }
  }
  if (top_stock == 0) {  // no symbol traded at all, fall back to adds
    for (const auto& kv : stock_adds) {
      if (kv.second > top_adds) {
        top_adds = kv.second;
        top_stock = kv.first;
      }
    }
  }
  uint16_t top_locate = 0;
  bool locate_found = false;
  for (size_t i = 0; i < 65536; ++i) {
    if (locate_stock[i] == top_stock) {
      top_locate = static_cast<uint16_t>(i);
      locate_found = true;
      break;
    }
  }
  if (top_stock == 0 || !locate_found) {
    std::fprintf(stderr, "no usable top symbol in %s\n", path);
    return 1;
  }
  std::memcpy(g_symbol4.data(), &top_stock, 4);

  /* Walk 2: build the event stream for the top symbol only. */
  std::vector<Event> events;
  std::unordered_map<uint64_t, uint8_t> ref_side;
  std::unordered_set<uint64_t> ref_skipped;
  long long n_adds = 0, n_cancels = 0, n_replaces = 0, n_skipped = 0;
  events.reserve(1000000);
  ref_side.reserve(500000);

  pos = 0;
  while (pos + 2 <= n) {
    const uint16_t len = itch_real::get_u16(base + pos);
    if (pos + 2 + len > n) break;
    const uint8_t* body = base + pos + 2;
    const char type = static_cast<char>(body[0]);
    switch (type) {
      case 'A':
      case 'F': {
        const itch_real::AddOrder m = itch_real::decode_add(body);
        if (pack_stock(m.stock) != top_stock) break;
        const uint8_t side = (m.side == 'S') ? 1 : 0;
        ref_side.emplace(m.order_ref, side);
        const uint32_t price_x100 = m.price_x10000 / 100;
        if (price_x100 == 0 || price_x100 > 65535 || m.shares == 0) {
          ref_skipped.insert(m.order_ref);
          ++n_skipped;
          break;
        }
        events.push_back(Event{m.order_ref, 0, side,
                               static_cast<uint16_t>(price_x100), m.shares});
        ++n_adds;
        break;
      }
      case 'X':
      case 'D': {
        const itch_real::OrderCancel m = itch_real::decode_cancel(body);
        if (m.h.stock_locate != top_locate) break;
        if (ref_side.count(m.order_ref) == 0 ||
            ref_skipped.count(m.order_ref) != 0)
          break;
        events.push_back(Event{m.order_ref, 1, 0, 0, 0});
        ++n_cancels;
        break;
      }
      case 'U': {
        const itch_real::OrderReplace m = itch_real::decode_replace(body);
        if (m.h.stock_locate != top_locate) break;
        const auto it = ref_side.find(m.original_order_ref);
        if (it == ref_side.end()) break;  // never added: both books skip
        const uint32_t price_x100 = m.price_x10000 / 100;
        if (price_x100 == 0 || price_x100 > 65535 || m.shares == 0) {
          ref_skipped.insert(m.new_order_ref);
          ++n_skipped;
          break;
        }
        if (ref_skipped.count(m.original_order_ref) == 0) {
          events.push_back(Event{m.original_order_ref, 1, 0, 0, 0});
          ++n_cancels;
        }
        events.push_back(Event{m.new_order_ref, 0, it->second,
                               static_cast<uint16_t>(price_x100), m.shares});
        ref_side.emplace(m.new_order_ref, it->second);
        ++n_replaces;
        ++n_adds;
        break;
      }
      default:
        break;
    }
    pos += 2 + len;
  }

  if (n_adds >= OB::kMaxNumOrders) {
    std::fprintf(stderr,
                 "top symbol has %lld adds, engine arena holds %d, abort\n",
                 n_adds, OB::kMaxNumOrders);
    return 1;
  }

  char sym[9];
  std::memcpy(sym, &top_stock, 8);
  sym[8] = '\0';
  const auto print_ts = [](uint64_t ns) {
    const uint64_t s = ns / 1000000000ULL;
    std::printf("%02llu:%02llu:%02llu",
                static_cast<unsigned long long>(s / 3600),
                static_cast<unsigned long long>((s / 60) % 60),
                static_cast<unsigned long long>(s % 60));
  };
  std::printf("file %s, %zu bytes, window ", path, n);
  print_ts(min_ts);
  std::printf(" to ");
  print_ts(max_ts);
  std::printf("\n");
  std::printf("top symbol %s (%lld execs, %lld adds in file), %lld events: "
              "%lld adds, %lld cancels, %lld replaces, %lld skipped\n",
              sym, top_execs, top_adds, static_cast<long long>(events.size()),
              n_adds, n_cancels, n_replaces, n_skipped);

  void* pool =
      ::operator new(events.size() * sizeof(SimpleOrder),
                     std::align_val_t{alignof(SimpleOrder)});

  /* Gate: both books must agree fill-for-fill and share-for-share on the
     identical stream, or the comparison is invalid. */
  ExecSink sink;
  g_exec_sink = &sink;
  engine_pass(events);
  g_exec_sink = nullptr;
  NoopTradeListener noop_tl;
  CountTradeListener cl2;
  {
    LBBook book;
    book.set_trade_listener(&cl2);
    SimpleOrder* const p = static_cast<SimpleOrder*>(pool);
    size_t idx = 0;
    std::unordered_map<uint64_t, SimpleOrder*> ref2o;
    ref2o.reserve(events.size() / 2 + 16);
    for (const Event& e : events) {
      if (e.kind == 0) {
        SimpleOrder* o = new (p + idx++) SimpleOrder(e.side == 0, e.price,
                                                     e.qty);
        ref2o.emplace(e.ref, o);
        book.add(o);
      } else {
        const auto it = ref2o.find(e.ref);
        if (it != ref2o.end()) {
          book.cancel(it->second);
          ref2o.erase(it);
        }
      }
    }
  }
  const long long engine_fills = sink.calls / 2;
  const long long engine_shares = sink.shares / 2;
  std::printf("gate: engine %lld fills / %lld shares, liquibook %lld fills "
              "/ %lld shares\n",
              engine_fills, engine_shares, cl2.fills, cl2.shares);
  if (engine_fills != cl2.fills || engine_shares != cl2.shares) {
    std::printf("FAIL: books diverged on the identical stream\n");
    return 1;
  }
  std::printf("gate PASS: both books agree\n");

  /* Measure interleaved, so frequency drift hits both books equally. */
  for (int i = 0; i < kWarmupPasses; ++i) {
    engine_pass(events);
    liq_pass(events, pool, noop_tl);
  }
  std::vector<double> e_times, l_times;
  const auto t0 = std::chrono::steady_clock::now();
  while (e_times.size() < static_cast<size_t>(kMaxPasses)) {
    const auto s1 = std::chrono::steady_clock::now();
    engine_pass(events);
    const auto s2 = std::chrono::steady_clock::now();
    liq_pass(events, pool, noop_tl);
    const auto s3 = std::chrono::steady_clock::now();
    e_times.push_back(
        std::chrono::duration<double, std::nano>(s2 - s1).count());
    l_times.push_back(
        std::chrono::duration<double, std::nano>(s3 - s2).count());
    if (std::chrono::duration<double, std::nano>(s3 - t0).count() >
        kMinMeasureNs)
      break;
  }

  const size_t n_ev = events.size();
  const double e_ns = median(e_times) / static_cast<double>(n_ev);
  const double l_ns = median(l_times) / static_cast<double>(n_ev);
  std::printf("\n=== head to head, %zu events, %zu passes each, cpu %d ===\n",
              n_ev, e_times.size(), pin_cpu);
  std::printf("%-36s %12s %14s\n", "book", "ns/event", "M events/s");
  std::printf("%-36s %12.3f %14.2f\n", "this repo OB::OrderBook", e_ns,
              1000.0 / e_ns);
  std::printf("%-36s %12.3f %14.2f\n", "liquibook OrderBook", l_ns,
              1000.0 / l_ns);
  std::printf("ratio (liquibook / this repo): %.1fx\n", l_ns / e_ns);
  std::printf("engine pass times: min %.2f ms, median %.2f ms, max %.2f ms\n",
              *std::min_element(e_times.begin(), e_times.end()) / 1e6,
              median(e_times) / 1e6,
              *std::max_element(e_times.begin(), e_times.end()) / 1e6);
  std::printf("liquibook pass times: min %.2f ms, median %.2f ms, max %.2f "
              "ms\n",
              *std::min_element(l_times.begin(), l_times.end()) / 1e6,
              median(l_times) / 1e6,
              *std::max_element(l_times.begin(), l_times.end()) / 1e6);
  return 0;
}
