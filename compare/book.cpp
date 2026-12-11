// Book-only head to head: OB::OrderBook vs liquibook, same event streams.
// Usage: compare_book [itch_file] [symbol_count=64] [cpu=2]

#include <cstdio>
#include <cstdlib>

#include "book_kind.h"
#include "gate.h"
#include "measure.h"
#include "stream.h"

namespace {

constexpr const char* DEFAULT_PATH = "testdata/itch_sample.bin";
constexpr uint32_t DEFAULT_SYMBOL_COUNT = 64;
constexpr int DEFAULT_CPU = 2;

template <Book c_book>
double runPass(std::vector<Adapter<c_book>>& adapters, const StreamSet& set) {
  for (Adapter<c_book>& adapter : adapters) adapter.Reset();

  const double start_ns = nowNs();
  const size_t symbol_count = adapters.size();
  for (size_t symbol_idx = 0; symbol_idx < symbol_count; ++symbol_idx) {
    Adapter<c_book>& adapter = adapters[symbol_idx];
    for (const Event& event : set.streams[symbol_idx]) apply(adapter, event);
  }
  return nowNs() - start_ns;
}

}  // namespace

int main(int argc, char** argv) {
  if (argc > 4) {
    std::fprintf(stderr, "usage: %s [itch_file] [symbol_count] [cpu]\n", argv[0]);
    return 2;
  }
  const char* path = argc > 1 ? argv[1] : DEFAULT_PATH;
  const uint32_t symbol_count =
      argc > 2 ? static_cast<uint32_t>(std::atoi(argv[2])) : DEFAULT_SYMBOL_COUNT;
  const int cpu = argc > 3 ? std::atoi(argv[3]) : DEFAULT_CPU;
  if (symbol_count == 0 || symbol_count > MAX_BOOK_COUNT) {
    std::fprintf(stderr, "symbol_count out of range\n");
    return 2;
  }
  if (!pinToCpu(cpu)) {
    std::fprintf(stderr, "cannot pin to cpu %d\n", cpu);
    return 1;
  }

  const std::optional<std::vector<uint8_t>> file = loadFile(path);
  if (!file) {
    std::fprintf(stderr, "cannot read %s\n", path);
    return 1;
  }
  const StreamSet set = buildStreams(file->data(), file->size(), symbol_count);
  if (set.streams.empty()) {
    std::fprintf(stderr, "no eligible symbol in %s\n", path);
    return 1;
  }

  // gate
  Fleet fleet = makeFleet(set);
  runPass(fleet.quantcup, set);
  runPass(fleet.liquibook, set);
  if (!checkGate(fleet, set, stderr)) return 1;
  const uint64_t gate_hash = foldFills(fleet.quantcup);
  const uint64_t gate_fills = totalFills(fleet.quantcup);
  const uint64_t gate_shares = totalShares(fleet.quantcup);
  printSummary(stdout, path, set, gate_hash);
  std::printf("fills %llu shares %llu\ncpu %d\n",
              static_cast<unsigned long long>(gate_fills),
              static_cast<unsigned long long>(gate_shares), cpu);

  // timed
  const auto pass_ns = measureInterleaved([&](Book book) {
    return dispatch(book, [&](auto tag) {
      constexpr Book c_book = decltype(tag)::value;
      std::vector<Adapter<c_book>>& adapters = adaptersOf<c_book>(fleet);
      const double ns = runPass(adapters, set);
      if (foldFills(adapters) != gate_hash) {
        std::fprintf(stderr, "fill hash drift in %s pass\n", BOOK_NAME[static_cast<size_t>(c_book)]);
        std::exit(1);
      }
      return ns;
    });
  });

  std::printf("\n%-10s %10s %12s %12s %12s %10s %7s\n", "book", "events",
              "ns/ev_p10", "ns/ev_med", "ns/ev_p90", "Mev/s", "passes");
  double median_ns_per_event[BOOK_COUNT];
  for (size_t book = 0; book < BOOK_COUNT; ++book) {
    std::vector<double> ns_per_event;
    for (const double ns : pass_ns[book])
      ns_per_event.push_back(ns / static_cast<double>(set.event_count));
    const Quantiles q = quantiles(ns_per_event);
    median_ns_per_event[book] = q.median;
    std::printf("%-10s %10llu %12.3f %12.3f %12.3f %10.2f %7zu\n",
                BOOK_NAME[book], static_cast<unsigned long long>(set.event_count),
                q.p10, q.median, q.p90, 1000.0 / q.median, pass_ns[book].size());
  }
  std::printf("ratio liquibook/quantcup %.2f\n",
              median_ns_per_event[static_cast<size_t>(Book::liquibook)] /
                  median_ns_per_event[static_cast<size_t>(Book::quantcup)]);
  return 0;
}
