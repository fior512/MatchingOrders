// End to end: raw ITCH bytes -> decode -> route -> ref map -> book.
// Usage: compare_e2e [itch_file] [symbol_count=16] [cpu=2]

#include <cstdio>
#include <cstdlib>

#include "book_kind.h"
#include "gate.h"
#include "measure.h"
#include "stream.h"

namespace {

constexpr const char* DEFAULT_PATH = "testdata/itch_sample.bin";
constexpr uint32_t DEFAULT_SYMBOL_COUNT = 16;
constexpr int DEFAULT_CPU = 2;

template <Book c_book>
double runPass(std::vector<Adapter<c_book>>& adapters, Translator& translator,
               const uint8_t* data, size_t size, uint64_t& message_count) {
  translator.Reset();
  for (Adapter<c_book>& adapter : adapters) adapter.Reset();

  const double start_ns = nowNs();
  message_count = walkFile(data, size, translator,
                           [&](uint32_t book, const Event& event) {
                             apply(adapters[book], event);
                           });
  return nowNs() - start_ns;
}

bool orderCountsMatch(const Translator& translator, const StreamSet& set) {
  for (size_t idx = 0; idx < set.order_counts.size(); ++idx)
    if (translator.Tally(static_cast<uint32_t>(idx)).order_count != set.order_counts[idx])
      return false;
  return true;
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
  const uint8_t* const data = file->data();
  const size_t size = file->size();
  StreamSet set = buildStreams(data, size, symbol_count);
  if (set.streams.empty()) {
    std::fprintf(stderr, "no eligible symbol in %s\n", path);
    return 1;
  }
  set.streams.clear();  // events are re-derived from bytes in the timed loop
  set.streams.shrink_to_fit();

  Translator translator(set.locate_to_book.data(), set.order_counts.size(),
                        set.ref_count_hint);
  Fleet fleet = makeFleet(set);

  // gate
  uint64_t message_count = 0;
  runPass(fleet.quantcup, translator, data, size, message_count);
  const bool counts_ok = orderCountsMatch(translator, set);
  runPass(fleet.liquibook, translator, data, size, message_count);
  if (!counts_ok || message_count != set.message_count) {
    std::fprintf(stderr, "e2e walk disagrees with stream stage\n");
    return 1;
  }
  if (!checkGate(fleet, set, stderr)) return 1;
  const uint64_t gate_hash = foldFills(fleet.quantcup);
  printSummary(stdout, path, set, gate_hash);
  std::printf("fills %llu shares %llu\ncpu %d\n",
              static_cast<unsigned long long>(totalFills(fleet.quantcup)),
              static_cast<unsigned long long>(totalShares(fleet.quantcup)), cpu);

  // timed
  const auto pass_ns = measureInterleaved([&](Book book) {
    return dispatch(book, [&](auto tag) {
      constexpr Book c_book = decltype(tag)::value;
      std::vector<Adapter<c_book>>& adapters = adaptersOf<c_book>(fleet);
      uint64_t walked = 0;
      const double ns = runPass(adapters, translator, data, size, walked);
      if (foldFills(adapters) != gate_hash || walked != set.message_count) {
        std::fprintf(stderr, "fill hash or message count drift in %s pass\n",
                     BOOK_NAME[static_cast<size_t>(c_book)]);
        std::exit(1);
      }
      return ns;
    });
  });

  const auto per_second = [](uint64_t count, double ns) {
    return static_cast<double>(count) * 1000.0 / ns;  // M/s
  };
  std::printf("\n%-10s %12s %12s %12s %12s %12s %12s %7s\n", "book", "Mmsg/s_p10",
              "Mmsg/s_med", "Mmsg/s_p90", "Mev/s_p10", "Mev/s_med", "Mev/s_p90",
              "passes");
  double median_msg_rate[BOOK_COUNT];
  for (size_t book = 0; book < BOOK_COUNT; ++book) {
    std::vector<double> msg_rate;
    std::vector<double> event_rate;
    for (const double ns : pass_ns[book]) {
      msg_rate.push_back(per_second(set.message_count, ns));
      event_rate.push_back(per_second(set.event_count, ns));
    }
    const Quantiles msg = quantiles(msg_rate);
    const Quantiles ev = quantiles(event_rate);
    median_msg_rate[book] = msg.median;
    std::printf("%-10s %12.2f %12.2f %12.2f %12.2f %12.2f %12.2f %7zu\n",
                BOOK_NAME[book], msg.p10, msg.median, msg.p90, ev.p10, ev.median,
                ev.p90, pass_ns[book].size());
  }
  std::printf("ratio quantcup/liquibook %.2f\n",
              median_msg_rate[static_cast<size_t>(Book::quantcup)] /
                  median_msg_rate[static_cast<size_t>(Book::liquibook)]);
  return 0;
}
