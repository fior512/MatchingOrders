// registerSymbol() hash placement is liquidity blind: 2 high volume symbols
// can collide onto 1 shard by chance. See shard.h's registerSymbolsWeighted().

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <iterator>
#include <random>
#include <vector>

#include "shard.h"
#include "types.h"

// count fill callbacks per shard
void execution(t_execution) {
  if (OB::t_currentShard != nullptr) OB::t_currentShard->recordExecution();
}


namespace {

// Same FNV-1a formula as ShardedExchange::hashSymbol() (private): duplicated
// to compute the imbalance stat without spinning up real shards per trial.
uint32_t hashSymbol(const Field& symbol) {
  uint32_t h = 2166136261u;
  for (char c : symbol) {
    h ^= static_cast<unsigned char>(c);
    h *= 16777619u;
  }
  return h;
}

Field makeSymbol(uint32_t symbol_idx) {
  constexpr char DIGITS[] = "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZ";
  constexpr uint32_t RADIX = sizeof(DIGITS) - 1;
  Field symbol{};
  for (auto it = symbol.rbegin(); it != symbol.rend(); ++it) {
    *it = DIGITS[symbol_idx % RADIX];
    symbol_idx /= RADIX;
  }
  return symbol;
}

// max shard weight / ideal-average weight. 1.0 = perfectly balanced.
double imbalanceRatio(const std::vector<double>& shardLoad, double total) {
  const double ideal = total / static_cast<double>(shardLoad.size());
  return *std::max_element(shardLoad.begin(), shardLoad.end()) / ideal;
}

double hashImbalance(const std::vector<Field>& symbols,
                     const std::vector<double>& weights,
                     size_t numShards) {
  std::vector<double> load(numShards, 0.0);
  double total = 0.0;
  for (size_t i = 0; i < symbols.size(); ++i) {
    load[hashSymbol(symbols[i]) % numShards] += weights[i];
    total += weights[i];
  }
  return imbalanceRatio(load, total);
}

double lptImbalance(const std::vector<double>& weights, size_t numShards) {
  std::vector<uint32_t> order(weights.size());
  for (size_t i = 0; i < order.size(); ++i) order[i] = static_cast<uint32_t>(i);
  std::sort(order.begin(), order.end(), [&](uint32_t a, uint32_t b) {
    return weights[a] > weights[b];
  });
  std::vector<double> load(numShards, 0.0);
  double total = 0.0;
  for (uint32_t i : order) {
    const size_t lightest = static_cast<size_t>(
        std::min_element(load.begin(), load.end()) - load.begin());
    load[lightest] += weights[i];
    total += weights[i];
  }
  return imbalanceRatio(load, total);
}

constexpr uint32_t SHARD_COUNT = 4;
constexpr uint32_t HOT_COUNT = 8;
constexpr uint32_t HOT_TO_COLD_RATIO = 3;
constexpr uint32_t ROUND_COUNT = 64;
constexpr uint32_t ROUNDS_PER_WINDOW = 8;
constexpr uint32_t CYCLE_COUNT = 32;
constexpr uint32_t MESSAGES_PER_CYCLE = 4;
constexpr uint32_t ADDS_PER_CYCLE = 3;
constexpr uint32_t EXECUTIONS_PER_CYCLE = 2;
constexpr size_t TRIAL_COUNT = 3;
constexpr uint32_t SYMBOL_COUNTS[] = {64, 256, 512};
constexpr uint32_t MAX_COLD_COUNT = SYMBOL_COUNTS[std::size(SYMBOL_COUNTS) - 1] - HOT_COUNT;

static_assert((ROUND_COUNT + 1) * CYCLE_COUNT * ADDS_PER_CYCLE *
              MAX_COLD_COUNT * HOT_TO_COLD_RATIO / HOT_COUNT < OB::kMaxNumOrders);
static_assert(ROUNDS_PER_WINDOW * CYCLE_COUNT * MESSAGES_PER_CYCLE *
              MAX_COLD_COUNT * (HOT_TO_COLD_RATIO + 1) <= OB::Shard::QUEUE_CAPACITY);

enum class Placement : uint8_t { hash, initial, phase };
enum class Timing : uint8_t { pipeline, drain };
constexpr Timing TIMINGS[] = {Timing::pipeline, Timing::drain};

struct PlacementRecipe {
  Placement placement;
  const char* name;
};

constexpr PlacementRecipe PLACEMENTS[] = {
    {Placement::hash,    "hash"},
    {Placement::initial, "initial_lpt"},
    {Placement::phase,   "phase_lpt"},
};

struct Traffic {
  std::vector<double> weights;
  std::vector<uint32_t> schedule;
};

Traffic makeTraffic(const std::vector<uint32_t>& shuffled, uint32_t hot_offset) {
  const uint32_t symbol_count = static_cast<uint32_t>(shuffled.size());
  const uint32_t hot_weight = HOT_TO_COLD_RATIO * (symbol_count - HOT_COUNT) / HOT_COUNT;
  Traffic traffic;
  traffic.weights.assign(symbol_count, 1);
  for (uint32_t idx = 0; idx < HOT_COUNT; ++idx)
    traffic.weights[shuffled[hot_offset + idx]] = hot_weight;

  // interleave symbol blocks
  for (uint32_t block_idx = 0; block_idx < hot_weight; ++block_idx) {
    for (const uint32_t symbol_idx : shuffled) {
      const uint32_t weight = static_cast<uint32_t>(traffic.weights[symbol_idx]);
      if ((block_idx + 1) * weight / hot_weight != block_idx * weight / hot_weight)
        traffic.schedule.push_back(symbol_idx);
    }
  }
  return traffic;
}

void submitRound(OB::ShardedExchange& exchange, const std::vector<uint32_t>& symbol_ids,
                 const std::vector<Field>& symbols, const Traffic& traffic) {
  for (const uint32_t symbol_idx : traffic.schedule) {
    const uint32_t symbol_id = symbol_ids[symbol_idx];
    t_order order{};
    order.symbol = symbols[symbol_idx];

    // rest cancel cross
    for (uint32_t cycle_idx = 0; cycle_idx < CYCLE_COUNT; ++cycle_idx) {
      order.price = 100 + symbol_idx * CYCLE_COUNT + cycle_idx;
      order.side = 0;
      order.size = 1;
      exchange.cancel(symbol_id, exchange.submit(symbol_id, order));
      order.side = 1;
      order.size = 10;
      exchange.submit(symbol_id, order);
      order.side = 0;
      exchange.submit(symbol_id, order);
    }
  }
}

struct ScaleResult {
  double rate;
  double imbalance;
};

ScaleResult runPlacement(Placement placement, Timing timing, const std::vector<int>& shard_cpus,
                         const std::vector<Field>& symbols, const Traffic& initial,
                         const Traffic& traffic) {
  OB::ShardedExchange exchange(SHARD_COUNT, shard_cpus);
  std::vector<uint32_t> symbol_ids;
  switch (placement) {
    case Placement::hash:
      symbol_ids.reserve(symbols.size());
      for (const Field& symbol : symbols) symbol_ids.push_back(exchange.registerSymbol(symbol));
      break;
    case Placement::initial:
      symbol_ids = exchange.registerSymbolsWeighted(symbols, initial.weights);
      break;
    case Placement::phase:
      symbol_ids = exchange.registerSymbolsWeighted(symbols, traffic.weights);
      break;
  }

  exchange.start();
  submitRound(exchange, symbol_ids, symbols, traffic);
  exchange.stop();
  exchange.resetExecutionCounts();

  double seconds = 0;
  switch (timing) {
    case Timing::pipeline: {
      exchange.start();
      const auto start = std::chrono::steady_clock::now();
      for (uint32_t round_idx = 0; round_idx < ROUND_COUNT; ++round_idx)
        submitRound(exchange, symbol_ids, symbols, traffic);
      exchange.drain();
      seconds = std::chrono::duration<double>(std::chrono::steady_clock::now() - start).count();
      exchange.stop();
      break;
    }
    case Timing::drain:
      static_assert(ROUND_COUNT % ROUNDS_PER_WINDOW == 0);
      for (uint32_t window_idx = 0; window_idx < ROUND_COUNT / ROUNDS_PER_WINDOW; ++window_idx) {
        // preload one bounded window
        for (uint32_t round_idx = 0; round_idx < ROUNDS_PER_WINDOW; ++round_idx)
          submitRound(exchange, symbol_ids, symbols, traffic);
        const auto start = std::chrono::steady_clock::now();
        exchange.start();
        exchange.stop();
        seconds += std::chrono::duration<double>(std::chrono::steady_clock::now() - start).count();
      }
      break;
  }

  const uint64_t cycles = uint64_t{ROUND_COUNT} * traffic.schedule.size() * CYCLE_COUNT;
  const uint64_t execution_count = exchange.totalExecutions();
  if (execution_count != cycles * EXECUTIONS_PER_CYCLE) {
    std::fprintf(stderr, "execution mismatch: got %llu, expected %llu\n",
                 static_cast<unsigned long long>(execution_count),
                 static_cast<unsigned long long>(cycles * EXECUTIONS_PER_CYCLE));
    return {};
  }
  return {static_cast<double>(cycles * MESSAGES_PER_CYCLE) / seconds / 1e6,
          static_cast<double>(exchange.MaxExecutions()) * SHARD_COUNT / execution_count};
}

int runScale() {
  const std::vector<int> cpus = cputopo::pick_cpus(SHARD_COUNT + 1);
  if (cpus.size() < SHARD_COUNT + 1) {
    std::fprintf(stderr, "scale requires %u physical cores\n", SHARD_COUNT + 1);
    return 1;
  }
  const std::vector<int> shard_cpus(cpus.begin(), cpus.begin() + SHARD_COUNT);
  cputopo::pin_this_thread(cpus.back());
  std::printf("worker CPUs %d %d %d %d, producer CPU %d\n",
              cpus[0], cpus[1], cpus[2], cpus[3], cpus.back());
  std::printf("%-8s %-8s %-8s %-14s %-10s %10s %10s %10s %10s\n",
              "symbols", "traffic", "timing", "placement", "messages", "min M/s", "med M/s", "max M/s", "max/mean");

  for (const uint32_t symbol_count : SYMBOL_COUNTS) {
    std::vector<Field> symbols(symbol_count);
    std::vector<uint32_t> shuffled(symbol_count);
    for (uint32_t symbol_idx = 0; symbol_idx < symbol_count; ++symbol_idx) {
      symbols[symbol_idx] = makeSymbol(symbol_idx);
      shuffled[symbol_idx] = symbol_idx;
    }
    std::mt19937 rng(42);
    std::shuffle(shuffled.begin(), shuffled.end(), rng);
    const Traffic initial = makeTraffic(shuffled, 0);
    const Traffic shifted = makeTraffic(shuffled, HOT_COUNT);

    for (const Traffic* traffic : {&initial, &shifted}) {
      const size_t placement_count = traffic == &initial ? 2 : 3;
      const size_t message_count = ROUND_COUNT * traffic->schedule.size() * CYCLE_COUNT * MESSAGES_PER_CYCLE;
      for (const Timing timing : TIMINGS) {
        ScaleResult samples[std::size(PLACEMENTS)][TRIAL_COUNT]{};
        for (size_t trial_idx = 0; trial_idx < TRIAL_COUNT; ++trial_idx) {
          for (size_t idx = 0; idx < placement_count; ++idx) {
            const size_t placement_idx = (idx + trial_idx) % placement_count;
            ScaleResult& sample = samples[placement_idx][trial_idx];
            sample = runPlacement(PLACEMENTS[placement_idx].placement, timing, shard_cpus, symbols, initial, *traffic);
            if (sample.rate == 0) return 1;
          }
        }

        for (size_t idx = 0; idx < placement_count; ++idx) {
          auto& trials = samples[idx];
          std::sort(std::begin(trials), std::end(trials),
                    [](const ScaleResult& lhs, const ScaleResult& rhs) { return lhs.rate < rhs.rate; });
          std::printf("%-8u %-8s %-8s %-14s %-10zu %10.2f %10.2f %10.2f %10.2f\n",
                      symbol_count, traffic == &initial ? "initial" : "shifted",
                      timing == Timing::pipeline ? "pipeline" : "drain", PLACEMENTS[idx].name,
                      message_count, trials[0].rate, trials[TRIAL_COUNT / 2].rate,
                      trials[TRIAL_COUNT - 1].rate, trials[TRIAL_COUNT / 2].imbalance);
        }
        std::fflush(stdout);
      }
    }
  }
  return 0;
}

}  // namespace


int main(int argc, char** argv) {
  if (argc == 2 && std::strcmp(argv[1], "--scale") == 0) return runScale();
  if (argc != 1) {
    std::fprintf(stderr, "usage: %s [--scale]\n", argv[0]);
    return 2;
  }
  printf(
      "=== A. Monte Carlo: load imbalance ratio (max shard / ideal average), "
      "1.0 = perfect ===\n");
  printf("%-8s %-8s %-10s %-14s %-14s %-14s %-14s\n",
         "shards",
         "symbols",
         "trials",
         "hash avg",
         "hash worst",
         "LPT avg",
         "LPT worst");

  std::mt19937 rng(42);
  const int trials = 2000;
  for (int numShards : {4, 6, 8, 12}) {
    for (int numSymbols : {10, 20, 40}) {
      double hashSum = 0.0, hashWorst = 0.0, lptSum = 0.0, lptWorst = 0.0;
      for (int t = 0; t < trials; ++t) {
        // Zipf-ish weight ~ 1/rank, mimics heavy tailed venue volume; ranks
        // shuffled onto random names so hash placement cannot know which is hot.
        std::vector<Field> symbols(static_cast<size_t>(numSymbols));
        std::vector<double> weights(static_cast<size_t>(numSymbols));
        std::vector<int> ids(static_cast<size_t>(numSymbols));
        for (int i = 0; i < numSymbols; ++i) ids[static_cast<size_t>(i)] = i;
        std::shuffle(ids.begin(), ids.end(), rng);
        for (int rank = 0; rank < numSymbols; ++rank) {
          const int symId = ids[static_cast<size_t>(rank)];
          symbols[static_cast<size_t>(symId)] = makeSymbol(rng() % 1000000);
          weights[static_cast<size_t>(symId)] =
              1.0 / static_cast<double>(rank + 1);
        }
        const double h =
            hashImbalance(symbols, weights, static_cast<size_t>(numShards));
        const double l = lptImbalance(weights, static_cast<size_t>(numShards));
        hashSum += h;
        hashWorst = std::max(hashWorst, h);
        lptSum += l;
        lptWorst = std::max(lptWorst, l);
      }
      printf("%-8d %-8d %-10d %-14.2f %-14.2f %-14.2f %-14.2f\n",
             numShards,
             numSymbols,
             trials,
             hashSum / trials,
             hashWorst,
             lptSum / trials,
             lptWorst);
    }
  }

  printf(
      "\n=== B. 1 concrete live run: real submit()/drain(), skewed feed ===\n");
  const int numShards = 6;
  const int numHot = 4;
  const int numCold = 16;
  // bound preload by default lane capacity
  const int hotOrders = 500000;
  const int coldOrders = 5000;

  std::vector<Field> symbols;
  std::vector<double> weights;
  for (int i = 0; i < numHot; ++i) {
    symbols.push_back(makeSymbol(i));
    weights.push_back(static_cast<double>(hotOrders));
  }
  for (int i = 0; i < numCold; ++i) {
    symbols.push_back(makeSymbol(100 + i));
    weights.push_back(static_cast<double>(coldOrders));
  }

  auto runPlacement = [&](bool weighted) -> double {
    OB::ShardedExchange exch(numShards);
    std::vector<uint32_t> ids;
    if (weighted) {
      ids = exch.registerSymbolsWeighted(symbols, weights);
    } else {
      ids.resize(symbols.size());
      for (size_t i = 0; i < symbols.size(); ++i)
        ids[i] = exch.registerSymbol(symbols[i]);
    }

    t_order order{};
    order.symbol = Field{};
    order.trader = Field{};
    order.side = 0;
    order.size = 100;

    // Preload before start(): isolates the parallel drain phase (what placement
    // affects) from producer enqueue cost, which dominates and hides the effect otherwise.
    for (size_t i = 0; i < symbols.size(); ++i) {
      const int count = static_cast<int>(weights[i]);
      for (int k = 0; k < count; ++k) {
        order.side = static_cast<uint8_t>(k % 2);
        order.price = static_cast<t_price>(100 + (k % 50));
        exch.submit(ids[i], order);
      }
    }

    const auto t0 = std::chrono::steady_clock::now();
    exch.start();
    exch.stop();  // drains every shard's backlog + joins
    const auto t1 = std::chrono::steady_clock::now();
    return std::chrono::duration<double>(t1 - t0).count();
  };

  // Min of 5 repeats each: isolates the real placement effect from
  // scheduling/pinning noise on a workload this small (tens of ms).
  auto minOf = [&](bool weighted) {
    double best = 1e9;
    for (int i = 0; i < 5; ++i) best = std::min(best, runPlacement(weighted));
    return best;
  };
  const double hashSecs = minOf(false);
  const double lptSecs = minOf(true);
  printf(
      "hash placement: %.4fs (best of 5)\nLPT placement:  %.4fs (best of 5)\n",
      hashSecs,
      lptSecs);
  printf("%.1fx %s with weighted placement\n",
         hashSecs / lptSecs,
         hashSecs > lptSecs ? "faster" : "slower");
  return 0;
}
