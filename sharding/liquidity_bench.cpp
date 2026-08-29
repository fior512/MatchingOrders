// Does weighted (LPT) symbol placement beat hash placement under skewed
// per-symbol volume? registerSymbol() (hash) is liquidity-blind: 2
// high-volume symbols can collide onto 1 shard by chance. See shard.h's
// registerSymbolsWeighted().
//
// 2 parts:
//   A. Monte Carlo, no threads: load-imbalance ratio (max shard weight /
//      ideal average) for hash vs LPT, many random skewed weight sets.
//   B. 1 concrete live run: real ShardedExchange, real submit()/drain(),
//      wall-clock time to drain a skewed feed, hash vs LPT placement.

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <random>
#include <vector>

#include "shard.h"
#include "types.h"

// Per-shard counter (shard.h's t_currentShard), same as sharding/bench.cpp.
// Not used by this bench's own measurements (wall-clock only), but
// order_book.cpp calls it on every fill - must be defined to link.
void execution(t_execution) {
  if (OB::t_currentShard != nullptr) OB::t_currentShard->recordExecution();
}


namespace {

// Same FNV-1a formula as ShardedExchange::hashSymbol() (private there) -
// duplicated here only to compute the imbalance stat for part A without
// spinning up real shards per trial.
uint32_t hashSymbol(const Field& symbol) {
  uint32_t h = 2166136261u;
  for (char c : symbol) {
    h ^= static_cast<unsigned char>(c);
    h *= 16777619u;
  }
  return h;
}

Field makeSymbol(int i) {
  Field f{};
  snprintf(f.data(), f.size(), "S%03d", i);
  return f;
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

}  // namespace


int main() {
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
        // Skewed weights: a real venue's per-symbol volume is heavy-tailed
        // (a handful of liquid names dominate). Zipf-ish: weight ~ 1/rank,
        // ranks shuffled onto random symbol names so hash placement can't
        // "know" which name is hot.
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
  const int numHot = 4;    // heavy symbols
  const int numCold = 16;  // near-idle symbols
  // Sized with margin: every symbol on 1 shard shares that shard's 1
  // default-lane queue (capacity 2^21, see shard.h), not a queue each -
  // 2 hot symbols colliding on 1 shard (hash's worst case here) plus
  // however many cold symbols land there too must still fit, since this
  // preloads before start() and nothing drains until the timed region
  // begins. Large enough that real matching-engine time (~3 ns/order,
  // not this box's thread-startup noise) dominates the measurement.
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

    // Preload every symbol's orders BEFORE start(): submitOrder() only
    // pushes into the lane's SPSC queue, doesn't need a running consumer.
    // Isolates the parallel drain phase (what placement actually affects)
    // from a single producer thread's own enqueue cost (what dominated -
    // and hid the effect - when start() ran first: matches this repo's
    // own earlier finding that a lone producer's enqueue cost is the P=1
    // ceiling, see "Partitioned producers" section above).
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
