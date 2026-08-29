// Aggregate throughput of ShardedExchange vs shard count and producer count.
//
// Each shard replays the same feed (score_feed.h) from a fresh book, so
// shard count is the only variable between rows. Every replica produces
// 33774 executions/pass (PERFORMANCE.md diff test: 101322 / 3 replays).
// Correctness check on every row: total execs == 33774 * numShards * replays.
//
// 4 tables:
//   pipeline, P=1        : 1 producer feeds all shards. Baseline, shows
//                          the flat ceiling (producer's own enqueue cost
//                          is the bottleneck, see PERFORMANCE.md).
//   pipeline, sweep       : P producers, each owns a disjoint shard subset
//                          (shard.h's fix). N+P held at a fixed core
//                          budget: shards per producer.
//   pipeline, per-shard    : inverse. 1 shard, P producers each on their
//                          own lane (shard.h's multi-lane support) and
//                          own symbol on that shard: producers per shard.
//   matching-only         : queue preloaded before start(), timed region
//                          is pure limit()/cancel(). Answers "do engines
//                          scale linearly", the core claim behind sharding.
#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <thread>
#include <vector>

#include "cpu_topology.h"
#include "score_feed.h"
#include "shard.h"

namespace {
constexpr long long kExecsPerReplay = 33774;
}


// Per-shard counter (shard.h's t_currentShard), not a shared atomic:
// a shared counter serializes every shard's trades on 1 line, hides
// the scaling this file measures.
void execution(t_execution) {
  if (OB::t_currentShard != nullptr) OB::t_currentShard->recordExecution();
}


namespace {

Field makeSymbol(int s) {
  return Field{static_cast<char>('A' + (s / 26)),
               static_cast<char>('A' + (s % 26)),
               'Y',
               'M'};
}

// Explicit placement, not registerSymbol()'s hash: a hash collision would
// multiply 1 shard's queued volume unpredictably (see shard.h).
std::vector<uint32_t> registerOneSymbolPerShard(OB::ShardedExchange& exch,
                                                int numShards) {
  std::vector<uint32_t> symbolIds;
  symbolIds.reserve(static_cast<size_t>(numShards));
  for (int s = 0; s < numShards; ++s) {
    symbolIds.push_back(
        exch.registerSymbolOnShard(makeSymbol(s), static_cast<uint32_t>(s)));
  }
  return symbolIds;
}

// Whole feed to symbol s, then s+1, vs round-robin. Tests whether pipeline
// cost is fixed-per-order (this wouldn't move it) or destination-switch
// cost, localBatch_ churn across shards (this would).
void feedOncePerDestination(OB::ShardedExchange& exch,
                            const std::vector<uint32_t>& symbolIds,
                            size_t n) {
  for (uint32_t symbolId : symbolIds) {
    for (size_t i = 0; i < n; ++i) {
      if (raw_feed[i].price == 0) {
        exch.cancel(symbolId, raw_feed[i].size);
      } else {
        exch.submit(symbolId, raw_feed[i]);
      }
    }
  }
}

void feedOnce(OB::ShardedExchange& exch,
              const std::vector<uint32_t>& symbolIds,
              size_t n) {
  for (size_t i = 0; i < n; ++i) {
    for (uint32_t symbolId : symbolIds) {
      if (raw_feed[i].price == 0) {
        exch.cancel(symbolId, raw_feed[i].size);
      } else {
        exch.submit(symbolId, raw_feed[i]);
      }
    }
  }
}

// Whole feed to 1 symbol, submitBatch() on each consecutive run of adds
// (avg run length 2.01 orders in this feed, max 17, per-order interleaved
// cancels break every run), cancel() individually per cancel (no batch
// API for cancels, and grouping across a cancel would submit orders the
// feed expects processed before that cancel fires).
void feedSymbolBatched(OB::ShardedExchange& exch, uint32_t symbolId, size_t n) {
  size_t i = 0;
  while (i < n) {
    if (raw_feed[i].price == 0) {
      exch.cancel(symbolId, raw_feed[i].size);
      ++i;
    } else {
      size_t j = i;
      while (j < n && raw_feed[j].price != 0) ++j;
      exch.submitBatch(symbolId, &raw_feed[i], static_cast<uint32_t>(j - i));
      i = j;
    }
  }
}

void feedOncePerDestinationBatched(OB::ShardedExchange& exch,
                                   const std::vector<uint32_t>& symbolIds,
                                   size_t n) {
  for (uint32_t symbolId : symbolIds) feedSymbolBatched(exch, symbolId, n);
}

void printRow(int numShards,
              long long totalOrders,
              double secs,
              long long execs,
              long long expectedExecs) {
  printf("%-7d %14lld %10.4f %14.1f %16.1f",
         numShards,
         totalOrders,
         secs,
         static_cast<double>(totalOrders) / secs / 1e6,
         static_cast<double>(totalOrders) / secs / 1e6 / numShards);
  if (execs != expectedExecs) {
    printf("  MISMATCH: executions=%lld expected=%lld", execs, expectedExecs);
  }
  printf("\n");
}

// /core divides by numShards+numProducers: producers spend cores too.
void printPipelineRow(int numShards,
                      int numProducers,
                      long long totalOrders,
                      double secs,
                      long long execs,
                      long long expectedExecs) {
  const int cores = numShards + numProducers;
  printf("%-7d %-10d %-6d %14lld %10.4f %14.1f %16.1f",
         numShards,
         numProducers,
         cores,
         totalOrders,
         secs,
         static_cast<double>(totalOrders) / secs / 1e6,
         static_cast<double>(totalOrders) / secs / 1e6 / cores);
  if (execs != expectedExecs) {
    printf("  MISMATCH: executions=%lld expected=%lld", execs, expectedExecs);
  }
  printf("\n");
}

// 1 partitioned-producer thread: submits/cancels only mySymbols, replays
// times. Pins, then spins on go: spawn/affinity cost stays out of timing.
void runProducer(OB::ShardedExchange& exch,
                 const std::vector<uint32_t>& mySymbols,
                 size_t n,
                 int replays,
                 bool perDestination,
                 int cpu,
                 const std::atomic<bool>& go) {
  cputopo::pin_this_thread(cpu);
  cputopo::maybe_set_realtime();
  while (!go.load(std::memory_order_acquire)) std::this_thread::yield();
  for (int r = 0; r < replays; ++r) {
    if (perDestination)
      feedOncePerDestination(exch, mySymbols, n);
    else
      feedOnce(exch, mySymbols, n);
    if (r + 1 < replays) {
      for (uint32_t id : mySymbols) exch.resetSymbol(id);
    }
  }
}

// 1 sweep row: numShards matchers, numProducers producers, each owning a
// contiguous disjoint slice of symbolIds. False on skip: fewer than
// numShards+numProducers quiet cores available.
bool runMultiProducerPipeline(int numShards,
                              int numProducers,
                              size_t n,
                              int replays,
                              bool perDestination) {
  const std::vector<int> cpus = cputopo::pick_cpus(numShards + numProducers);
  if (static_cast<int>(cpus.size()) < numShards + numProducers) {
    printf(
        "%-7d %-10d %-6d   skipped: only %zu quiet physical cores "
        "available, need %d\n",
        numShards,
        numProducers,
        numShards + numProducers,
        cpus.size(),
        numShards + numProducers);
    return false;
  }
  const std::vector<int> shardCpus(cpus.begin(), cpus.begin() + numShards);
  const std::vector<int> producerCpus(cpus.begin() + numShards, cpus.end());

  OB::ShardedExchange exch(numShards, shardCpus);
  std::vector<uint32_t> symbolIds = registerOneSymbolPerShard(exch, numShards);
  exch.start();

  // Untimed warm-up, single main thread, before any producer exists: no race.
  if (perDestination)
    feedOncePerDestination(exch, symbolIds, n);
  else
    feedOnce(exch, symbolIds, n);
  for (uint32_t id : symbolIds) exch.resetSymbol(id);
  exch.drain();
  exch.resetExecutionCounts();

  // Contiguous split: producer p gets symbolIds[base*p+min(p,extra) ..).
  std::vector<std::vector<uint32_t>> slices(static_cast<size_t>(numProducers));
  const int base = numShards / numProducers;
  const int extra = numShards % numProducers;
  int idx = 0;
  for (int p = 0; p < numProducers; ++p) {
    const int count = base + (p < extra ? 1 : 0);
    slices[static_cast<size_t>(p)].assign(symbolIds.begin() + idx,
                                          symbolIds.begin() + idx + count);
    idx += count;
  }

  std::atomic<bool> go{false};
  std::vector<std::thread> producers;
  producers.reserve(static_cast<size_t>(numProducers));
  for (int p = 0; p < numProducers; ++p) {
    producers.emplace_back(runProducer,
                           std::ref(exch),
                           std::cref(slices[static_cast<size_t>(p)]),
                           n,
                           replays,
                           perDestination,
                           producerCpus[static_cast<size_t>(p)],
                           std::cref(go));
  }

  const auto t0 = std::chrono::steady_clock::now();
  go.store(true, std::memory_order_release);
  for (std::thread& t : producers) t.join();
  exch.stop();  // drains rest + joins shards, stays inside timed region
  const auto t1 = std::chrono::steady_clock::now();

  printPipelineRow(numShards,
                   numProducers,
                   static_cast<long long>(n) * numShards * replays,
                   std::chrono::duration<double>(t1 - t0).count(),
                   static_cast<long long>(exch.totalExecutions()),
                   kExecsPerReplay * numShards * replays);
  return true;
}

// 1 row of the producers-per-shard sweep: 1 shard, numProducers lanes,
// each lane its own symbol/book, each fed by its own pinned producer
// thread. Inverse of runMultiProducerPipeline: there N shards split P
// producers, here 1 shard is fed by P producers via P lanes.
bool runProducersPerShardPipeline(int numProducers,
                                  size_t n,
                                  int replays,
                                  bool perDestination) {
  const std::vector<int> cpus = cputopo::pick_cpus(1 + numProducers);
  if (static_cast<int>(cpus.size()) < 1 + numProducers) {
    printf(
        "%-7d %-10d %-6d   skipped: only %zu quiet physical cores "
        "available, need %d\n",
        1,
        numProducers,
        1 + numProducers,
        cpus.size(),
        1 + numProducers);
    return false;
  }
  const int shardCpu = cpus[0];
  const std::vector<int> producerCpus(cpus.begin() + 1, cpus.end());

  OB::ShardedExchange exch(1, {shardCpu});
  std::vector<uint32_t> symbolIds;
  symbolIds.reserve(static_cast<size_t>(numProducers));
  symbolIds.push_back(exch.registerSymbolOnShard(makeSymbol(0), 0, 0));
  for (int p = 1; p < numProducers; ++p) {
    symbolIds.push_back(
        exch.registerSymbolOnShard(makeSymbol(p), 0, exch.addLaneToShard(0)));
  }
  exch.start();

  // Untimed warm-up, single main thread, before any producer exists: no race.
  if (perDestination)
    feedOncePerDestination(exch, symbolIds, n);
  else
    feedOnce(exch, symbolIds, n);
  for (uint32_t id : symbolIds) exch.resetSymbol(id);
  exch.drain();
  exch.resetExecutionCounts();

  // 1 symbol per producer: each thread's slice is a singleton.
  std::vector<std::vector<uint32_t>> singles(static_cast<size_t>(numProducers));
  for (int p = 0; p < numProducers; ++p)
    singles[static_cast<size_t>(p)] = {symbolIds[static_cast<size_t>(p)]};

  std::atomic<bool> go{false};
  std::vector<std::thread> producers;
  producers.reserve(static_cast<size_t>(numProducers));
  for (int p = 0; p < numProducers; ++p) {
    producers.emplace_back(runProducer,
                           std::ref(exch),
                           std::cref(singles[static_cast<size_t>(p)]),
                           n,
                           replays,
                           perDestination,
                           producerCpus[static_cast<size_t>(p)],
                           std::cref(go));
  }

  const auto t0 = std::chrono::steady_clock::now();
  go.store(true, std::memory_order_release);
  for (std::thread& t : producers) t.join();
  exch.stop();
  const auto t1 = std::chrono::steady_clock::now();

  printPipelineRow(1,
                   numProducers,
                   static_cast<long long>(n) * numProducers * replays,
                   std::chrono::duration<double>(t1 - t0).count(),
                   static_cast<long long>(exch.totalExecutions()),
                   kExecsPerReplay * numProducers * replays);
  return true;
}

enum class FeedMode { kRoundRobin, kPerDestination, kBatched };

// Producer cost in isolation: exch.start() never called, so nothing
// drains concurrently, this times pure submit()/cancel() enqueue, no
// cross-core traffic, no matcher competing for the number. Pipeline
// tables above time producer+matcher+drain together and can't tell
// which side binds; this is what actually isolates producer throughput.
// replays capped well under kQueueCapacity/n (~58 for this feed) so
// publish() never blocks waiting for a consumer that isn't running.
void runProducerOnly(int replays, FeedMode mode) {
  const size_t n = sizeof(raw_feed) / sizeof(t_order);
  OB::ShardedExchange exch(1);
  std::vector<uint32_t> symbolIds = registerOneSymbolPerShard(exch, 1);

  const auto t0 = std::chrono::steady_clock::now();
  for (int r = 0; r < replays; ++r) {
    if (mode == FeedMode::kBatched)
      feedOncePerDestinationBatched(exch, symbolIds, n);
    else if (mode == FeedMode::kPerDestination)
      feedOncePerDestination(exch, symbolIds, n);
    else
      feedOnce(exch, symbolIds, n);
    // Must reset between replays, same as every other benchmark here:
    // without it, orders pile up across replays with no consumer ever
    // cancelling them out, overflowing OrderBook's fixed-size arena
    // (no bounds check) and corrupting adjacent heap memory.
    if (r + 1 < replays) {
      for (uint32_t id : symbolIds) exch.resetSymbol(id);
    }
  }
  const auto t1 = std::chrono::steady_clock::now();

  // Untimed cleanup: drain and join, not part of the producer-only number.
  exch.start();
  exch.drain();
  exch.stop();

  const double secs = std::chrono::duration<double>(t1 - t0).count();
  const long long totalOrders = static_cast<long long>(n) * replays;
  printf("%-10d %10.4f %14.1f %12.2f\n",
         replays,
         secs,
         static_cast<double>(totalOrders) / secs / 1e6,
         secs * 1e9 / static_cast<double>(totalOrders));
}

}  // namespace


int main(int argc, char** argv) {
  const size_t n = sizeof(raw_feed) / sizeof(t_order);
  const int maxShards =
      argc > 1 ? atoi(argv[1])
               : static_cast<int>(std::thread::hardware_concurrency());
  const int replays = argc > 2 ? atoi(argv[2]) : 2000;
  const bool perDestination = argc > 3 && atoi(argv[3]) != 0;
  const int sweepReplays = argc > 4 ? atoi(argv[4]) : replays / 4;

  printf("feed: %zu orders/replay, replicated one-per-shard\n\n", n);

  printf("=== producer-only: submit() with no consumer draining ===\n");
  printf("%-16s %-10s %10s %14s %12s\n",
         "mode",
         "replays",
         "time_s",
         "M orders/s",
         "ns/order");
  // 40: fits kQueueCapacity, matches matching-only's preload count.
  // 3 modes, same feed, same replay count: round-robin/per-destination
  // are submit()/cancel() 1 order at a time; batched groups consecutive
  // same-symbol adds into submitBatch() calls (avg run length 2.01
  // orders in this feed, cancels never batched, see feedSymbolBatched).
  printf("round-robin      ");
  runProducerOnly(40, FeedMode::kRoundRobin);
  printf("per-destination  ");
  runProducerOnly(40, FeedMode::kPerDestination);
  printf("batched          ");
  runProducerOnly(40, FeedMode::kBatched);

  printf(
      "\n=== pipeline, P=1: 1 producer feeds all shards (%d replays, %s) "
      "===\n",
      replays,
      perDestination ? "per-destination" : "round-robin");
  printf("%-7s %14s %10s %14s %16s\n",
         "shards",
         "total_orders",
         "time_s",
         "M orders/s",
         "M orders/s/core");

  for (int numShards = 1; numShards <= maxShards; ++numShards) {
    OB::ShardedExchange exch(numShards);
    std::vector<uint32_t> symbolIds =
        registerOneSymbolPerShard(exch, numShards);

    exch.start();

    // Untimed warm-up: first-touch page faults happen here, not in the timed region.
    if (perDestination)
      feedOncePerDestination(exch, symbolIds, n);
    else
      feedOnce(exch, symbolIds, n);
    for (uint32_t id : symbolIds) exch.resetSymbol(id);
    exch.drain();  // must finish before resetting counters, or warm-up execs get counted
    exch.resetExecutionCounts();

    const auto t0 = std::chrono::steady_clock::now();
    for (int r = 0; r < replays; ++r) {
      if (perDestination)
        feedOncePerDestination(exch, symbolIds, n);
      else
        feedOnce(exch, symbolIds, n);
      if (r + 1 < replays) {
        for (uint32_t id : symbolIds) exch.resetSymbol(id);
      }
    }
    exch.stop();  // drains every queue + joins: full processing, not just enqueue
    const auto t1 = std::chrono::steady_clock::now();

    printRow(numShards,
             static_cast<long long>(n) * numShards * replays,
             std::chrono::duration<double>(t1 - t0).count(),
             static_cast<long long>(exch.totalExecutions()),
             kExecsPerReplay * numShards * replays);
  }

  printf(
      "\n=== pipeline, sweep: N shards / P producers, N+P fixed at %d "
      "cores, P<=N (%s) ===\n",
      maxShards,
      perDestination ? "per-destination" : "round-robin");
  printf("%-7s %-10s %-6s %14s %10s %14s %16s\n",
         "shards",
         "producers",
         "cores",
         "total_orders",
         "time_s",
         "M orders/s",
         "M orders/s/core");

  // Same total_orders every row: replays scaled per-row so rows are
  // comparable on time_s alone. P capped at N: a producer with 0 shards
  // does nothing (idle core, not a real config).
  const long long targetOrders =
      static_cast<long long>(n) * (maxShards - 1) * sweepReplays;
  for (int numProducers = 1; numProducers <= maxShards / 2; ++numProducers) {
    const int numShards = maxShards - numProducers;
    const int rowReplays = static_cast<int>(std::max<long long>(
        1, targetOrders / (static_cast<long long>(n) * numShards)));
    runMultiProducerPipeline(
        numShards, numProducers, n, rowReplays, perDestination);
  }

  printf(
      "\n=== pipeline, per-shard: 1 shard / P producers, each own lane "
      "(1+P cores, %s) ===\n",
      perDestination ? "per-destination" : "round-robin");
  printf("%-7s %-10s %-6s %14s %10s %14s %16s\n",
         "shards",
         "producers",
         "cores",
         "total_orders",
         "time_s",
         "M orders/s",
         "M orders/s/core");

  for (int numProducers = 1; numProducers < maxShards; ++numProducers) {
    runProducersPerShardPipeline(numProducers, n, sweepReplays, perDestination);
  }

  const int preloadReplays = 40;  // fits shard.h's kQueueCapacity (1<<21)
  printf(
      "\n=== matching-only: preloaded before start, no producer cost "
      "(%d replays/shard) ===\n\n",
      preloadReplays);
  printf("%-7s %14s %10s %14s %16s\n",
         "shards",
         "total_orders",
         "time_s",
         "M orders/s",
         "M orders/s/core");

  for (int numShards = 1; numShards <= maxShards; ++numShards) {
    OB::ShardedExchange exch(numShards);
    std::vector<uint32_t> symbolIds =
        registerOneSymbolPerShard(exch, numShards);

    // Queue everything before start(): no worker running yet, pure enqueue, off the clock.
    for (int r = 0; r < preloadReplays; ++r) {
      feedOnce(exch, symbolIds, n);
      if (r + 1 < preloadReplays) {
        for (uint32_t id : symbolIds) exch.resetSymbol(id);
      }
    }

    exch.resetExecutionCounts();  // safe: no worker running yet
    exch.start();  // untimed: spawn + affinity isn't part of "pure matching"
    const auto t0 = std::chrono::steady_clock::now();
    exch.drain();  // preloaded backlog drains here, workers keep running after
    const auto t1 = std::chrono::steady_clock::now();
    exch.stop();  // untimed cleanup: threads already idle

    printRow(numShards,
             static_cast<long long>(n) * numShards * preloadReplays,
             std::chrono::duration<double>(t1 - t0).count(),
             static_cast<long long>(exch.totalExecutions()),
             kExecsPerReplay * numShards * preloadReplays);
  }
  return 0;
}
