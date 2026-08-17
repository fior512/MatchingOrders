// Aggregate throughput of ShardedExchange as a function of shard count.
//
// Each shard gets its own symbol replaying the exact same feed
// (score_feed.h) from a fresh book, so shard count is the only thing
// that changes between rows: no cross-shard interaction to muddy the
// number. Since every replica sees the identical order arrival sequence
// from an empty book, every replica also produces the identical
// execution count as the single-book engine: 33774 for one pass over
// the feed (PERFORMANCE.md's differential test reports 101322 for three
// replays: 101322 / 3 = 33774). This doubles as a scaling-independent
// correctness check: total executions must equal 33774 * numShards *
// replays exactly, every row, or something is wrong.
//
// Two tables are printed:
//
//   "pipeline"      : the realistic number. One producer thread submits
//                     to all shards, exactly as a single feed handler
//                     would. Bounded by the producer thread's own
//                     enqueue cost once shard count is high enough, same
//                     as any single-producer system, see the note
//                     printed before that table.
//   "matching-only" : isolates the engines from that producer-side cost
//                     by queuing a full run *before* starting the clock,
//                     so the timed region is pure
//                     OrderBook::limit()/cancel() work across shards,
//                     nothing else. This is the number that answers "do
//                     independent engines scale linearly across cores",
//                     the core claim behind sharding at all.
#include <atomic>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <thread>
#include <vector>

#include "shard.h"
#include "score_feed.h"

namespace {
constexpr long long kExecsPerReplay = 33774;
}

// Per-shard, single-writer counter (see shard.h's t_currentShard),
// deliberately not a shared atomic. A shared counter here would
// serialize every shard's trade reporting on one cache line and hide
// the scaling this benchmark exists to measure. An early version of
// this file did exactly that.
void execution(t_execution) {
  if (OB::t_currentShard != nullptr) OB::t_currentShard->recordExecution();
}

namespace {

Field makeSymbol(int s) {
  return Field{static_cast<char>('A' + (s / 26)),
               static_cast<char>('A' + (s % 26)), 'Y', 'M'};
}

// One symbol per shard, explicitly placed rather than routed through
// registerSymbol()'s hash: this benchmark exists to measure per-shard
// scaling cleanly, and a hash collision routing two symbols onto one
// shard would multiply that shard's queued volume unpredictably (see
// registerSymbolOnShard()'s doc comment in shard.h, this is the case it
// warns about).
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

// Per-destination instead of round-robin: submits the whole feed to
// symbol s before moving to s+1, instead of cycling all N destinations
// per order. Discriminates whether pipeline throughput is bottlenecked
// by fixed per-order submit() cost (this wouldn't move it) or by
// destination-switch cost: localBatch_ working-set churn across N
// shards' worth of buffers every single order (this would).
void feedOncePerDestination(OB::ShardedExchange& exch,
                             const std::vector<uint32_t>& symbolIds, size_t n) {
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

void feedOnce(OB::ShardedExchange& exch, const std::vector<uint32_t>& symbolIds,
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

void printRow(int numShards, long long totalOrders, double secs,
              long long execs, long long expectedExecs) {
  printf("%-7d %14lld %10.4f %14.1f %16.1f", numShards, totalOrders, secs,
         static_cast<double>(totalOrders) / secs / 1e6,
         static_cast<double>(totalOrders) / secs / 1e6 / numShards);
  if (execs != expectedExecs) {
    printf("  MISMATCH: executions=%lld expected=%lld", execs, expectedExecs);
  }
  printf("\n");
}

}  // namespace

int main(int argc, char** argv) {
  const size_t n = sizeof(raw_feed) / sizeof(t_order);
  const int maxShards =
      argc > 1 ? atoi(argv[1])
               : static_cast<int>(std::thread::hardware_concurrency());
  const int replays = argc > 2 ? atoi(argv[2]) : 2000;
  const bool perDestination = argc > 3 && atoi(argv[3]) != 0;

  printf("feed: %zu orders/replay, replicated one-per-shard\n\n", n);

  printf("=== pipeline: one producer thread feeds all shards (%d replays, %s "
         "order) ===\n",
         replays, perDestination ? "per-destination" : "round-robin");
  printf("realistic end-to-end number, caps out once the single producer's\n"
         "own enqueue cost exceeds what the matching cores can drain.\n"
         "see bench_sharded's matching-only table below for the engines\n"
         "alone.\n\n");
  printf("%-7s %14s %10s %14s %16s\n", "shards", "total_orders", "time_s",
         "M orders/s", "M orders/s/core");

  for (int numShards = 1; numShards <= maxShards; ++numShards) {
    OB::ShardedExchange exch(numShards);
    std::vector<uint32_t> symbolIds = registerOneSymbolPerShard(exch, numShards);

    exch.start();

    /* Untimed warm-up: first-touch page faults on each ~2.6 MB OrderBook
       happen here, not inside the measured region. */
    if (perDestination) feedOncePerDestination(exch, symbolIds, n);
    else feedOnce(exch, symbolIds, n);
    for (uint32_t id : symbolIds) exch.resetSymbol(id);
    exch.drain(); /* must finish before resetting the counters below, or
                     some warm-up executions get counted as "measured" */
    exch.resetExecutionCounts();

    const auto t0 = std::chrono::steady_clock::now();
    for (int r = 0; r < replays; ++r) {
      if (perDestination) feedOncePerDestination(exch, symbolIds, n);
      else feedOnce(exch, symbolIds, n);
      if (r + 1 < replays) {
        for (uint32_t id : symbolIds) exch.resetSymbol(id);
      }
    }
    exch.stop(); /* drains every shard's queue, then joins: the measured
                    region covers full processing, not just enqueue */
    const auto t1 = std::chrono::steady_clock::now();

    printRow(numShards, static_cast<long long>(n) * numShards * replays,
              std::chrono::duration<double>(t1 - t0).count(),
              static_cast<long long>(exch.totalExecutions()),
              kExecsPerReplay * numShards * replays);
  }

  const int preloadReplays = 40; /* fits shard.h's kQueueCapacity (1<<21) */
  printf("\n=== matching-only: preloaded before start, no producer cost in "
         "the timed region (%d replays/shard) ===\n\n",
         preloadReplays);
  printf("%-7s %14s %10s %14s %16s\n", "shards", "total_orders", "time_s",
         "M orders/s", "M orders/s/core");

  for (int numShards = 1; numShards <= maxShards; ++numShards) {
    OB::ShardedExchange exch(numShards);
    std::vector<uint32_t> symbolIds = registerOneSymbolPerShard(exch, numShards);

    /* Queue every command before start(): with no worker thread running
       yet, nothing is drained concurrently, so this really is pure
       enqueueing, off the clock. */
    for (int r = 0; r < preloadReplays; ++r) {
      feedOnce(exch, symbolIds, n);
      if (r + 1 < preloadReplays) {
        for (uint32_t id : symbolIds) exch.resetSymbol(id);
      }
    }

    exch.resetExecutionCounts(); /* safe here: no worker is running yet */
    exch.start(); /* untimed: thread spawn + affinity setup does not belong
                     in a "pure matching" number */
    const auto t0 = std::chrono::steady_clock::now();
    exch.drain(); /* the entire preloaded backlog drains here; workers keep
                     running afterward, unlike stop() */
    const auto t1 = std::chrono::steady_clock::now();
    exch.stop(); /* untimed cleanup: threads are already idle by now */

    printRow(numShards,
              static_cast<long long>(n) * numShards * preloadReplays,
              std::chrono::duration<double>(t1 - t0).count(),
              static_cast<long long>(exch.totalExecutions()),
              kExecsPerReplay * numShards * preloadReplays);
  }
  return 0;
}
