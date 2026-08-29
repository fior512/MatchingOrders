#pragma once

// Symbol-sharded, multi-core matching. N independent OrderBooks, one per
// physical core, no lock, no shared state. Routing/lifecycle glue only,
// does not speed up matching itself, just runs N pipelines at once.
//
// Topology: N Shard workers, each pinned to 1 physical core, owning 1
// command queue + 1 OrderBook per symbol assigned to it. Symbol -> shard
// is fixed at registerSymbol() time.
//
// Threading: each shard has 1+ lanes, each lane is its own SPSC queue,
// exactly 1 producer thread per lane. Multiple producers OK per shard if
// each owns a distinct lane (addLane()). 2 producers on the same lane
// corrupts localCounter (plain int, not atomic) and that lane's batch
// buffer (single-writer). See bench_sharded.cpp for both experiments:
// N shards / P producers (1 lane/shard, partitioned by shard), and
// producers-per-shard (1 shard, multiple lanes).

#include <algorithm>
#include <atomic>
#include <cstdint>
#include <memory>
#include <thread>
#include <vector>

#include "cpu_topology.h"
#include "order_book.h"
#include "spsc_queue.h"
#include "types.h"

namespace OB {

// Which shard is running, set for Shard::run()'s duration. Lets
// execution() (free fn, shared across every OrderBook) find its shard
// without shared state. A shared atomic counter instead serializes every
// shard's trades on 1 cache line, kills the scaling this file exists for.
class Shard;
inline thread_local Shard* t_currentShard = nullptr;

// order/orderid are mutually exclusive (order valid iff type==Add, orderid
// iff type==Cancel), union instead of 2 fields: 40 -> 32 bytes, fewer
// bytes moved per flush()/consume() batch copy (256 Commands/batch).
struct Command {
  enum Type : uint8_t { Add, Cancel, Reset } type;
  uint32_t bookId;  // index into the owning shard's books_
  union {
    t_order order;      // valid when type == Add
    t_orderid orderid;  // valid when type == Cancel (book-local id)
  };
};

// 1 matching pipeline: worker thread pinned to 1 core, owns 1 OrderBook
// per symbol, drains all its lanes. No shared state with other shards.
// Lane 0 always exists (the common case: 1 producer, 1 shard). Extra
// lanes are for the producers-per-shard experiment, see bench_sharded.cpp.
class Shard {
 public:
  explicit Shard(int cpu) : cpu_(cpu) {}

  // Not safe once start() has run.
  uint32_t addBook() {
    books_.push_back(std::make_unique<OrderBook>());
    books_.back()->initialize();
    return static_cast<uint32_t>(books_.size() - 1);
  }

  // New inbound lane beyond lane 0, its own SPSC queue, 1 producer.
  // Returns the lane id (1, 2, ...). Not safe once start() has run.
  uint32_t addLane() {
    lanes_.push_back(std::make_unique<Lane>());
    return static_cast<uint32_t>(lanes_.size());
  }

  // Producer side, single writer per lane. Buffers locally, flushes
  // kBatchSize at a time: per-message SPSC traffic was a measured cost
  // in score.cpp, this is the same fix generalized to N shards/lanes.
  void submitOrder(uint32_t laneId, uint32_t bookId, const t_order& order) {
    Lane& lane = laneOf(laneId);
    lane.batch[lane.count++] = Command{Command::Add, bookId, order};
    if (lane.count == kBatchSize) flush(laneId);
  }

  void cancelOrder(uint32_t laneId, uint32_t bookId, t_orderid localId) {
    Lane& lane = laneOf(laneId);
    Command& cmd = lane.batch[lane.count++];
    cmd.type = Command::Cancel;
    cmd.bookId = bookId;
    cmd.orderid = localId;
    if (lane.count == kBatchSize) flush(laneId);
  }

  // Queues a book reset behind whatever's pending, so a fixed feed can
  // replay through the same book without a fresh OrderBook.
  void resetBook(uint32_t laneId, uint32_t bookId) {
    Lane& lane = laneOf(laneId);
    Command& cmd = lane.batch[lane.count++];
    cmd.type = Command::Reset;
    cmd.bookId = bookId;
    if (lane.count == kBatchSize) flush(laneId);
  }

  // Producer side: push whatever's buffered on 1 lane, even partial.
  // No-op if empty. drain()/stop() need this for the last partial batch.
  void flush(uint32_t laneId) {
    Lane& lane = laneOf(laneId);
    if (lane.count == 0) return;
    while (!lane.queue.publish(lane.batch, lane.count)) cputopo::spin_pause();
    lane.pushed.fetch_add(lane.count, std::memory_order_relaxed);
    lane.count = 0;
  }

  // Block until everything submitted on every lane so far is processed
  // (not just popped). Worker keeps running after, unlike stop().
  void drain() {
    flush(0);
    for (uint32_t i = 1; i <= lanes_.size(); ++i) flush(i);
    uint64_t target = default_.pushed.load(std::memory_order_acquire);
    for (const auto& l : lanes_)
      target += l->pushed.load(std::memory_order_acquire);
    while (processed_.load(std::memory_order_acquire) != target) {
      cputopo::spin_pause();
    }
  }

  // Single writer: this shard's own worker thread, via t_currentShard.
  // Not atomic on purpose.
  uint64_t executionCount() const { return executionCount_; }
  void recordExecution() { ++executionCount_; }
  void resetExecutionCount() {
    executionCount_ = 0;
  }  // caller: shard must be idle

  void start() {
    running_.store(true, std::memory_order_relaxed);
    worker_ = std::thread([this] { run(); });
  }

  // Drains every lane's queued commands, then stops the worker.
  //
  // running_ must be a release store here, acquire-loaded in run(): it's
  // the only synchronization between "everything's been flush()'d" and
  // run()'s termination check. Root-caused via TODO 18: relaxed/relaxed
  // let run() observe running_==false before a lane's just-flushed
  // commands were visible to it - real data loss (processed_ short of
  // pushed by exactly 1 shard's last partial batch), not a timing
  // flake. sched_yield()'s syscall boundary (a full fence) was masking
  // this; cputopo::spin_pause() (plain PAUSE, no fence) exposed it.
  void stop() {
    flush(0);
    for (uint32_t i = 1; i <= lanes_.size(); ++i) flush(i);
    running_.store(false, std::memory_order_release);
    if (worker_.joinable()) worker_.join();
  }

 private:
  static constexpr uint32_t kBatchSize = 256;
  // Holds tens of replays of the ~36K-order feed queued at once, for
  // matching-only benchmark mode (preload before start). Tens of MB per
  // lane, fine for a few. Shrink for many more or tight memory.
  static constexpr uint32_t kQueueCapacity = 1u << 21;

  struct alignas(64) Lane {
    SpscBatchQueue<Command, kQueueCapacity> queue;
    Command batch[kBatchSize];  // producer side, single writer
    uint32_t count = 0;
    std::atomic<uint64_t> pushed{0};  // producer side, single writer
  };

  Lane& laneOf(uint32_t laneId) {
    return laneId == 0 ? default_ : *lanes_[laneId - 1];
  }

  // 1 lane's worth of draining. Returns true if anything was processed.
  bool drainLane(Lane& lane, Command* buf) {
    const uint64_t avail = lane.queue.size();
    if (avail == 0) return false;
    const uint32_t take =
        static_cast<uint32_t>(avail < kBatchSize ? avail : kBatchSize);
    lane.queue.consume(buf, take);
    for (uint32_t i = 0; i < take; ++i) {
      // bookId always < books_.size(): assigned by addBook() before
      // any command can reference it.
      OrderBook& book = *books_[buf[i].bookId];
      if (buf[i].type == Command::Add) {
        book.limit(buf[i].order);
      } else if (buf[i].type == Command::Cancel) {
        book.cancel(buf[i].orderid);
      } else {
        book.initialize();
      }
    }
    processed_.fetch_add(take, std::memory_order_release);
    return true;
  }

  void run() {
#ifndef __MACH__
    cputopo::pin_this_thread(cpu_);
    cputopo::maybe_set_realtime();
#endif
    t_currentShard = this;
    Command buf[kBatchSize];
    // stopping latches true the iteration running_'s acquire-load first
    // observes false. That load synchronizes-with stop()'s release-store,
    // so this loop's *next* drain pass (sequenced-after the acquire) is
    // guaranteed to see every command flush()'d before stop() was called
    // - even ones the drain earlier in *this* iteration (sequenced-before
    // the acquire) might have missed. Without this extra pass, a
    // relaxed/relaxed running_ (or breaking immediately on stopping) can
    // exit with commands still unprocessed: root-caused via TODO 18.
    bool stopping = false;
    for (;;) {
      bool any = drainLane(default_, buf);
      for (const auto& l : lanes_) any = drainLane(*l, buf) || any;
      if (any) continue;  // keep draining before checking running_
      if (stopping)
        break;  // already re-drained once after the acquire, empty for real
      if (!running_.load(std::memory_order_acquire)) {
        stopping = true;
        continue;
      }
      cputopo::spin_pause();
    }
  }

  int cpu_;
  std::vector<std::unique_ptr<OrderBook>> books_;
  Lane default_;  // lane 0, inline: the common case
  std::vector<std::unique_ptr<Lane>>
      lanes_;  // lanes 1..N, rare: multi-producer test
  std::atomic<bool> running_{false};
  std::atomic<uint64_t> processed_{
      0};                        // consumer side, single writer, all lanes
  uint64_t executionCount_ = 0;  // consumer side, single writer
  std::thread worker_;
};

// Owns the shard pool, routes symbols to shards.
class ShardedExchange {
 public:
  // alignas(64): unpadded, 4 SymbolRoutes share a cache line and
  // submit() writes localCounter every order. Multiple producers on
  // adjacent shard ids ping-pong that line per order, killing partitioned
  // throughput. 1 symbol, 1 line. Measured: this padding alone is most of
  // the partitioned-producer win, see PERFORMANCE.md.
  struct alignas(64) SymbolRoute {
    Shard* shard;
    uint32_t bookId;
    uint32_t laneId;  // which of shard's lanes this symbol's producer uses
    uint32_t localCounter;
  };

  // cpus, if given, is used verbatim as shard[i]'s pinned cpu (size >=
  // numShards). Lets a caller needing cores for its own producer threads
  // (bench_sharded.cpp) pick the whole budget once instead of 2 separate
  // pick_cpus() reads that could overlap.
  explicit ShardedExchange(int numShards, const std::vector<int>& cpus = {}) {
    std::vector<int> picked;
    const std::vector<int>* use = &cpus;
#ifndef __MACH__
    if (cpus.empty()) {
      picked = cputopo::pick_cpus(numShards);
      use = &picked;
    }
#else
    (void)use;
#endif
    shards_.reserve(static_cast<size_t>(numShards));
    for (int i = 0; i < numShards; ++i) {
      const int cpu = i < static_cast<int>(use->size()) ? (*use)[i] : -1;
      shards_.push_back(std::make_unique<Shard>(cpu));
    }
  }

  // Not thread-safe, call from 1 setup thread before start().
  uint32_t registerSymbol(const Field& symbol) {
    return registerSymbolOnShard(symbol, hashSymbol(symbol) % shards_.size());
  }

  // Explicit shard placement instead of hash. hashSymbol() % numShards
  // can collide 2 symbols onto 1 shard, correctness is fine but that
  // shard's queue then sees a multiple of expected volume. Matters for
  // matching-only benchmark mode: preload-before-drain can overflow
  // kQueueCapacity on a collision and spin forever in flush(). A
  // production caller with real volume estimates wants this too.
  // laneId: which of shardId's lanes this symbol's producer uses (0 =
  // default). Caller must have already called addLaneToShard() that many
  // times if laneId > 0.
  uint32_t registerSymbolOnShard(const Field& symbol,
                                 uint32_t shardId,
                                 uint32_t laneId = 0) {
    (void)symbol;
    Shard* shard = shards_[shardId].get();
    const uint32_t bookId = shard->addBook();
    route_.push_back(SymbolRoute{shard, bookId, laneId, 0});
    return static_cast<uint32_t>(route_.size() - 1);
  }

  // Places symbols by estimated relative order volume ("weight" - a real
  // venue has this from historical volume, avg orders/day, whatever a
  // caller already tracks) instead of registerSymbol()'s hash. Hash
  // routing is liquidity-blind: 2 high-volume symbols can land on the
  // same shard by chance (that shard now does ~2x the work, still 1
  // core), while 2 near-idle symbols land on separate shards (2 cores
  // mostly idle-polling). LPT (Longest Processing Time first): sort by
  // weight descending, place each symbol on whichever shard currently
  // holds the least total weight. Classic bin-balancing bound: worst
  // case <= 4/3 * optimal, 1 O(n log n) pass - this doesn't need a
  // solver, just don't let 2 heavy symbols collide. Returns symbolIds in
  // the same order as `symbols`. Not safe once start() has run.
  std::vector<uint32_t> registerSymbolsWeighted(
      const std::vector<Field>& symbols, const std::vector<double>& weights) {
    const size_t n = symbols.size();
    std::vector<uint32_t> byWeightDesc(n);
    for (size_t i = 0; i < n; ++i) byWeightDesc[i] = static_cast<uint32_t>(i);
    std::sort(byWeightDesc.begin(),
              byWeightDesc.end(),
              [&](uint32_t a, uint32_t b) { return weights[a] > weights[b]; });

    std::vector<double> shardLoad(shards_.size(), 0.0);
    std::vector<uint32_t> symbolIds(n);
    for (uint32_t i : byWeightDesc) {
      const size_t lightest = static_cast<size_t>(
          std::min_element(shardLoad.begin(), shardLoad.end()) -
          shardLoad.begin());
      symbolIds[i] =
          registerSymbolOnShard(symbols[i], static_cast<uint32_t>(lightest));
      shardLoad[lightest] += weights[i];
    }
    return symbolIds;
  }

  // New inbound lane on 1 shard, for the producers-per-shard experiment
  // (multiple producer threads feeding 1 shard, each its own lane, each
  // owning a disjoint symbol subset on that shard). Not safe once
  // start() has run.
  uint32_t addLaneToShard(uint32_t shardId) {
    return shards_[shardId]->addLane();
  }

  void start() {
    for (auto& s : shards_) s->start();
  }
  void stop() {
    for (auto& s : shards_) s->stop();
  }
  void drain() {
    for (auto& s : shards_) s->drain();
  }  // blocks per-shard, independently

  t_orderid submit(uint32_t symbolId, const t_order& order) {
    SymbolRoute& r = route_[symbolId];
    const uint32_t localId = ++r.localCounter;
    r.shard->submitOrder(r.laneId, r.bookId, order);
    return pack(r.bookId, localId);
  }

  // N orders, 1 symbol, 1 SymbolRoute lookup instead of N. outIds may be
  // null: skips filling it, for callers that don't need synchronous ids
  // (pack() is free under LTO when unused per-call, but the caller still
  // pays for N stack slots plus N stores to fill an array nobody reads).
  void submitBatch(uint32_t symbolId,
                   const t_order* orders,
                   uint32_t count,
                   t_orderid* outIds = nullptr) {
    SymbolRoute& r = route_[symbolId];
    Shard* const shard = r.shard;
    const uint32_t laneId = r.laneId;
    const uint32_t bookId = r.bookId;
    for (uint32_t i = 0; i < count; ++i) {
      const uint32_t localId = ++r.localCounter;
      shard->submitOrder(laneId, bookId, orders[i]);
      if (outIds != nullptr) outIds[i] = pack(bookId, localId);
    }
  }

  void cancel(uint32_t symbolId, t_orderid orderid) {
    const SymbolRoute& r = route_[symbolId];
    r.shard->cancelOrder(r.laneId, r.bookId, localOf(orderid));
  }

  // Between replays of a fixed feed. Not safe with an in-flight cancel
  // referencing a pre-reset id.
  void resetSymbol(uint32_t symbolId) {
    SymbolRoute& r = route_[symbolId];
    r.shard->resetBook(r.laneId, r.bookId);
    r.localCounter = 0;
  }

  size_t numShards() const { return shards_.size(); }

  // Caller: every shard must be idle (e.g. right after drain()).
  uint64_t totalExecutions() const {
    uint64_t total = 0;
    for (const auto& s : shards_) total += s->executionCount();
    return total;
  }
  void resetExecutionCounts() {
    for (auto& s : shards_) s->resetExecutionCount();
  }

 private:
  static uint32_t hashSymbol(const Field& symbol) {
    uint32_t h = 2166136261u;  // FNV-1a
    for (char c : symbol) {
      h ^= static_cast<unsigned char>(c);
      h *= 16777619u;
    }
    return h;
  }
  // bookId stays in the pack: 2 symbols sharing a shard still need
  // distinct orderids, localId alone would collide across them.
  static t_orderid pack(uint32_t bookId, uint32_t localId) {
    return (static_cast<t_orderid>(bookId) << 32) | localId;
  }
  static t_orderid localOf(t_orderid orderid) {
    return orderid & 0xffffffffull;
  }

  std::vector<std::unique_ptr<Shard>> shards_;
  std::vector<SymbolRoute>
      route_;  // not atomic: single-producer-per-shard contract
};

}  // namespace OB
