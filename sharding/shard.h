#pragma once

// N independent OrderBooks, one per physical core, no lock, no shared state.
// 1 producer thread per lane only: 2 on the same lane corrupts localCounter and the batch buffer.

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

// Lets execution() find its shard without shared state: a shared atomic
// counter would serialize every shard's trades on 1 cache line.
class Shard;
inline thread_local Shard* t_currentShard = nullptr;

// Union instead of 2 fields: 40 to 32 bytes, fewer bytes moved per batch copy.
struct Command {
  enum Type : uint8_t { Add, Cancel, Reset } type;
  uint32_t bookId;  // index into the owning shard's books_
  union {
    t_order order;      // valid when type == Add
    t_orderid orderid;  // valid when type == Cancel (book-local id)
  };
};

class Shard {
 public:
  explicit Shard(int cpu) : cpu_(cpu) {}

  // Not safe once start() has run.
  uint32_t addBook() {
    books_.push_back(std::make_unique<OrderBook>());
    books_.back()->initialize();
    return static_cast<uint32_t>(books_.size() - 1);
  }

  // Returns the lane id (1, 2, ...). Not safe once start() has run.
  uint32_t addLane() {
    lanes_.push_back(std::make_unique<Lane>());
    return static_cast<uint32_t>(lanes_.size());
  }

  // Batches to kBatchSize: per-message SPSC traffic was a measured cost in score.cpp.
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

  // running_ must be release/acquire, not relaxed: TODO 18 found relaxed lets
  // run() observe running_==false before the last flush() is visible, dropping commands.
  void stop() {
    flush(0);
    for (uint32_t i = 1; i <= lanes_.size(); ++i) flush(i);
    running_.store(false, std::memory_order_release);
    if (worker_.joinable()) worker_.join();
  }

 private:
  static constexpr uint32_t kBatchSize = 256;
  // Sized for tens of replays preloaded before start() (matching-only mode).
  // Tens of MB per lane: shrink if memory tight or lane count grows.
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
    // Extra drain pass after observing running_==false (TODO 18): without it,
    // commands flush()'d just before stop() can exit unprocessed.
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
  // alignas(64): unpadded, adjacent SymbolRoutes share a line and submit()'s
  // localCounter write makes producers ping-pong it. Most of the partitioned-producer win, see PERFORMANCE.md.
  struct alignas(64) SymbolRoute {
    Shard* shard;
    uint32_t bookId;
    uint32_t laneId;  // which of shard's lanes this symbol's producer uses
    uint32_t localCounter;
  };

  // cpus, if given, used verbatim as shard[i]'s pin: lets a caller needing cores
  // for its own producer threads pick the whole budget once, avoiding overlapping pick_cpus() reads.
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

  // Explicit placement instead of hash: a hash collision can overflow
  // kQueueCapacity in matching-only mode's preload-before-drain and spin forever in flush().
  // laneId > 0 requires addLaneToShard() called that many times first.
  uint32_t registerSymbolOnShard(const Field& symbol,
                                 uint32_t shardId,
                                 uint32_t laneId = 0) {
    (void)symbol;
    Shard* shard = shards_[shardId].get();
    const uint32_t bookId = shard->addBook();
    route_.push_back(SymbolRoute{shard, bookId, laneId, 0});
    return static_cast<uint32_t>(route_.size() - 1);
  }

  // LPT: sort by weight descending, place each on the lightest shard.
  // Hash routing is liquidity blind and can collide heavy symbols onto 1 shard.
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

  // Not safe once start() has run.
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

  // 1 SymbolRoute lookup for N orders. outIds null skips filling an array nobody reads.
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
