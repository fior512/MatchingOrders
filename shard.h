#pragma once

// Symbol-sharded, multi-core matching.
//
// Single-book OrderBook (order_book.h) already hits ~315 M orders/s on one
// core (see PERFORMANCE.md), no lock, no shared mutable state beyond its
// own arena. So N independent OrderBooks, one per physical core, don't
// contend with each other at all. This header is routing and lifecycle
// glue around that fact. It doesn't make matching itself faster, it lets
// N matching pipelines run at once.
//
// Topology: N Shards, each a physical-core-pinned worker thread owning one
// inbound command queue and one OrderBook per symbol assigned to it.
// registerSymbol() picks a symbol's shard once, deterministically, by
// hashing its tag. All orders for a symbol land on the same book;
// different symbols may or may not share a shard, but never a book.
//
// Threading contract: exactly one producer thread may call
// submit()/cancel() (matches the SPSC contract of the per-shard queue each
// order lands in, and the real topology this models: one exchange gateway
// feeding many symbol books). Fan-in from multiple producer threads is not
// supported here. That would need per-(producer, shard) queues or a real
// MPSC queue, not attempted here.

#include <atomic>
#include <cstdint>
#include <memory>
#include <thread>
#include <vector>

#ifndef __MACH__
#include <pthread.h>
#include <sched.h>
#endif

#include "cpu_topology.h"
#include "order_book.h"
#include "spsc_queue.h"
#include "types.h"

namespace OB {

// Set for the duration of Shard::run() on that shard's worker thread, so
// a caller's execution() callback (engine.h declares it as a free
// function, shared across every OrderBook that calls it, see
// order_book.cpp) can find out which shard is reporting without touching
// any shared state. A counter execution() updates through a *shared*
// atomic instead (a first cut of bench_sharded.cpp did this) serializes
// every shard's trade reporting on one cache line and erases the scaling
// this header exists to provide. This is the fix.
class Shard;
inline thread_local Shard* t_currentShard = nullptr;

struct Command {
  enum Type : uint8_t { Add, Cancel, Reset } type;
  uint32_t bookId;    // index into the owning shard's books_
  t_order order;      // valid when type == Add
  t_orderid orderid;  // valid when type == Cancel (book-local id)
};

// One matching pipeline: a worker thread pinned to one physical core,
// owning one OrderBook per symbol assigned to it, draining one inbound
// command queue. Independent of every other shard, no shared state, no
// cross-shard locking. See bench_sharded.cpp for the measured scaling
// this buys.
class Shard {
 public:
  explicit Shard(int cpu) : cpu_(cpu) {}

  // Not safe to call once start() has run.
  uint32_t addBook() {
    books_.push_back(std::make_unique<OrderBook>());
    books_.back()->initialize();
    return static_cast<uint32_t>(books_.size() - 1);
  }

  // Producer side (single writer, see file header). Buffered locally and
  // published kBatchSize at a time via flush(). PERFORMANCE.md measured
  // per-message SPSC traffic (one atomic pair per order, crossing cores)
  // as a real cost in score.cpp's original harness, not a rounding error.
  // This is the fix applied there, generalized to N shards.
  void submitOrder(uint32_t bookId, const t_order& order) {
    Command& cmd = localBatch_[localCount_++];
    cmd.type = Command::Add;
    cmd.bookId = bookId;
    cmd.order = order;
    if (localCount_ == kBatchSize) flush();
  }

  void cancelOrder(uint32_t bookId, t_orderid localId) {
    Command& cmd = localBatch_[localCount_++];
    cmd.type = Command::Cancel;
    cmd.bookId = bookId;
    cmd.orderid = localId;
    if (localCount_ == kBatchSize) flush();
  }

  // Queues a book reset behind whatever's already queued for it, so a
  // caller replaying a fixed feed can drive the same book through it
  // repeatedly without a fresh OrderBook (and without racing the worker
  // thread that owns it). See bench_sharded.cpp.
  void resetBook(uint32_t bookId) {
    Command& cmd = localBatch_[localCount_++];
    cmd.type = Command::Reset;
    cmd.bookId = bookId;
    if (localCount_ == kBatchSize) flush();
  }

  // Producer side: publish whatever's buffered locally, even a partial
  // batch. Cheap no-op if nothing is buffered. Callers don't normally
  // need this directly (submitOrder/cancelOrder/resetBook flush
  // automatically once a batch fills), but drain()/stop() need the
  // *last*, possibly partial, batch out before they can wait for it.
  void flush() {
    if (localCount_ == 0) return;
    while (!queue_.publish(localBatch_, localCount_)) std::this_thread::yield();
    pushed_.fetch_add(localCount_, std::memory_order_relaxed);
    localCount_ = 0;
  }

  // Producer side: blocks until every command submitted so far has been
  // fully processed by the worker thread (not just popped off the queue,
  // see the file header's note on the pop-vs-process gap). Unlike stop(),
  // the worker keeps running afterward. Needed wherever a caller must
  // observe effects of prior commands before continuing on the producer
  // thread (e.g. resetting a shared counter right after a warm-up pass).
  void drain() {
    flush();
    while (processed_.load(std::memory_order_acquire) !=
           pushed_.load(std::memory_order_acquire)) {
      std::this_thread::yield();
    }
  }

  // Single writer (this shard's own worker thread only, via t_currentShard
  // in execution() implementations that want per-shard counting). Not
  // atomic, on purpose. That's the whole point.
  uint64_t executionCount() const { return executionCount_; }
  void recordExecution() { ++executionCount_; }
  // Caller must know this shard is idle (e.g. right after drain()); not
  // synchronized against the worker thread.
  void resetExecutionCount() { executionCount_ = 0; }

  void start() {
    running_.store(true, std::memory_order_relaxed);
    worker_ = std::thread([this] { run(); });
  }

  // Drains every command already queued, then stops the worker. Safe to
  // call as soon as the producer is done submitting to this shard.
  void stop() {
    flush();
    running_.store(false, std::memory_order_relaxed);
    if (worker_.joinable()) worker_.join();
  }

 private:
  void run() {
#ifndef __MACH__
    if (cpu_ >= 0) {
      cpu_set_t set;
      CPU_ZERO(&set);
      CPU_SET(cpu_, &set);
      pthread_setaffinity_np(pthread_self(), sizeof(set), &set);
    }
#endif
    t_currentShard = this;
    Command buf[kBatchSize];
    for (;;) {
      const uint64_t avail = queue_.size();
      if (avail > 0) {
        const uint32_t take = static_cast<uint32_t>(
            avail < kBatchSize ? avail : kBatchSize);
        queue_.consume(buf, take);
        for (uint32_t i = 0; i < take; ++i) {
          /* bookId is always < books_.size(): ShardedExchange assigns it
             from addBook()'s return value before any command referencing
             it can be submitted. */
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
        continue; /* keep draining before re-checking running_ */
      }
      if (!running_.load(std::memory_order_relaxed)) break;
      std::this_thread::yield();
    }
  }

  static constexpr uint32_t kBatchSize = 256;
  // Sized to hold tens of replays of the ~36K-order reference feed queued
  // at once (see bench_sharded.cpp's matching-only mode, which preloads a
  // whole run before starting the clock to measure the engines with no
  // producer-side cost mixed in). At ~1KB/slot that's tens of MB per
  // shard, fine for a handful of shards, worth shrinking for many more
  // or for tighter memory budgets, since a shard only needs enough
  // headroom to absorb a producer burst, not to buffer a whole benchmark
  // run.
  static constexpr uint32_t kQueueCapacity = 1u << 21;

  int cpu_;
  std::vector<std::unique_ptr<OrderBook>> books_;
  SpscBatchQueue<Command, kQueueCapacity> queue_;
  Command localBatch_[kBatchSize];  // producer side, single writer
  uint32_t localCount_ = 0;
  std::atomic<bool> running_{false};
  std::atomic<uint64_t> pushed_{0};     // producer-side, single writer
  std::atomic<uint64_t> processed_{0};  // consumer-side, single writer
  uint64_t executionCount_ = 0;         // consumer-side, single writer
  std::thread worker_;
};

// Owns a fixed pool of shards and routes symbols to them.
//
// route_[symbolId] caches the Shard* and bookId chosen at registerSymbol()
// time, so submit()/cancel() route with one array lookup instead of
// decoding anything from the orderid. The caller already has to pass
// symbolId to cancel() (a book-local id alone can't identify which book
// it belongs to), so the orderid never needed to carry routing
// information, only enough to stay distinguishable across symbols for
// the caller's own bookkeeping (see pack()). Local ids are predicted at
// submit() time, not read back from the shard thread: OrderBook::limit()
// increments its per-book counter exactly once on every call, on every
// path (checked against order_book.cpp), so a plain per-symbol counter
// mirrors it exactly as long as commands for that symbol are submitted
// in the order they'll be processed, guaranteed by the single-producer,
// one-queue-per-shard contract above.
class ShardedExchange {
 public:
  struct SymbolRoute {
    Shard* shard;
    uint32_t bookId;
    uint32_t localCounter;
  };

  explicit ShardedExchange(int numShards) {
    std::vector<int> cpus;
#ifndef __MACH__
    cpus = cputopo::pick_cpus(numShards);
#endif
    shards_.reserve(static_cast<size_t>(numShards));
    for (int i = 0; i < numShards; ++i) {
      const int cpu = i < static_cast<int>(cpus.size()) ? cpus[i] : -1;
      shards_.push_back(std::make_unique<Shard>(cpu));
    }
  }

  // Not thread-safe; call from a single setup thread before start().
  uint32_t registerSymbol(const Field& symbol) {
    return registerSymbolOnShard(symbol, hashSymbol(symbol) % shards_.size());
  }

  // Like registerSymbol(), but places the symbol on a caller-chosen shard
  // instead of deriving one from the symbol tag. hashSymbol() % numShards
  // can (and, for a small symbol alphabet against a small shard count,
  // often does) route two different symbols onto the same shard. Fine in
  // general, since they still get separate books and nothing about
  // correctness depends on 1:1 placement, but it means a shard's queue
  // can see a multiple of any one symbol's expected volume.
  // bench_sharded.cpp's matching-only mode preloads a whole run before
  // any worker is draining, so a collision there can push a shard's
  // queue past kQueueCapacity with nothing to relieve it: flush() spins
  // forever in exactly the way Shard::flush()'s doc comment doesn't
  // expect. Explicit placement avoids that for benchmark purposes. A
  // production caller with real per-symbol volume estimates would want
  // this too, to balance load rather than hope the hash does it.
  uint32_t registerSymbolOnShard(const Field& symbol, uint32_t shardId) {
    (void)symbol;
    Shard* shard = shards_[shardId].get();
    const uint32_t bookId = shard->addBook();
    /* One struct, one cache line per symbol: submit()/cancel() used to be
       three separate std::vector subscripts (symbolShard_[id],
       symbolBook_[id], localCounter_[id]), the exact vector-of-fields
       pattern PERFORMANCE.md's engine rewrite removed from the matching
       loop, reintroduced here in the routing layer. Caching the Shard*
       directly also drops the shards_[shardId] -> unique_ptr -> Shard
       indirection on every call. */
    route_.push_back(SymbolRoute{shard, bookId, 0});
    return static_cast<uint32_t>(route_.size() - 1);
  }

  void start() { for (auto& s : shards_) s->start(); }
  void stop() { for (auto& s : shards_) s->stop(); }
  // See Shard::drain(). Blocks on every shard, but each shard's own
  // command stream drains independently.
  void drain() { for (auto& s : shards_) s->drain(); }

  t_orderid submit(uint32_t symbolId, const t_order& order) {
    SymbolRoute& r = route_[symbolId];
    const uint32_t localId = ++r.localCounter;
    r.shard->submitOrder(r.bookId, order);
    return pack(r.bookId, localId);
  }

  void cancel(uint32_t symbolId, t_orderid orderid) {
    const SymbolRoute& r = route_[symbolId];
    r.shard->cancelOrder(r.bookId, localOf(orderid));
  }

  // Queues a reset of this symbol's book and rewinds the local-id predictor
  // to match. Safe to call between replays of a fixed feed (see
  // bench_sharded.cpp); not safe to call concurrently with an in-flight
  // cancel referencing an id from before the reset.
  void resetSymbol(uint32_t symbolId) {
    SymbolRoute& r = route_[symbolId];
    r.shard->resetBook(r.bookId);
    r.localCounter = 0;
  }

  size_t numShards() const { return shards_.size(); }

  // Sums each shard's own single-writer counter. Safe to call once every
  // shard is known idle (e.g. right after drain()), not concurrently with
  // in-flight processing.
  uint64_t totalExecutions() const {
    uint64_t total = 0;
    for (const auto& s : shards_) total += s->executionCount();
    return total;
  }
  // See Shard::resetExecutionCount(): only safe when every shard is idle.
  void resetExecutionCounts() { for (auto& s : shards_) s->resetExecutionCount(); }

 private:
  static uint32_t hashSymbol(const Field& symbol) {
    uint32_t h = 2166136261u; /* FNV-1a */
    for (char c : symbol) {
      h ^= static_cast<unsigned char>(c);
      h *= 16777619u;
    }
    return h;
  }
  // Neither shard nor book need to round-trip through the orderid anymore:
  // cancel() gets both straight from route_[symbolId]. bookId is kept in
  // the packing so two symbols sharing a shard still get visibly distinct
  // orderids (localId alone would silently collide across them).
  static t_orderid pack(uint32_t bookId, uint32_t localId) {
    return (static_cast<t_orderid>(bookId) << 32) | localId;
  }
  static t_orderid localOf(t_orderid orderid) { return orderid & 0xffffffffull; }

  std::vector<std::unique_ptr<Shard>> shards_;
  // One struct per symbol instead of three parallel arrays, see
  // registerSymbolOnShard()'s comment. Not atomic: correct only under the
  // single-producer contract documented at the top of this file, same as
  // the SPSC queues each shard is fed through.
  std::vector<SymbolRoute> route_;
};

}  // namespace OB
