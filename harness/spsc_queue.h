#pragma once

#include <atomic>
#include <cstdint>
#include <type_traits>

// Bounded, lock-free single-producer single-consumer (SPSC) ring buffer.
//
// Canonical Vyukov design: each slot carries a monotonically increasing
// sequence number; the producer publishes with a release store, the
// consumer observes with an acquire load. push() is only ever called by
// the producer thread, pop() only by the consumer thread.
//
// Capacity must be a power of two.
template <typename T, uint32_t Capacity = 1024>
class SpscQueue {
  static_assert((Capacity & (Capacity - 1)) == 0,
                "SpscQueue: Capacity must be a power of two");
  static_assert(std::is_copy_assignable<T>::value,
                "SpscQueue: T must be copy-assignable");

  struct alignas(64) Slot {
    std::atomic<uint64_t> seq{0};
    T value{};
  };

 public:
  SpscQueue() {
    for (uint32_t i = 0; i < Capacity; ++i) {
      buffer_[i].seq.store(i, std::memory_order_relaxed);
    }
  }

  SpscQueue(const SpscQueue&) = delete;
  SpscQueue& operator=(const SpscQueue&) = delete;

  // Producer side. Returns false when the queue is full.
  bool push(const T& v) {
    const uint64_t pos = producer_pos_.load(std::memory_order_relaxed);
    Slot& slot = buffer_[pos & (Capacity - 1)];
    if (slot.seq.load(std::memory_order_acquire) != pos) return false;  // full
    slot.value = v;
    slot.seq.store(pos + 1, std::memory_order_release);
    producer_pos_.store(pos + 1, std::memory_order_relaxed);
    return true;
  }

  // Consumer side. Returns false when the queue is empty.
  bool pop(T& v) {
    const uint64_t pos = consumer_pos_.load(std::memory_order_relaxed);
    Slot& slot = buffer_[pos & (Capacity - 1)];
    if (slot.seq.load(std::memory_order_acquire) != pos + 1)
      return false;  // empty
    v = slot.value;
    slot.seq.store(pos + Capacity, std::memory_order_release);
    consumer_pos_.store(pos + 1, std::memory_order_relaxed);
    return true;
  }

  // Consumer side: number of messages currently waiting to be popped.
  uint64_t size() const {
    return producer_pos_.load(std::memory_order_acquire) -
           consumer_pos_.load(std::memory_order_acquire);
  }

  bool empty() const { return size() == 0; }
  bool full() const { return size() == Capacity; }

 private:
  alignas(64) std::atomic<uint64_t> producer_pos_{0};
  alignas(64) std::atomic<uint64_t> consumer_pos_{0};
  alignas(64) Slot buffer_[Capacity];
};


// Batch-transfer SPSC ring buffer, specialized for bulk feed delivery.
//
// The producer publishes a whole batch with a single release store; the
// consumer reads a whole batch with one acquire load and one ack store.
// There is no per-message atomic traffic, which matters when the producer
// and consumer run on different cores: per-message seq counters would
// ping-pong cache lines for every order. This is the standard shape for a
// market-data feed -> matching engine handoff (fixed-size batches).
//
// publish() is only ever called by the producer thread, consume() only by
// the consumer thread.
template <typename T, uint32_t Capacity = 1024>
class SpscBatchQueue {
  static_assert((Capacity & (Capacity - 1)) == 0,
                "SpscBatchQueue: Capacity must be a power of two");
  static_assert(std::is_copy_assignable<T>::value,
                "SpscBatchQueue: T must be copy-assignable");

 public:
  SpscBatchQueue() = default;
  SpscBatchQueue(const SpscBatchQueue&) = delete;
  SpscBatchQueue& operator=(const SpscBatchQueue&) = delete;

  // Producer side: publish the next `n` messages (n <= Capacity).
  // Returns false if fewer than n slots are free.
  bool publish(const T* src, uint32_t n) {
    const uint64_t pos = producer_pos_.load(std::memory_order_relaxed);
    const uint64_t used = pos - consumer_pos_.load(std::memory_order_acquire);
    if (used + n > Capacity) return false;  // full
    const uint64_t mask = Capacity - 1;
    for (uint32_t i = 0; i < n; ++i) buffer_[(pos + i) & mask] = src[i];
    producer_pos_.store(pos + n, std::memory_order_release);  // publish
    return true;
  }

  // Consumer side: read the next `n` messages.
  // Returns false if fewer than n messages are available.
  bool consume(T* dst, uint32_t n) {
    const uint64_t pos = consumer_pos_.load(std::memory_order_relaxed);
    if (producer_pos_.load(std::memory_order_acquire) - pos < n)
      return false;  // empty
    const uint64_t mask = Capacity - 1;
    for (uint32_t i = 0; i < n; ++i) dst[i] = buffer_[(pos + i) & mask];
    consumer_pos_.store(pos + n, std::memory_order_release);  // ack
    return true;
  }

  // Consumer side, zero-copy: pointer to the next contiguous run of
  // messages (>= 1), or nullptr if fewer than n are available. `*count`
  // receives the number of contiguous messages at the pointer (<= n); if it
  // is < n, the remainder wraps the ring and consume() must be used. The
  // returned pointer stays valid until the next publish()/consume()/skip().
  const T* peek(uint32_t n, uint32_t* count) {
    const uint64_t pos = consumer_pos_.load(std::memory_order_relaxed);
    if (producer_pos_.load(std::memory_order_acquire) - pos < n) return nullptr;
    const uint64_t mask = Capacity - 1;
    *count = static_cast<uint32_t>(
        n < (Capacity - (pos & mask)) ? n : (Capacity - (pos & mask)));
    return &buffer_[pos & mask];
  }

  // Consumer side: mark the next `n` messages as consumed (pair with peek).
  void skip(uint32_t n) {
    consumer_pos_.store(consumer_pos_.load(std::memory_order_relaxed) + n,
                        std::memory_order_release);
  }

  // Consumer side: prefetch the batch that starts `n` messages after the
  // current position (the one the *next* peek will return), while the caller
  // still processes the current batch. Lines written by the producer are
  // pulled in ahead of time, hiding the cross-core transfer latency. No-op
  // when the batch would wrap the ring (the fallback copy path handles it).
  void prefetch_ahead(uint32_t n, uint32_t lookahead) const {
    const uint64_t pos = consumer_pos_.load(std::memory_order_relaxed);
    const uint64_t mask = Capacity - 1;
    const uint64_t idx = (pos + n) & mask;
    if (idx + lookahead > Capacity) return;
    const uintptr_t base = reinterpret_cast<uintptr_t>(&buffer_[idx]);
    const uintptr_t end = base + static_cast<size_t>(lookahead) * sizeof(T);
    for (uintptr_t a = base; a < end; a += 64) {
      __builtin_prefetch(reinterpret_cast<const void*>(a), 0, 3);
    }
  }

  // Consumer side: number of messages currently waiting to be consumed.
  uint64_t size() const {
    return producer_pos_.load(std::memory_order_acquire) -
           consumer_pos_.load(std::memory_order_acquire);
  }

  bool empty() const { return size() == 0; }
  bool full() const { return size() == Capacity; }

 private:
  alignas(64) std::atomic<uint64_t> producer_pos_{0};
  alignas(64) std::atomic<uint64_t> consumer_pos_{0};
  alignas(64) T buffer_[Capacity];
};
