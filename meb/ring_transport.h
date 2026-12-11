// Engine owned SPSC report ring for the meb harness (engine_get_transport).
// Not comparable to adapters on the harness queue: separate target only (meb_adapter_transport).
#pragma once

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <immintrin.h>
#include <new>

#include "matching_engine_api.h"

namespace ring {

constexpr size_t CACHE_LINE_SIZE = 64;
constexpr uint64_t PUBLISH_BATCH = 16;  // power of 2: head published every 16 reports

static_assert(sizeof(me_report_t) == CACHE_LINE_SIZE, "one report per cache line");

struct Ring {
  alignas(CACHE_LINE_SIZE) std::atomic<uint64_t> head;  // published by the producer
  alignas(CACHE_LINE_SIZE) std::atomic<uint64_t> tail;  // published by the consumer
  alignas(CACHE_LINE_SIZE) uint64_t head_local;         // producer private
  uint64_t tail_seen;
  alignas(CACHE_LINE_SIZE) uint64_t tail_local;  // consumer private
  uint64_t head_seen;
  alignas(CACHE_LINE_SIZE) me_report_t* slots;
  uint64_t mask;
};

inline void* create(uint32_t capacity) {
  uint64_t slot_count = 1;
  while (slot_count < capacity) slot_count <<= 1;
  Ring* const ring = static_cast<Ring*>(std::aligned_alloc(CACHE_LINE_SIZE, sizeof(Ring)));
  if (ring == nullptr) return nullptr;
  new (ring) Ring{};
  ring->slots = static_cast<me_report_t*>(std::aligned_alloc(CACHE_LINE_SIZE, slot_count * sizeof(me_report_t)));
  if (ring->slots == nullptr) {
    std::free(ring);
    return nullptr;
  }
  std::memset(ring->slots, 0, slot_count * sizeof(me_report_t));
  ring->mask = slot_count - 1;
  return ring;
}

inline void destroy(void* handle) {
  Ring* const ring = static_cast<Ring*>(handle);
  std::free(ring->slots);
  std::free(ring);
}

// full: publish what is pending (the consumer cannot free space it cannot see), spin on tail
[[gnu::noinline, gnu::cold]] inline void waitSpace(Ring& ring) {
  ring.head.store(ring.head_local, std::memory_order_release);
  do {
    _mm_pause();
    ring.tail_seen = ring.tail.load(std::memory_order_acquire);
  } while (ring.head_local - ring.tail_seen > ring.mask);
}

inline me_report_t* claim(Ring& ring) {
  if (ring.head_local - ring.tail_seen > ring.mask) waitSpace(ring);
  return &ring.slots[ring.head_local & ring.mask];
}

inline void commit(Ring& ring) {
  ++ring.head_local;
  if ((ring.head_local & (PUBLISH_BATCH - 1)) == 0) ring.head.store(ring.head_local, std::memory_order_release);
}

inline int push(void* handle, const me_report_t* report) {
  Ring& ring = *static_cast<Ring*>(handle);
  std::memcpy(claim(ring), report, sizeof(me_report_t));
  commit(ring);
  return 1;
}

inline void flush(void* handle) {
  Ring& ring = *static_cast<Ring*>(handle);
  ring.head.store(ring.head_local, std::memory_order_release);
}

inline uint32_t drain(void* handle, me_report_t* out, uint32_t max) {
  Ring& ring = *static_cast<Ring*>(handle);
  if (ring.head_seen == ring.tail_local) ring.head_seen = ring.head.load(std::memory_order_acquire);
  const uint64_t available = ring.head_seen - ring.tail_local;
  const uint32_t count = available < max ? static_cast<uint32_t>(available) : max;
  for (uint32_t idx = 0; idx < count; ++idx) out[idx] = ring.slots[(ring.tail_local + idx) & ring.mask];
  ring.tail_local += count;
  if (count != 0) ring.tail.store(ring.tail_local, std::memory_order_release);
  return count;
}

inline const me_transport_t* vtable() {
  static const me_transport_t VTABLE = {create, push, drain, flush, destroy};
  return &VTABLE;
}

}  // namespace ring
