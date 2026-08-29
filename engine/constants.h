#pragma once

#include <stdint.h>

#include <cstddef>
#include <limits>

#include "types.h"

// Define it here.
typedef unsigned short t_price;

namespace OB {

constexpr t_price kMaxPrice = std::numeric_limits<t_price>::max();

// 101000 (upstream's original size) is enough for every benchmark here -
// score.cpp/bench_*'s feed replays ~36K orders per pass, well under it.
// gateway.cpp (item 10/14/15) is different: a standing process's order
// count is cumulative and never resets, so at real load (~10.1K
// orders/s/symbol measured, PERFORMANCE.md's risk-checks/load-harness
// section) 101000 exhausted in ~10s. Raised to 2,000,000/symbol -
// ~197s of runway at that rate, ~33MB/book (~132MB for gateway.cpp's 4
// symbols), measured via sizeof(OrderBook), not guessed. Deferral, not a
// fix: no snapshot/compaction exists (same limitation the WAL section
// already names), this just moves the wall further out. Benchmarks here
// are unaffected: the order arena's unused tail is never faulted in
// (order_book.cpp's ctor only zeroes the price ladders, not the arena),
// so raising the cap doesn't grow any benchmark's actual working set.
constexpr int kMaxNumOrders = 2000000;

constexpr t_price kMinPrice = 1;

constexpr uint32_t kMaxLiveOrders = std::numeric_limits<t_price>::max();

// Upper bound on distinct price levels dirtied in a single run. A level is
// recorded once per empty -> non-empty transition, so at most one per resting
// order; sizing it by kMaxNumOrders makes the touch list unconditionally safe
// and removes the bounds check from the resting path. The pages are never
// faulted in beyond the handful of levels the feed actually uses.
constexpr size_t kMaxTouchedLevels = kMaxNumOrders;

constexpr size_t kFieldLength = 4;
}  // namespace OB
