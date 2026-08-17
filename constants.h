#pragma once

#include "types.h"

#include <stdint.h>
#include <limits>
#include <cstddef>

// Define it here.
typedef unsigned short t_price;

namespace OB {

constexpr t_price kMaxPrice = std::numeric_limits<t_price>::max();

constexpr int kMaxNumOrders = 101000;

constexpr t_price kMinPrice = 1;

constexpr uint32_t kMaxLiveOrders = std::numeric_limits<t_price>::max();

// Upper bound on distinct price levels dirtied in a single run. A level is
// recorded once per empty -> non-empty transition, so at most one per resting
// order; sizing it by kMaxNumOrders makes the touch list unconditionally safe
// and removes the bounds check from the resting path. The pages are never
// faulted in beyond the handful of levels the feed actually uses.
constexpr size_t kMaxTouchedLevels = kMaxNumOrders;

constexpr size_t kFieldLength = 4;
}
