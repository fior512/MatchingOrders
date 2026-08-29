#pragma once

#include <stdint.h>

#include <cstddef>
#include <limits>

#include "types.h"

typedef unsigned short t_price;

namespace OB {

constexpr t_price kMaxPrice = std::numeric_limits<t_price>::max();

// gateway.cpp's order count never resets, exhausts 101000 in ~10s at real load.
// Raised to 2M/symbol (~197s runway, ~33MB/book). No snapshot/compaction, just defers the wall.
constexpr int kMaxNumOrders = 2000000;

constexpr t_price kMinPrice = 1;

constexpr uint32_t kMaxLiveOrders = std::numeric_limits<t_price>::max();

// Sized to kMaxNumOrders (max one touch per resting order) so the touch list
// needs no bounds check on the resting path.
constexpr size_t kMaxTouchedLevels = kMaxNumOrders;

constexpr size_t kFieldLength = 4;
}  // namespace OB
