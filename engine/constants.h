#pragma once

#include <stdint.h>

#include <cstddef>

typedef uint32_t t_price;

namespace OB {

// Ladder index range [0, kNumPricePoints). Usable prices [kMinPrice, kMaxPrice - 1]:
// kMaxPrice is the empty-ask sentinel.
constexpr uint32_t kNumPricePoints = 1u << 18;

constexpr t_price kMaxPrice = kNumPricePoints - 1;

// gateway.cpp's order count never resets, exhausts 101000 in ~10s at real load.
// Raised to 2M/symbol (~197s runway, ~44MB/book). No snapshot/compaction, just defers the wall.
constexpr int kMaxNumOrders = 2000000;

constexpr t_price kMinPrice = 1;

// Decoupled from price width: compare/ excludes books above this live count.
constexpr uint32_t kMaxLiveOrders = 65535;

// Sized to kMaxNumOrders (max one touch per resting order) so the touch list
// needs no bounds check on the resting path.
constexpr size_t kMaxTouchedLevels = kMaxNumOrders;

constexpr size_t kFieldLength = 4;
}  // namespace OB
