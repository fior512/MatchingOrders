#pragma once

#include <cstddef>
#include <cstdint>

// engine convention: 0 buy, 1 sell
enum class Side : uint8_t { buy, sell, count };

enum class EventKind : uint8_t { add, cancel, taker, count };
constexpr size_t EVENT_KIND_COUNT = static_cast<size_t>(EventKind::count);

struct Event {
  uint32_t order_idx;  // add/taker: new dense idx, cancel: target idx
  uint32_t qty;
  uint32_t price;  // cents
  EventKind kind;
  Side side;
};
