// matching_engine_api.h adapter over engine.h (OB::OrderBook).
#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <vector>

#include "engine.h"
#ifdef OB_TOP_STATS
#include "level_index.h"
#endif
#include "matching_engine_api.h"

#if defined(__x86_64__) || defined(__i386__)
#include <immintrin.h>
static inline void cpuPause() { _mm_pause(); }
#else
static inline void cpuPause() {}
#endif

#define ME_EXPORT extern "C" __attribute__((visibility("default")))

namespace {

constexpr int64_t PRICE_MIN = OB::kMinPrice;
constexpr int64_t PRICE_MAX = static_cast<int64_t>(OB::kMaxPrice) - 1;
constexpr size_t ORDER_SLOT_COUNT_INIT = 1u << 21;
constexpr uint64_t ORDER_ID_MAX = UINT32_MAX;

enum class MsgType : uint8_t { new_order, cancel, modify };

static_assert(sizeof(Field) == sizeof(uint32_t), "trader Field carries a u32 harness id");

// harness order_id -> engine state, zero slot = not resting
struct OrderSlot {
  uint32_t price;
  uint32_t engine_id;
  uint32_t remaining_qty;
  uint8_t side;
};

struct Taker {
  uint64_t sequence_number;
  uint64_t order_id;
  uint32_t remaining_qty;
  uint8_t maker_side;
};

struct Adapter {
  const me_transport_t* transport;
  void* sink;
  std::vector<OrderSlot> order_slots;
  std::vector<t_order> prebuilt_orders;
  Taker taker;
  size_t prebuilt_idx;
  size_t limit_call_count;
};

Adapter adapter;

[[noreturn]] void failLoud(const char* what, long long value, const char* context) {
  std::fprintf(stderr, "ERROR: %s %lld (%s)\n", what, value, context);
  std::abort();
}

void checkPrice(int64_t price_ticks, const char* context) {
  if (price_ticks >= PRICE_MIN && price_ticks <= PRICE_MAX) return;
  std::fprintf(stderr,
               "ERROR: price %lld out of range [%lld, %lld] (%s), flat ladder is %u ticks\n",
               (long long)price_ticks, (long long)PRICE_MIN, (long long)PRICE_MAX, context,
               OB::kNumPricePoints);
  std::abort();
}

// arena slot per limit() call, pre-increment id -> kMaxNumOrders - 1 calls max
void checkArena() {
  if (++adapter.limit_call_count < static_cast<size_t>(OB::kMaxNumOrders)) return;
  failLoud("limit() calls exceed arena capacity", OB::kMaxNumOrders - 1, "engine_prebuild");
}

void pushReport(const me_report_t& report) {
  while (!adapter.transport->push(adapter.sink, &report)) cpuPause();
}

void emitAck(me_report_type_t type, uint64_t sequence_number, uint64_t order_id, uint8_t side,
             int64_t price_ticks, uint32_t quantity) {
  me_report_t report{};
  report.type = type;
  report.side = side;
  report.sequence_number = sequence_number;
  report.order_id = order_id;
  report.price_ticks = price_ticks;
  report.quantity = quantity;
  pushReport(report);
}

Field encodeId(uint64_t order_id) {
  const uint32_t id32 = static_cast<uint32_t>(order_id);
  Field field;
  std::memcpy(field.data(), &id32, sizeof(id32));
  return field;
}

uint32_t decodeId(const Field& field) {
  uint32_t id32;
  std::memcpy(&id32, field.data(), sizeof(id32));
  return id32;
}

t_order marshalOrder(uint64_t order_id, uint8_t side, int64_t price_ticks, uint32_t quantity) {
  t_order order;
  order.symbol = Field{};
  order.trader = encodeId(order_id);
  order.side = side == 0 ? 0 : 1;
  order.price = static_cast<t_price>(price_ticks);
  order.size = quantity;
  return order;
}

OrderSlot* findSlot(uint64_t order_id) {
  return order_id < adapter.order_slots.size() ? &adapter.order_slots[order_id] : nullptr;
}

void beginTaker(uint64_t sequence_number, uint64_t order_id, uint32_t quantity, uint8_t side) {
  adapter.taker.sequence_number = sequence_number;
  adapter.taker.order_id = order_id;
  adapter.taker.remaining_qty = quantity;
  adapter.taker.maker_side = side == 0 ? 1 : 0;
}

}  // namespace

// engine fill callback, 2 calls per trade (buy then sell)
void execution(t_execution exec) {
  if (exec.side != adapter.taker.maker_side) return;

  // report trade
  const uint32_t maker_id = decodeId(exec.trader);
  me_report_t report{};
  report.type = ME_TRADE;
  report.sequence_number = adapter.taker.sequence_number;
  report.price_ticks = exec.price;
  report.quantity = exec.size;
  report.maker_order_id = maker_id;
  report.taker_order_id = adapter.taker.order_id;
  pushReport(report);

  // decrement maker and taker
  adapter.taker.remaining_qty -= std::min(adapter.taker.remaining_qty, exec.size);
  OrderSlot& maker_slot = adapter.order_slots[maker_id];
  maker_slot.remaining_qty -= std::min(maker_slot.remaining_qty, exec.size);
}

ME_EXPORT void engine_init(uint64_t /*seed*/, const me_transport_t* transport, void* report_sink) {
  adapter.transport = transport;
  adapter.sink = report_sink;
  adapter.taker = Taker{};
  adapter.prebuilt_idx = 0;
  adapter.limit_call_count = 0;
  init();
  adapter.order_slots.assign(ORDER_SLOT_COUNT_INIT, OrderSlot{});
  adapter.prebuilt_orders.clear();
  adapter.prebuilt_orders.reserve(OB::kMaxNumOrders);
}

ME_EXPORT void engine_shutdown(void) {
  destroy();
  adapter.order_slots.clear();
  adapter.prebuilt_orders.clear();
}

ME_EXPORT void engine_flush(void) {}

ME_EXPORT void engine_prebuild(uint8_t msg_type, const void* msg) {
  switch (static_cast<MsgType>(msg_type)) {
    case MsgType::new_order: {
      const new_order_t& order = *static_cast<const new_order_t*>(msg);
      checkPrice(order.price_ticks, "engine_prebuild new_order");
      if (order.order_id > ORDER_ID_MAX) failLoud("order_id exceeds u32", order.order_id, "engine_prebuild");
      checkArena();
      adapter.prebuilt_orders.push_back(
          marshalOrder(order.order_id, order.side, order.price_ticks, order.quantity));
      if (order.order_id >= adapter.order_slots.size()) {
        adapter.order_slots.resize(std::max<size_t>(adapter.order_slots.size() * 2, order.order_id + 1));
      }
      return;
    }
    case MsgType::modify: {
      // price checked at apply, a rejected modify may carry any price
      const modify_t& modify = *static_cast<const modify_t*>(msg);
      checkArena();
      adapter.prebuilt_orders.push_back(
          marshalOrder(modify.order_id, modify.side, modify.new_price_ticks, modify.new_quantity));
      return;
    }
    case MsgType::cancel:
      return;
  }
}

ME_EXPORT void engine_on_new_order(const new_order_t* order) {
  beginTaker(order->sequence_number, order->order_id, order->quantity, order->side);
  emitAck(ME_ORDER_ACK, order->sequence_number, order->order_id, order->side, order->price_ticks,
          order->quantity);

  const uint32_t engine_id = static_cast<uint32_t>(limit(adapter.prebuilt_orders[adapter.prebuilt_idx++]));
  const uint32_t remaining_qty = adapter.taker.remaining_qty;
  if (remaining_qty == 0) return;

  if (order->ioc) {
    cancel(engine_id);
    emitAck(ME_CANCEL_ACK, order->sequence_number, order->order_id, order->side, order->price_ticks,
            remaining_qty);
    return;
  }
  adapter.order_slots[order->order_id] = {static_cast<uint32_t>(order->price_ticks), engine_id,
                                          remaining_qty, order->side};
}

ME_EXPORT void engine_on_cancel(const cancel_t* cancel_msg) {
  OrderSlot* slot = findSlot(cancel_msg->order_id);
  if (slot == nullptr || slot->remaining_qty == 0) {
    emitAck(ME_CANCEL_REJECT, cancel_msg->sequence_number, cancel_msg->order_id, 0, 0, 0);
    return;
  }
  cancel(slot->engine_id);
  emitAck(ME_CANCEL_ACK, cancel_msg->sequence_number, cancel_msg->order_id, slot->side, slot->price, 0);
  slot->remaining_qty = 0;
}

ME_EXPORT void engine_on_modify(const modify_t* modify) {
  // one prebuilt entry per modify message, consumed on both branches
  const t_order& reinsert = adapter.prebuilt_orders[adapter.prebuilt_idx++];
  OrderSlot* slot = findSlot(modify->order_id);
  if (slot == nullptr || slot->remaining_qty == 0) {
    emitAck(ME_MODIFY_REJECT, modify->sequence_number, modify->order_id, 0, 0, 0);
    return;
  }
  checkPrice(modify->new_price_ticks, "engine_on_modify");

  // cancel and reinsert
  cancel(slot->engine_id);
  beginTaker(modify->sequence_number, modify->order_id, modify->new_quantity, modify->side);
  const uint32_t engine_id = static_cast<uint32_t>(limit(reinsert));
  *slot = {static_cast<uint32_t>(modify->new_price_ticks), engine_id, adapter.taker.remaining_qty,
           modify->side};

  emitAck(ME_MODIFY_ACK, modify->sequence_number, modify->order_id, modify->side,
          modify->new_price_ticks, modify->new_quantity);
}

ME_EXPORT int64_t engine_query_best_bid(void) {
  const t_price best_bid = bestBid();
  return best_bid == 0 ? INT64_MIN : static_cast<int64_t>(best_bid);
}

ME_EXPORT int64_t engine_query_best_ask(void) {
  const t_price best_ask = bestAsk();
  return best_ask == OB::kMaxPrice ? INT64_MAX : static_cast<int64_t>(best_ask);
}

ME_EXPORT uint64_t engine_query_depth_at(int64_t price_ticks, uint8_t side) {
  if (price_ticks < 0 || price_ticks >= static_cast<int64_t>(OB::kNumPricePoints)) return 0;
  return depthAt(static_cast<t_price>(price_ticks), side);
}

ME_EXPORT void engine_on_batch(const me_msg_t* msgs, uint32_t count) {
  for (uint32_t idx = 0; idx < count; ++idx) {
    const me_msg_t& msg = msgs[idx];
    switch (static_cast<MsgType>(msg.type)) {
      case MsgType::new_order: engine_on_new_order(&msg.no); break;
      case MsgType::cancel:    engine_on_cancel(&msg.c);     break;
      case MsgType::modify:    engine_on_modify(&msg.md);    break;
    }
  }
}

#ifdef OB_TOP_STATS
__attribute__((destructor)) static void dumpTopStats() {
  const OB::TopStats& stats = OB::g_top_stats;
  std::fprintf(stderr,
               "TOPSTATS insert=%llu erase=%llu find=%llu rebuild=%llu set_min=%llu split=%llu merge=%llu "
               "block_count_avg=%.2f block_count_max=%u\n",
               (unsigned long long)stats.insert_count, (unsigned long long)stats.erase_count,
               (unsigned long long)stats.find_count, (unsigned long long)stats.rebuild_count,
               (unsigned long long)stats.set_min_count, (unsigned long long)stats.split_count,
               (unsigned long long)stats.merge_count,
               stats.find_count != 0 ? double(stats.block_count_sum) / double(stats.find_count) : 0.0,
               stats.block_count_max);
  std::fprintf(stderr, "TOPSTATS_HIST bit_width:find_count");
  for (uint32_t bucket = 0; bucket < 20; ++bucket)
    if (stats.block_count_hist[bucket] != 0)
      std::fprintf(stderr, " %u:%llu", bucket, (unsigned long long)stats.block_count_hist[bucket]);
  std::fprintf(stderr, "\n");
}
#endif
