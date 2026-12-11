// matching_engine_api.h adapter over the native ops of OB::OrderBook.
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <vector>

#include "order_book_impl.h"
#ifdef OB_TOP_STATS
#include "level_index.h"
#endif
#include "matching_engine_api.h"
#ifdef OB_CUSTOM_TRANSPORT
#include "ring_transport.h"
#endif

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

enum class MsgType : uint8_t { new_order, cancel, modify };

static_assert(sizeof(OB::Report) == sizeof(me_report_t), "Report mirrors me_report_t");
static_assert(offsetof(OB::Report, sequence) == offsetof(me_report_t, sequence_number));
static_assert(offsetof(OB::Report, order_id) == offsetof(me_report_t, order_id));
static_assert(offsetof(OB::Report, price) == offsetof(me_report_t, price_ticks));
static_assert(offsetof(OB::Report, qty) == offsetof(me_report_t, quantity));
static_assert(offsetof(OB::Report, maker_order_id) == offsetof(me_report_t, maker_order_id));
static_assert(offsetof(OB::Report, taker_order_id) == offsetof(me_report_t, taker_order_id));
static_assert(uint8_t(OB::ReportType::order_ack) == ME_ORDER_ACK && uint8_t(OB::ReportType::trade) == ME_TRADE &&
              uint8_t(OB::ReportType::cancel_ack) == ME_CANCEL_ACK &&
              uint8_t(OB::ReportType::modify_ack) == ME_MODIFY_ACK &&
              uint8_t(OB::ReportType::cancel_reject) == ME_CANCEL_REJECT &&
              uint8_t(OB::ReportType::modify_reject) == ME_MODIFY_REJECT);

struct TransportSink {
  const me_transport_t* transport;
  void* handle;

  void Emit(const OB::Report& report) {
    // me_report_t as 4 x 16 B rows, the transport copies it with 16 B loads (store forwarding)
    me_report_t out;
    __m128i* const rows = reinterpret_cast<__m128i*>(&out);
    _mm_storeu_si128(rows + 0, _mm_set_epi64x(int64_t(report.sequence), int64_t(report.type) | int64_t(report.side) << 8));
    _mm_storeu_si128(rows + 1, _mm_set_epi64x(report.price, int64_t(report.order_id)));
    _mm_storeu_si128(rows + 2, _mm_set_epi64x(int64_t(report.maker_order_id), int64_t(report.qty)));
    _mm_storeu_si128(rows + 3, _mm_set_epi64x(0, int64_t(report.taker_order_id)));
    while (!transport->push(handle, &out)) cpuPause();
  }
};

#ifdef OB_CUSTOM_TRANSPORT
// report rows stored straight into the ring slot
struct RingSink {
  ring::Ring* ring;

  void Emit(const OB::Report& report) {
    __m128i* const rows = reinterpret_cast<__m128i*>(ring::claim(*ring));
    _mm_store_si128(rows + 0, _mm_set_epi64x(int64_t(report.sequence), int64_t(report.type) | int64_t(report.side) << 8));
    _mm_store_si128(rows + 1, _mm_set_epi64x(report.price, int64_t(report.order_id)));
    _mm_store_si128(rows + 2, _mm_set_epi64x(int64_t(report.maker_order_id), int64_t(report.qty)));
    _mm_store_si128(rows + 3, _mm_set_epi64x(0, int64_t(report.taker_order_id)));
    ring::commit(*ring);
  }
};
using ReportSink = RingSink;
#else
using ReportSink = TransportSink;
#endif

struct Adapter {
  ReportSink sink;
  std::vector<OB::Order> prebuilt_orders;
  size_t prebuilt_idx;
};

Adapter adapter;

void checkPrice(int64_t price_ticks, const char* context) {
  if (price_ticks >= PRICE_MIN && price_ticks <= PRICE_MAX) return;
  std::fprintf(stderr,
               "ERROR: price %lld out of range [%lld, %lld] (%s), flat ladder is %u ticks\n",
               (long long)price_ticks, (long long)PRICE_MIN, (long long)PRICE_MAX, context,
               OB::kNumPricePoints);
  std::abort();
}

OB::Order marshalOrder(uint64_t sequence, uint64_t order_id, uint8_t side, int64_t price_ticks, uint32_t quantity,
                       OB::Tif tif) {
  OB::Order order;
  order.sequence = sequence;
  order.client_id = order_id;
  order.price = static_cast<t_price>(price_ticks);
  order.qty = quantity;
  order.side = side == 0 ? OB::Side::bid : OB::Side::ask;
  order.tif = tif;
  return order;
}

}  // namespace

#ifdef OB_CUSTOM_TRANSPORT
ME_EXPORT const me_transport_t* engine_get_transport(void) { return ring::vtable(); }
#endif

ME_EXPORT void engine_init(uint64_t /*seed*/, const me_transport_t* transport, void* report_sink) {
#ifdef OB_CUSTOM_TRANSPORT
  (void)transport;
  adapter.sink = {static_cast<ring::Ring*>(report_sink)};
#else
  adapter.sink = {transport, report_sink};
#endif
  adapter.prebuilt_idx = 0;
  OB::OrderBook::get().InitializeNative();
  adapter.prebuilt_orders.clear();
  adapter.prebuilt_orders.reserve(OB::kMaxNumOrders);
}

ME_EXPORT void engine_shutdown(void) {
  OB::OrderBook::get().shutdown();
  adapter.prebuilt_orders.clear();
}

ME_EXPORT void engine_flush(void) {}

ME_EXPORT void engine_prebuild(uint8_t msg_type, const void* msg) {
  switch (static_cast<MsgType>(msg_type)) {
    case MsgType::new_order: {
      const new_order_t& order = *static_cast<const new_order_t*>(msg);
      checkPrice(order.price_ticks, "engine_prebuild new_order");
      adapter.prebuilt_orders.push_back(marshalOrder(order.sequence_number, order.order_id, order.side,
                                                     order.price_ticks, order.quantity,
                                                     order.ioc != 0 ? OB::Tif::ioc : OB::Tif::gtc));
      return;
    }
    case MsgType::modify: {
      // out-of-range price marshals to 0, the engine rejects it
      const modify_t& modify = *static_cast<const modify_t*>(msg);
      const bool in_range = modify.new_price_ticks >= PRICE_MIN && modify.new_price_ticks <= PRICE_MAX;
      adapter.prebuilt_orders.push_back(marshalOrder(modify.sequence_number, modify.order_id, modify.side,
                                                     in_range ? modify.new_price_ticks : 0,
                                                     modify.new_quantity, OB::Tif::gtc));
      return;
    }
    case MsgType::cancel:
      return;
  }
}

ME_EXPORT void engine_on_new_order(const new_order_t*) {
  OB::OrderBook::get().NewOrder(adapter.prebuilt_orders[adapter.prebuilt_idx++], adapter.sink);
}

ME_EXPORT void engine_on_cancel(const cancel_t* cancel_msg) {
  OB::OrderBook::get().Cancel(cancel_msg->sequence_number, cancel_msg->order_id, adapter.sink);
}

ME_EXPORT void engine_on_modify(const modify_t*) {
  OB::OrderBook::get().Modify(adapter.prebuilt_orders[adapter.prebuilt_idx++], adapter.sink);
}

ME_EXPORT int64_t engine_query_best_bid(void) {
  const t_price best_bid = OB::OrderBook::get().BestBid();
  return best_bid == 0 ? INT64_MIN : static_cast<int64_t>(best_bid);
}

ME_EXPORT int64_t engine_query_best_ask(void) {
  const t_price best_ask = OB::OrderBook::get().BestAsk();
  return best_ask == OB::kMaxPrice ? INT64_MAX : static_cast<int64_t>(best_ask);
}

ME_EXPORT uint64_t engine_query_depth_at(int64_t price_ticks, uint8_t side) {
  if (price_ticks < 0 || price_ticks >= static_cast<int64_t>(OB::kNumPricePoints)) return 0;
  return OB::OrderBook::get().DepthAt(static_cast<t_price>(price_ticks), side);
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
