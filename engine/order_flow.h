#pragma once

#include <cstdint>

#include "types.h"

namespace OB {

enum class Side : uint8_t { bid, ask };

// legacy: dense ids, lazy cancel. native: recycled ids, doubly linked FIFO, eager unlink.
enum class Flow : uint8_t { legacy, native };

// ioc: unfilled residual is dropped by the matcher, never rests
enum class Tif : uint8_t { gtc, ioc };

// Native op input. Modify reads side/price/qty, ignores tif.
// Price in [kMinPrice, kMaxPrice - 1] (NewOrder precondition, Modify rejects).
struct Order {
  uint64_t sequence;
  uint64_t client_id;
  t_price price;
  uint32_t qty;
  Side side;
  Tif tif;
};

enum class ReportType : uint8_t { order_ack, trade, cancel_ack, modify_ack, cancel_reject, modify_reject };

// Field for field me_report_t (64 B), reserved fields stay zero.
struct Report {
  ReportType type;
  uint8_t side;  // 0 bid, 1 ask
  uint8_t reserved_a[6];
  uint64_t sequence;  // op that produced the report
  uint64_t order_id;  // client id the report concerns
  int64_t price;      // trade: maker price
  uint32_t qty;
  uint32_t reserved_b;
  uint64_t maker_order_id;  // trade only
  uint64_t taker_order_id;  // trade only
  uint64_t reserved_c;
};
static_assert(sizeof(Report) == 64, "one cache line");

inline Report makeReport(ReportType type, uint64_t sequence, uint64_t order_id, uint8_t side, int64_t price,
                         uint32_t qty) {
  Report report{};
  report.type = type;
  report.side = side;
  report.sequence = sequence;
  report.order_id = order_id;
  report.price = price;
  report.qty = qty;
  return report;
}

}  // namespace OB
