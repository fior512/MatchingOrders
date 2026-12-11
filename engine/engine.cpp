// askMin/bidMax track the nearest crossing price, so a match only scans
// outward from there instead of the whole ladder.
// Cancel just zeroes size, no unlink: one store, no branch. Matching skips
// zero-sized entries when it walks the list.
// orderBookEntry arena is static, alloc is just bumping curOrderID: no heap.
// strcpy replaced with a STRINGLEN=5 unrolled copy for symbol/trader fields.

#include "engine.h"

#include <stdio.h>
#include <stdlib.h>
#include <strings.h>

#include <iostream>
#include <vector>

#include "order_book.h"

void init() { OB::OrderBook::get().initialize(); }

void destroy() { OB::OrderBook::get().shutdown(); }

t_orderid limit(t_order order) { return OB::OrderBook::get().limit(order); }

void cancel(t_orderid orderid) { OB::OrderBook::get().cancel(orderid); }

t_price bestBid() { return OB::OrderBook::get().BestBid(); }

t_price bestAsk() { return OB::OrderBook::get().BestAsk(); }

uint64_t depthAt(t_price price, uint8_t side) {
  return OB::OrderBook::get().DepthAt(price, side);
}
