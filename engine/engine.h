#ifndef ENGINE_H_
#define ENGINE_H_

#include "limits.h"
#include "types.h"

void init();

void destroy();

// orderid starts at 1, increments per call.
t_orderid limit(t_order order);

// no-op if orderid not in book.
void cancel(t_orderid orderid);

void execution(t_execution exec);

// Audit queries, see OrderBook::BestBid/BestAsk/DepthAt for sentinels.
t_price bestBid();

t_price bestAsk();

uint64_t depthAt(t_price price, uint8_t side);

#endif  // ENGINE_H_
