#pragma once

#include "limits.h"
#include "constants.h"
#include <boost/serialization/strong_typedef.hpp>
#include <array>
#include <cstdint>
/* Order Id */

typedef std::array<char, OB::kFieldLength> Field;

typedef unsigned long t_orderid;

/* Price
   0-65536 interpreted as divided by 100
   eg the range is 000.00-655.36
   eg the price 123.45 = 12345
   eg the price 23.45 = 2345
   eg the price 23.4 = 2340 */

/* Order Size. uint32_t: the engine's own order arena (order_book.h's
   size_[]) already stores remaining size as uint32_t, this matches it at
   the API boundary instead of round-tripping through a wider type. */
typedef uint32_t t_size;

/* Side
   Ask=1, Bid=0 */
typedef uint8_t t_side;
inline int is_ask(t_side side) { return side; }

/* Limit Order */
typedef struct {
  Field symbol;
  Field trader;
  t_side side;
  t_price price;
  t_size size;
} t_order;

/* Execution Report
   send one per opposite-sided order
   completely filled */
typedef t_order t_execution;
