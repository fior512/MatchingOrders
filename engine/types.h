#pragma once

#include <array>
#include <cstdint>

#include "constants.h"
#include "limits.h"

typedef std::array<char, OB::kFieldLength> Field;

typedef unsigned long t_orderid;

// Price is fixed point, /100: price 12345 = 123.45.

// Matches order_book.h's size_[] type at the API boundary, avoids widening.
typedef uint32_t t_size;

// Ask=1, Bid=0.
typedef uint8_t t_side;
inline int is_ask(t_side side) { return side; }

typedef struct {
  Field symbol;
  Field trader;
  t_side side;
  t_price price;
  t_size size;
} t_order;

// One execution sent per opposite-sided fill.
typedef t_order t_execution;
