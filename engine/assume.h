#pragma once

#ifdef NDEBUG
#define ASSUME(x) \
  do {            \
    if (!(x)) __builtin_unreachable(); \
  } while (0)
#else
#include <cassert>
#define ASSUME(x) assert(x)
#endif
