#pragma once

#include <cstdio>
#include <cstdlib>

// always on, unlike ASSUME: capacity and id precondition violations must never corrupt a run silently
[[noreturn, gnu::cold]] inline void failLoud(const char* message) {
  std::fprintf(stderr, "FATAL: %s\n", message);
  std::abort();
}

#ifdef NDEBUG
#define ASSUME(x) \
  do {            \
    if (!(x)) __builtin_unreachable(); \
  } while (0)
#else
#include <cassert>
#define ASSUME(x) assert(x)
#endif
