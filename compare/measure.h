#pragma once

#include <sched.h>

#include <algorithm>
#include <array>
#include <chrono>
#include <cstdint>
#include <vector>

#include "book_kind.h"

constexpr uint32_t WARMUP_PASS_COUNT = 3;
constexpr uint32_t MIN_PASS_COUNT = 10;
constexpr double MIN_MEASURE_NS = 2e9;

inline double nowNs() {
  return std::chrono::duration<double, std::nano>(
             std::chrono::steady_clock::now().time_since_epoch())
      .count();
}

inline bool pinToCpu(int cpu) {
  cpu_set_t set;
  CPU_ZERO(&set);
  CPU_SET(cpu, &set);
  return sched_setaffinity(0, sizeof(set), &set) == 0;
}

struct Quantiles {
  double p10;
  double median;
  double p90;
};

inline Quantiles quantiles(std::vector<double> values) {
  std::sort(values.begin(), values.end());
  const size_t count = values.size();
  return Quantiles{values[(count - 1) / 10], values[count / 2],
                   values[(count - 1) * 9 / 10]};
}

// run_pass(Book) -> pass ns; pass = untimed reset, timed region, untimed checks
template <class RunPass>
std::array<std::vector<double>, BOOK_COUNT> measureInterleaved(
    RunPass&& run_pass) {
  for (uint32_t pass = 0; pass < WARMUP_PASS_COUNT; ++pass)
    for (size_t book = 0; book < BOOK_COUNT; ++book)
      run_pass(static_cast<Book>(book));

  std::array<std::vector<double>, BOOK_COUNT> pass_ns;
  std::array<double, BOOK_COUNT> total_ns{};
  for (;;) {
    for (size_t book = 0; book < BOOK_COUNT; ++book) {
      const double ns = run_pass(static_cast<Book>(book));
      pass_ns[book].push_back(ns);
      total_ns[book] += ns;
    }
    const double min_total_ns = *std::min_element(total_ns.begin(), total_ns.end());
    if (pass_ns[0].size() >= MIN_PASS_COUNT && min_total_ns >= MIN_MEASURE_NS)
      return pass_ns;
  }
}
