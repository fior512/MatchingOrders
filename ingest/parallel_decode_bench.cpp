// Compares raw std::thread vs OpenMP vs Taskflow on the same workload
// (~17.8K msgs, fits L1/L2, compute bound not memory bound).
// Safe to parallelize: locate table is seeded once and read only here,
// Decoder only mutates it on Stock Directory msgs, which this loop skips.

#include <omp.h>

#include <chrono>
#include <cstdio>
#include <taskflow/algorithm/for_each.hpp>
#include <taskflow/taskflow.hpp>
#include <thread>
#include <vector>

#include "itch_wire.h"
#include "score_feed.h"
#include "types.h"

namespace {

using Clock = std::chrono::steady_clock;

double ns_per_order(Clock::duration d, int n, int reps) {
  return std::chrono::duration<double, std::nano>(d).count() /
         (static_cast<double>(n) * reps);
}

}  // namespace


int main() {
  const int n = sizeof(raw_feed) / sizeof(t_order);
  std::vector<size_t> offsets;
  const std::vector<uint8_t> wire = itch::encode_feed(raw_feed, n, &offsets);

  itch::Decoder seed;
  {
    const uint8_t* p = wire.data();
    while (*p == itch::kStockDirectory) {
      t_order dummy;
      p += seed.decode(p, dummy);
    }
  }

  const int threads = static_cast<int>(std::thread::hardware_concurrency());
  const int reps = 2000;
  std::vector<t_order> out(static_cast<size_t>(n));

  auto chunk_bounds = [&](int t, int idx) {
    const int base = n / t;
    const int rem = n % t;
    const int start = idx * base + std::min(idx, rem);
    const int end = start + base + (idx < rem ? 1 : 0);
    return std::make_pair(start, end);
  };

  {
    const auto t0 = Clock::now();
    for (int r = 0; r < reps; ++r) {
      itch::Decoder dec = seed;
      for (int i = 0; i < n; ++i)
        dec.decode(wire.data() + offsets[static_cast<size_t>(i)],
                   out[static_cast<size_t>(i)]);
    }
    const auto t1 = Clock::now();
    printf("1 thread (baseline):  %.2f ns/order\n",
           ns_per_order(t1 - t0, n, reps));
  }

  {
    const auto t0 = Clock::now();
    for (int r = 0; r < reps; ++r) {
      std::vector<std::thread> pool;
      pool.reserve(static_cast<size_t>(threads));
      for (int t = 0; t < threads; ++t) {
        const auto [start, end] = chunk_bounds(threads, t);
        pool.emplace_back([&, start, end]() {
          itch::Decoder dec = seed;
          for (int i = start; i < end; ++i)
            dec.decode(wire.data() + offsets[static_cast<size_t>(i)],
                       out[static_cast<size_t>(i)]);
        });
      }
      for (auto& th : pool) th.join();
    }
    const auto t1 = Clock::now();
    printf("raw std::thread (%2d): %.2f ns/order\n",
           threads,
           ns_per_order(t1 - t0, n, reps));
  }

  {
    omp_set_num_threads(threads);
    const auto t0 = Clock::now();
    for (int r = 0; r < reps; ++r) {
#pragma omp parallel
      {
        itch::Decoder dec = seed;
#pragma omp for
        for (int i = 0; i < n; ++i)
          dec.decode(wire.data() + offsets[static_cast<size_t>(i)],
                     out[static_cast<size_t>(i)]);
      }
    }
    const auto t1 = Clock::now();
    printf("OpenMP (%2d):          %.2f ns/order\n",
           threads,
           ns_per_order(t1 - t0, n, reps));
  }

  // for_each_index: Taskflow's algorithm library, not the
  // executor-as-threadpool pattern tools/itch_traffic_gen.cpp uses.
  {
    tf::Executor executor(static_cast<size_t>(threads));
    const auto t0 = Clock::now();
    for (int r = 0; r < reps; ++r) {
      tf::Taskflow taskflow;
      taskflow.for_each_index(0, n, 1, [&](int i) {
        thread_local itch::Decoder dec = seed;
        dec.decode(wire.data() + offsets[static_cast<size_t>(i)],
                   out[static_cast<size_t>(i)]);
      });
      executor.run(taskflow).wait();
    }
    const auto t1 = Clock::now();
    printf("Taskflow for_each_index (%2d): %.2f ns/order\n",
           threads,
           ns_per_order(t1 - t0, n, reps));
  }

  return 0;
}
