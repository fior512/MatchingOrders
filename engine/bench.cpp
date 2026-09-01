/* score.cpp's ring+clock_gettime plumbing eats ~37% branch misses, ~3.8ns/order.
 * This isolates the matching engine so engine changes aren't swamped by harness noise.
 */

#include "bench.h"

#include <sched.h>
#include <unistd.h>

#include <cstdio>
#include <cstdlib>

#include "engine.h"
#include "score_feed.h"
#include "types.h"

void execution(t_execution exec) { (void)exec; }

int main(int argc, char** argv) {
#ifndef __MACH__
  /* CPU 0 services most IRQs on Linux, adds tail latency unrelated to engine.
     Optional arg overrides the pin: bench_engine [cpu]. */
  cpu_set_t set;
  CPU_ZERO(&set);
  CPU_SET(argc > 1 ? std::atoi(argv[1]) : 2, &set);
  sched_setaffinity(0, sizeof(set), &set);
#endif

  const int n = sizeof(raw_feed) / sizeof(t_order);

  /* Warm caches, branch predictors and TLB. */
  for (int j = 0; j < 50; ++j) {
    init();
    for (int i = 0; i < n; ++i) {
      if (raw_feed[i].price == 0) {
        cancel(raw_feed[i].size);
      } else {
        limit(raw_feed[i]);
      }
    }
    destroy();
  }

  counters::bench_parameter params;
  params.min_repeat = 200;
  params.min_time_ns = 1000000000ULL;
  params.max_repeat = 100000;
  params.min_time_per_inner_ns = 30000;

  counters::event_aggregate agg = counters::bench(
      [&]() {
        init();
        for (int i = 0; i < n; ++i) {
          if (raw_feed[i].price == 0) {
            cancel(raw_feed[i].size);
          } else {
            limit(raw_feed[i]);
          }
        }
        destroy();
      },
      params);

  const double orders = static_cast<double>(n);
  printf(
      "engine-only: %d orders/replay, %d samples\n", n, agg.iteration_count());
  printf("  ns/order      %6.3f   (replay %1.0f ns, fastest %1.0f ns)\n",
         agg.elapsed_ns() / orders,
         agg.elapsed_ns(),
         agg.fastest_elapsed_ns());
  printf("  M orders/s    %6.2f\n", 1000.0 / (agg.elapsed_ns() / orders));
  if (agg.cycles() > 0) {
    printf("  cycles/order  %6.2f\n", agg.cycles() / orders);
    printf("  instr/order   %6.2f   (IPC %1.3f)\n",
           agg.instructions() / orders,
           agg.instructions() / agg.cycles());
    printf("  br-miss/order %6.3f   (%1.2f%% of %1.1f branches/order)\n",
           agg.branch_misses() / orders,
           100.0 * agg.branch_misses() / agg.branches(),
           agg.branches() / orders);
    printf("  cache-miss/o  %6.4f\n", agg.cache_misses() / orders);
  }
  return 0;
}
