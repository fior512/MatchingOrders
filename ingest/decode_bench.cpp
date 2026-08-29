/* Decode-only benchmark for an ITCH-modeled wire feed, answering
 * PERFORMANCE.md's TODO item 4/5 open question up front: does decode cost
 * dwarf enqueue cost (3.05-4.94 ns/order, see Producer throughput table),
 * before building a real ingestion module. Wire format: itch_wire.h.
 */

#include <cstdint>
#include <cstdio>
#include <vector>

#include "bench.h"
#include "itch_wire.h"
#include "score_feed.h"
#include "types.h"

int main() {
  const int n = sizeof(raw_feed) / sizeof(t_order);

  std::vector<size_t> offsets;
  const std::vector<uint8_t> wire = itch::encode_feed(raw_feed, n, &offsets);

  /* Correctness: decode must round-trip every field the engine reads.
     Replays the whole wire stream once, in order, same as the timed loop
     will - Stock Directory messages have to be processed for the locate
     table to be populated before the Adds/Deletes that reference them. */
  {
    itch::Decoder dec;
    const uint8_t* p = wire.data();
    const uint8_t* const end = wire.data() + wire.size();
    int i = 0;
    while (p < end) {
      t_order got;
      const size_t consumed = dec.decode(p, got);
      const bool is_order = (p[0] != itch::kStockDirectory);
      p += consumed;
      if (!is_order) continue;
      const t_order& want = raw_feed[i++];
      if (got.symbol != want.symbol || got.side != want.side ||
          got.price != want.price || got.size != want.size ||
          (want.price != 0 && got.trader != want.trader)) {
        fprintf(stderr, "decode mismatch at order %d\n", i - 1);
        return 1;
      }
    }
    if (i != n) {
      fprintf(stderr, "decoded %d orders, expected %d\n", i, n);
      return 1;
    }
  }

  counters::bench_parameter params;
  params.min_repeat = 200;
  params.min_time_ns = 1000000000ULL;
  params.max_repeat = 100000;
  params.min_time_per_inner_ns = 30000;

  /* Timed region: only the Add/Delete decode loop, seeded with a locate
     table already populated by the (untimed) Stock Directory replay above.
     Matches how a real feed handler works - directory messages arrive once
     at session start, not once per replay. */
  itch::Decoder seed;
  {
    const uint8_t* p = wire.data();
    while (*p == itch::kStockDirectory) {
      t_order dummy;
      p += seed.decode(p, dummy);
    }
  }

  counters::event_aggregate agg = counters::bench(
      [&]() {
        itch::Decoder dec = seed;
        const uint8_t* p = wire.data() + offsets[0];
        t_order out;
        for (int i = 0; i < n; ++i) {
          p += dec.decode(p, out);
        }
        /* Nothing after the loop reads p/out/dec, so the whole loop is
           DCE'd without this: an empty lambda still "succeeds", silently
           reporting 0 ns/order. Clobbering forces every iteration to run:
           decode()'s byte offset and locate lookup are data-dependent, so
           the compiler can't compute the final state without executing
           the loop. */
        asm volatile("" : : "g"(p), "g"(&out), "g"(&dec) : "memory");
      },
      params);

  const double orders = static_cast<double>(n);
  printf(
      "ingest decode-only (ITCH-modeled): %d orders/replay, %d samples, "
      "%zu wire bytes\n",
      n,
      agg.iteration_count(),
      wire.size());
  printf("  ns/order      %6.3f   (replay %1.0f ns, fastest %1.0f ns)\n",
         agg.elapsed_ns() / orders,
         agg.elapsed_ns(),
         agg.fastest_elapsed_ns());
  if (agg.cycles() > 0) {
    printf("  cycles/order  %6.2f\n", agg.cycles() / orders);
    printf("  instr/order   %6.2f   (IPC %1.3f)\n",
           agg.instructions() / orders,
           agg.instructions() / agg.cycles());
    printf("  br-miss/order %6.3f   (%1.2f%% of %1.1f branches/order)\n",
           agg.branch_misses() / orders,
           100.0 * agg.branch_misses() / agg.branches(),
           agg.branches() / orders);
  }
  return 0;
}
