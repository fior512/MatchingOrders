QuantCup limit order book in C++ ================================

Matching engine from the [QuantCup][] problem, C++ implementation. Winning original was hand-coded C: intrusive linked lists, globals.

Upstream ([ajtulloch/quantcup-orderbook][upstream], `winning-cpp-engine` branch): STL/Boost port, 7 `std::vector` members for order arena + price ladders.

This fork: walked back STL in the hot path, fixed 3 harness bugs, added multi-core sharding. Full numbers: [PERFORMANCE.md](PERFORMANCE.md).

## vs upstream

| | upstream | this fork |
|---|---|---|
| order storage | 7 `std::vector` members | fixed static arrays, one arena |
| price level head/tail | separate fields | interleaved into 1 8-byte struct |
| touched-list | `vector::push_back` (capacity check/order) | array + counter |
| CPU pinning | last-online-CPU / CPU 0 (both hit by IRQs) | IRQ-load-ranked, quietest 2 cores |
| idle producer | `sleep_for(100us)` poll | condition variable park |
| latency sample buffer | faulted in during timed region | pre-touched before timing |
| multi-core | none | `shard.h`: 1 `OrderBook` per shard, IRQ-pinned |
| official score | 80.53 | 44-52 |

## Why the engine got faster

Old: 0.173 cache-misses/order against a 2.2 MB working set that should not miss. Cause: 7 separately heap-allocated vectors, so one FIFO hop touched 3 non-adjacent buffers (`size_`, `trader_`, `next_`) plus vector's own `_M_start` indirection.

Fix: one static arena, fields for the same id adjacent in memory.

Result:

| metric | before | after | delta |
|---|---|---|---|
| cache-misses/order | 0.173 | 0.020 | -88% |
| cycles/order | 31.0 | 17.3 | -44% |
| instructions/order | 51.6 | 32.6 | -37% |
| IPC | 1.66 | 1.88 | +13% |

Cycles falling faster than instructions, IPC rising: memory-stall removal, not code trimming. Also a counterexample to "SoA always beats AoS", same id read across 3 fields, so 1 interleaved arena wins here.

## IRQ-aware pinning (score.cpp)

Bug: producer pinned to last-online CPU (SMT sibling of a core eating ~40M interrupts/sec). Consumer pinned to CPU 0 (default target for unbound IRQs on most Linux boxes). Both threads sat on the noisiest cores available.

Fix: `cpu_topology.h` reads `/proc/interrupts`, ranks physical cores by interrupt load, hands out the 2 quietest, 1 thread/core, never CPU 0's core. Same logic reused by `shard.h` for N-core sharding.

Other 2 harness bugs, score.cpp:

| bug | cost | fix |
|---|---|---|
| idle producer polls `sleep_for(100us)` | re-arms hrtimer ~10k/s on neighbor core | park on condvar |
| 14 MB sample vector faulted in mid-run | 1 page fault = 1,081,840 ns outlier, ~810ns sd on its own | pre-touch before timing |

111ns original mean batch latency breakdown: engine ~52%, `clock_gettime` (2 calls/batch) ~27%, SPSC drain ~21%. `score` now reports p50/p90/p99/ p99.9/p99.99 + trimmed score. `QC_TIMER=tsc` swaps in rdtsc, off by default.

## Checked, not assumed

| claim | verdict | why |
|---|---|---|
| PMR arena / huge pages | not needed | hot path already has 0 allocations |
| bitset level scan (`__builtin_ctzll`) | worse, measured | feed clusters 48 levels tight, walk never skips more than 0-1 empty levels; ctz adds load+branch for nothing. +38% ns/order, +80% branch-misses. See PERFORMANCE.md. |
| shard-per-core | implemented, works | matching scales near-linear/core. Producer does not, see below. |

## Benchmarks

Box: AMD Ryzen 5 7600X, 6C/12T, Zen 4, performance governor. No sudo here to test powersave governor, still open. Numbers vary 10-20% run to run; ratios are stable, trust those over absolute ns.

| | upstream | this fork |
|---|---|---|
| official score `0.5*(mean+sd)` | 80.53 | 44-52 (trimmed 41-46) |
| mean batch latency, 10 orders, full pipeline | 111 ns | 65-70 ns |
| engine alone (`bench_engine`) | 5.9 ns/order | 3.3 ns/order (~300M/s) |

Latency percentiles, full pipeline:

| pct | batch latency | per-order | throughput |
|---|---|---|---|
| p50 | 60-70 ns | 6-7 ns | 143-167 M/s |
| p90 | 90 ns | 9 ns | 111 M/s |
| p99 | 110-120 ns | 11-12 ns | 83-91 M/s |
| p99.9 | 140-150 ns | 14-15 ns | 67-71 M/s |
| p99.99 | 200-230 ns | 20-23 ns | 43-50 M/s |

Tail = scheduler/cache jitter on a non-isolated core, not matching code. isolcpus/nohz_full/RLIMIT_RTPRIO would tighten it, not done here, see PERFORMANCE.md's "what is left".

## Threading and scaling

`OrderBook` is instance-scoped, no lock, not thread-safe on shared instances. 2 threads on 2 different instances: safe. `score`/`test`/`engine.cpp` still use 1 instance via `OrderBook::get()`. `shard.h` makes 1 instance/symbol.

`shard.h`: N physical-core-pinned worker threads (same IRQ-ranked pinning as above), each owning 1 command queue + N `OrderBook`s. `registerSymbol()` hash-routes a symbol to a shard, so all its orders land on the same book and thread. Queue: `spsc_queue.h` batch ring, 256-command producer batches. Unbatched 1-message-at-a-time was tried first: ~4x cost/order vs the engine itself, same per-message cross-core tax score.cpp's original harness paid.

Measured, feed replicated 1x/shard so shard count is the only variable:

| mode | scaling | notes |
|---|---|---|
| matching-only (preloaded queue, pure `limit()`/`cancel()`) | near-linear 1-4 shards, ~150-160 M/s/core | 5 shards inconsistent, `pick_cpus(5)` claims every non-CPU-0 core, starves producer |
| pipeline (1 producer feeds all shards, realistic shape) | flat, ~110-170 M/s regardless of N | producer's own enqueue cost is the bottleneck once N>1 |

Checked and ruled out: DPDK. It fixes kernel-bypass NIC RX; there is no RX path here (`score_feed.h` is a static in-memory array), nothing to bypass. Real fix for the flat pipeline: more producer threads, 1 each owning a disjoint shard subset, not implemented. Full reasoning + the routing-layer fix that was tried instead: PERFORMANCE.md.

2 bugs found building this:

| bug | symptom | fix |
|---|---|---|
| shared `std::atomic` trade counter across shards | every shard's trades serialize on 1 cache line, matching-only table looked flat | per-shard single-writer counter, `t_currentShard` thread-local |
| `registerSymbol()` hash collision + preload-before-start bench mode | 1 shard's queue overflows before any consumer runs, `flush()` retry loop spins forever | `registerSymbolOnShard()`: explicit placement, sidesteps hash |

Multi-VM sharding composes the same way (1 `ShardedExchange`/VM, disjoint symbols) but trades in-process SPSC for a network/bus hop, which will dominate the few-ns/order engine cost. Only worth it past single-host core count, this box's 5 usable cores (6 physical, 1 reserved for CPU 0's IRQs) are not there yet.

[QuantCup]: http://www.quantcup.org/home/spec
[upstream]: https://github.com/ajtulloch/quantcup-orderbook
