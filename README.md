
# QuantCup limit order book, C++

Matching engine from the [QuantCup][] problem. Upstream ([ajtulloch/quantcup-orderbook][upstream], `winning-cpp-engine` branch) ported the original hand-coded C engine to C++/STL/Boost. This fork replaces hot-path STL with fixed arrays, fixes 3 harness bugs, adds multi-core sharding with partitioned producers, adds an ITCH-modeled ingestion pipeline checked against a real NASDAQ ITCH file, adds a standing TCP order-entry gateway, and drops the Boost dependency entirely.

Full methodology, every experiment, TODO: [PERFORMANCE.md](PERFORMANCE.md).

## Modules

| module | files | status |
|---|---|---|
| order storage | 7 `std::vector` members | fixed static arrays, one arena |
| price level head/tail | separate fields | interleaved into 1 8-byte struct |
| touched-list | `vector::push_back` (capacity check/order) | array + counter |
| CPU pinning | last-online-CPU / CPU 0 (both hit by IRQs) | IRQ-load-ranked, quietest 2 cores |
| idle producer | `sleep_for(100us)` poll | condition variable park |
| latency sample buffer | faulted in during timed region | pre-touched before timing |
| multi-core | none | `shard.h`: 1 `OrderBook` per shard, IRQ-pinned |
| score mean(avg+sd) | 80.53 | 44-52 |

## Build

Old: 0.173 cache-misses/order against a 2.2 MB working set that should not miss. the cause was 7 separately heap-allocated vectors, so one FIFO hop touched 3 non-adjacent buffers (`size_`, `trader_`, `next_`) plus vector's own `_M_start` indirection.

Wraps `cmake -G Ninja` + `ninja` into `build/`. No Boost dependency. Targets: `test` (correctness), `score` (official harness), `bench_engine` (engine only), `bench_sharded` (sharding scaling), `bench_ingest` (decode cost alone), `bench_ingest_rx` (RX/syscall cost, real loopback UDP), `bench_pipeline` (decode + RX + engine, wired together), `bench_itch_real` (decode a real NASDAQ ITCH file, needs `testdata/`, see PERFORMANCE.md item 9), `gateway` (standing TCP order-entry process), `gateway_smoketest` (liveness check against a running `gateway`).

Sanitizer build: `cmake -G Ninja -B build-asan -DCMAKE_BUILD_TYPE=Debug && ninja -C build-asan` (ASan+UBSan, no LTO).

## Current performance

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

## Benchmarks

Box: AMD Ryzen 5 7600X, 6C/12T, Zen 4, performance governor.

| | upstream | this fork |
|---|---|---|
| official score `0.5*(mean+sd)` | 80.53 | 44-52 (trimmed 41-46) |
| mean batch latency, 10 orders, full pipeline | 111 ns | 65-70 ns |
| engine alone (`bench_engine`) | 5.9 ns/o (169.5M/s) | 3.3 ns/order (303M/s) |

Latency percentiles, full pipeline:

| pct | batch latency | per-order | throughput |
|---|---|---|---|
| engine only | M orders/s, bench_engine | 5.9 ns/order (~170 M/s) | 298-348 M/s |
| full pipeline | official score `0.5*(mean+sd)` | 80.53 | 57-70 (trimmed 41-49) |
| full pipeline | mean batch latency, 10 orders | 111 ns | 64-75 ns |
| sharding, matching only | scaling, 1-4 shards | n/a | near-linear, ~150-160 M/s/core |
| sharding, pipeline | fixed 4-core budget | n/a | 2 shards+2 producers beats 3 shards+1 producer, 1.6-1.9x |
| sharding, producer ratio | shards/producer and producers/shard sweeps | n/a | 1:1 optimal both directions, either extra shards or extra producers loses throughput |
| sharding, producer only | ns/order, real feed, round-robin vs per-destination vs submitBatch() | n/a | round-robin 4.61-4.94 ns (202-217 M/s), per-destination 3.05-3.89 ns (257-327 M/s), batched 4.02-4.17 ns (240-249 M/s) |

"Full pipeline" here is `score`'s own harness: SPSC queue, timer, engine. Feed is a static in-memory array, not a real wire feed, see Ingestion pipeline below.

## vs CppTrader and liquibook, measured locally

Both cloned and built from source on this box, run against the same real NASDAQ ITCH file this repo's own ingestion benchmarks use (`testdata/itch_sample.bin`, 4.37M messages). Full methodology, build notes, and caveats about what each number does/doesn't include: PERFORMANCE.md, "Comparators" section.

| comparison | this repo | CppTrader | liquibook |
|---|---|---|---|
| matching only, in-process, no decode | 297-574 M orders/s (`bench_engine`, synthetic feed) | n/a (no isolated matching-only benchmark in that repo) | 1.61-1.74 M orders/s (`pt_order_book`, synthetic feed) |
| real-file decode + match | ~15 M orders/s (`bench_pipeline`, RX+decode+match, real UDP) | 15.0-15.35 M msg/s (`matching_engine`, decode+match, no network) | n/a (no ITCH decoder) |
| real-file decode + match + market data | n/a (no single binary combines these 3) | 18.1-48.5 M msg/s across `market_manager`/`_optimized`/`_optimized_aggressive` | n/a |

Matching-only, this repo's fixed-arena/no-allocation design is ~170-330x liquibook's allocation-per-order `SimpleOrderBook`. On the real-file path, this repo's `bench_pipeline` (which pays a real network RX hop CppTrader's in-process benchmark doesn't) lands in the same band as CppTrader's `matching_engine` — a partial but real signal that RX, not matching or decode, remains this repo's actual ceiling (see DPDK, below).

## Threading and scaling

`OrderBook` is instance-scoped, no lock, not thread-safe on shared instances. 2 threads on 2 different instances: safe. `score`/`test`/`engine.cpp` still use 1 instance via `OrderBook::get()`. `shard.h` makes 1 instance/symbol.

`shard.h`: N physical-core-pinned worker threads (same IRQ-ranked pinning as above), each owning 1 command queue + N `OrderBook`s. `registerSymbol()` hash-routes a symbol to a shard, so all its orders land on the same book and thread. Queue: `spsc_queue.h` batch ring, 256-command producer batches. Unbatched 1-message-at-a-time was tried first: ~4x cost/order vs the engine itself, same per-message cross-core tax score.cpp's original harness paid.

Measured, feed replicated 1x/shard so shard count is the only variable:

| mode | scaling | notes |
|---|---|---|
| matching-only (preloaded queue, pure `limit()`/`cancel()`) | near-linear 1-4 shards, ~150-160 M/s/core | 5 shards inconsistent, `pick_cpus(5)` claims every non-CPU-0 core, starves producer |
| pipeline (1 producer feeds all shards, realistic shape) | flat, ~110-170 M/s regardless of N | producer's own enqueue cost is the bottleneck once N>1 |

2 bugs found building this:

| bug | symptom | fix |
|---|---|---|
| shared `std::atomic` trade counter across shards | every shard's trades serialize on 1 cache line, matching-only table looked flat | per-shard single-writer counter, `t_currentShard` thread-local |
| `registerSymbol()` hash collision + preload-before-start bench mode | 1 shard's queue overflows before any consumer runs, `flush()` retry loop spins forever | `registerSymbolOnShard()`: explicit placement, sidesteps hash |


## Ingestion pipeline

`itch_wire.h`: ITCH-5.0-modeled binary protocol (type-tagged messages, big-endian fields, stock-locate indirection), sized to this engine's own field widths, not real ITCH's wider price/symbol fields. `bench_ingest.cpp`/`bench_ingest_rx.cpp`/`bench_pipeline.cpp` measure decode alone, RX+decode over real loopback UDP, and the full pipeline (RX -> decode -> live engine) wired together.

| stage | measured as | throughput |
|---|---|---|
| decode alone (no syscall) | `bench_ingest` | 877-901 M orders/s |
| RX + decode, real loopback UDP, 32 msgs/datagram, 0 drops | `bench_ingest_rx` | 12.04-14.16 M orders/s |
| RX + decode + live engine, wired, 32 msgs/datagram, 0 drops | `bench_pipeline` | 12.98-14.40 M orders/s |
| matching engine alone, for comparison | `bench_engine` | 298-348 M orders/s |

RX/syscall cost is the end-to-end ceiling, not decode or matching: matching and decode both sit 1-2 orders of magnitude above the RX floor and never become visible downstream of it. DPDK is the correct next lever, not further engine or decode work. Full derivation: PERFORMANCE.md.

[QuantCup]: http://www.quantcup.org/home/spec
[upstream]: https://github.com/ajtulloch/quantcup-orderbook
