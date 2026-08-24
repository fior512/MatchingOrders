# QuantCup limit order book, C++

Multi-core matching engine, 415 M orders/s per core, near-linear across shards. Real ITCH-modeled ingestion pipeline checked against a live NASDAQ ITCH file, a standing TCP order-entry gateway, a group-commit WAL for crash recovery, and a DPDK NIC path. Benchmarked head-to-head against CppTrader and liquibook on the same real ITCH file, not synthetic numbers on both sides.

Started from the [QuantCup][] problem: upstream ([ajtulloch/quantcup-orderbook][upstream], `winning-cpp-engine` branch) ported the original hand-coded C engine to C++/STL/Boost. Everything past that core engine is new:
- fixed arrays replacing hot-path STL, Boost dropped entirely
- multi-core sharding with partitioned producers
- ITCH-modeled ingestion pipeline (`ingest/`)
- standing TCP order-entry gateway (`gateway/`)
- group-commit WAL with crash-recovery testing (`wal/`)
- DPDK NIC path (`dpdk/`)
- 3 harness bug fixes

Full methodology, every experiment, TODO: [PERFORMANCE.md](PERFORMANCE.md).

## Modules

| module | folder | status |
|---|---|---|
| engine | `engine/` | done |
| harness | `harness/` | done |
| sharding | `sharding/` | done |
| ingestion | `ingest/` | decode/RX/end-to-end measured, no real NIC module |
| exchange process | `gateway/` | standing TCP order-entry gateway, liveness-tested (13/13 checks) |
| durability | `wal/` | group-commit WAL, crash-recovery tested |
| DPDK | `dpdk/`, `tools/itch_traffic_gen.cpp` | real NIC: 0.77 M orders/s (link-bound, ~300 Mbit/s effective); in-process (`net_ring`, burst-of-32): 512 ± 2 M orders/s |
| CI | `.github/workflows/ci.yml` | Release build + sanitizer (ASan/UBSan) build, both run `test` |

## Build

```
make
```

Wraps `cmake -G Ninja` + `ninja` into `build/`. No Boost dependency. `-DBENCH_NETWORK=OFF` skips every target that opens a real socket.

Every target, what it measures, how to run it: [BENCH.md](BENCH.md).

Sanitizer build: `cmake -G Ninja -B build-asan -DCMAKE_BUILD_TYPE=Debug && ninja -C build-asan` (ASan+UBSan, no LTO).

## Current performance

Box: AMD Ryzen 5 7600X, 6C/12T, Zen 4, performance governor. Absolutes swing 10-20% run to run, ratios stable. Full breakdown: PERFORMANCE.md.

| module | measure | upstream | this fork |
|---|---|---|---|
| engine only | M orders/s, bench_engine | 5.9 ns/order (~170 M/s) | 415 ± 42 M/s |
| full pipeline | official score `0.5*(mean+sd)` | 80.53 | 47.25 ± 1.95 |
| full pipeline | mean batch latency, 10 orders | 111 ns | 74.5ns ± 3.5ns |
| sharding, matching only | scaling, 1-4 shards | n/a | near-linear, ~155 ± 5 M/s/core |
| sharding, pipeline | fixed 4-core budget | n/a | 2 shards+2 producers beats 3 shards+1 producer, 1.75x ± 0.15x |
| sharding, producer ratio | shards/producer and producers/shard sweeps | n/a | 1:1 optimal both directions |

"Full pipeline" here is `score`'s own harness: SPSC queue, timer, engine. Feed is a static in-memory array, not a real wire feed, see Ingestion pipeline below.

## vs CppTrader and liquibook, measured locally

Both cloned and built from source on this box, run against the same real NASDAQ ITCH file this repo's own ingestion benchmarks use (`testdata/itch_sample.bin`, 4.37M messages). Full methodology, build notes, and caveats about what each number does/doesn't include: PERFORMANCE.md, "Comparators" section.

| comparison | this repo | CppTrader | liquibook |
|---|---|---|---|
| matching only, in-process, no decode | 415 ± 42 M orders/s (`bench_engine`, synthetic feed) | n/a (no isolated matching-only benchmark in that repo) | 1.68 ± 0.07 M orders/s (`pt_order_book`, synthetic feed) |
| real-file decode + match | ~12.5 M orders/s (`bench_pipeline`, RX+decode+match, real UDP) | 15.18 ± 0.17 M msg/s (`matching_engine`, decode+match, no network) | n/a (no ITCH decoder) |
| real-file decode + match + market data | n/a (no single binary combines these 3) | 18.1-48.5 M msg/s across `market_manager`/`_optimized`/`_optimized_aggressive` | n/a |

Matching-only, this repo's fixed-arena/no-allocation design is ~250x ± 80x liquibook's allocation-per-order `SimpleOrderBook`. On the real-file path, this repo's `bench_pipeline` (which pays a real network RX hop CppTrader's in-process benchmark doesn't) lands in the same band as CppTrader's `matching_engine`. RX, not matching or decode, remains this repo's actual ceiling (see DPDK, below).

## Threading and scaling

`OrderBook` is instance-scoped, no lock, not thread-safe shared. `score`/`test`/`engine.cpp` use 1 instance via `OrderBook::get()`. `shard.h` gives each symbol its own instance, owned by 1 pinned worker, fed through 1 or more `spsc_queue.h` batch lanes. Each lane is still SPSC, 1 producer thread max. Best ratio is 1 producer thread per shard either direction (more shards on 1 producer, or more producers on 1 shard, both cost throughput, see PERFORMANCE.md).

## Ingestion pipeline

`ingest/itch_wire.h`: ITCH-5.0-modeled binary protocol (type-tagged messages, big-endian fields, stock-locate indirection), sized to this engine's own field widths, not real ITCH's wider price/symbol fields. `bench_ingest`/`bench_ingest_rx`/`bench_pipeline` measure decode alone, RX+decode over real loopback UDP, and the full pipeline (RX -> decode -> live engine) wired together.

| stage | measured as | throughput |
|---|---|---|
| decode alone (no syscall) | `bench_ingest` | 820.5 ± 64.5 M orders/s |
| RX + decode, real loopback UDP, 32 msgs/datagram, 0 drops | `bench_ingest_rx` | 12.69 ± 0.07 M orders/s |
| RX + decode + live engine, wired, 32 msgs/datagram, 0 drops | `bench_pipeline` | 12.46 ± 0.01 M orders/s |
| matching engine alone, for comparison | `bench_engine` | 415 ± 42 M orders/s |

RX/syscall cost is the end-to-end ceiling, not decode or matching: matching and decode both sit 1-2 orders of magnitude above the RX floor and never become visible downstream of it. DPDK is the correct next lever, not further engine or decode work. Full derivation: PERFORMANCE.md.

[QuantCup]: http://www.quantcup.org/home/spec
[upstream]: https://github.com/ajtulloch/quantcup-orderbook
