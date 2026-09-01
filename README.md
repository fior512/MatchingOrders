# QuantCup limit order book, C++

Multi-core matching engine, ~500 M orders/s per core, near-linear across shards. Real ITCH-modeled ingestion pipeline checked against a live NASDAQ ITCH file, a standing TCP order-entry gateway, a group-commit WAL for crash recovery, and a DPDK NIC path. CppTrader and liquibook benchmarked locally, both against the same real NASDAQ ITCH file this repo uses.

Started from the [QuantCup][] problem: upstream ([ajtulloch/quantcup-orderbook][upstream], `winning-cpp-engine` branch) ported the original hand-coded C engine to C++/STL/Boost. Everything past that core engine is new:
- fixed arrays replacing hot-path STL, Boost dropped entirely
- multi-core sharding with partitioned producers
- ITCH-modeled ingestion pipeline (`ingest/`)
- standing TCP order-entry gateway (`gateway/`)
- group-commit WAL with crash-recovery testing (`wal/`)
- DPDK NIC path (`dpdk/`)
- 3 harness bug fixes

Full methodology, every experiment, and remaining TODO: [PERFORMANCE.md](PERFORMANCE.md).

## Modules

| module | folder | status |
|---|---|---|
| engine | `engine/` | done |
| harness | `harness/` | done |
| sharding | `sharding/` | done |
| ingestion | `ingest/` | decode/RX/end-to-end measured |
| exchange process | `gateway/` | standing TCP order-entry gateway, liveness-tested (13/13 checks) |
| durability | `wal/` | group-commit WAL, crash-recovery tested |
| DPDK | `dpdk/`, `tools/itch_traffic_gen.cpp` | real NIC and in-process (`net_ring`) software path measured |
| CI | `.github/workflows/ci.yml` | Release build + sanitizer (ASan/UBSan) build, both run `test` |

## Current performance

Box: AMD Ryzen 5 7600X, 6C/12T, Zen 4, performance governor. Absolutes swing 10-20% run to run, ratios stable. Full breakdown: PERFORMANCE.md.

| module | measure | upstream | this fork |
|---|---|---|---|
| engine only | M orders/s, bench_engine | 5.9 ns/order (~170 M/s) | 503 ± 20 M/s |
| full pipeline | official score `0.5*(mean+sd)` | 80.53 | 39.85 ± 0.72 |
| full pipeline | mean batch latency, 10 orders | 111 ns | 59.0ns ± 1.1ns |
| sharding, matching only | scaling, 1-4 shards | n/a | near-linear, ~155 ± 5 M/s/core |
| sharding, pipeline | fixed 4-core budget | n/a | 2 shards+2 producers beats 3 shards+1 producer, 1.31x ± 0.01x |
| sharding, producer ratio | shards/producer and producers/shard sweeps | n/a | 1:1 optimal both directions |

"Full pipeline" here is `score`'s own harness: SPSC queue, timer, engine. Feed is a static in-memory array, not a real wire feed, see Ingestion pipeline below.

## Comparators: CppTrader and liquibook, measured locally

Both cloned and built from source on this box. CppTrader consumes the real ITCH file directly. liquibook has no ITCH decoder, so `tools/liquibook_compare.cpp` decodes the file once and replays one identical event stream into both books back to back, same binary, same loop.
Full methodology, build notes, and caveats about what each number does/doesn't include: PERFORMANCE.md, "Comparators" section.

| comparison | this repo | CppTrader | liquibook |
|---|---|---|---|
| matching only, identical real stream | 50.5 ± 0.3 M events/s (`liquibook_compare`) | n/a | 13.25 ± 0.05 M events/s (`liquibook_compare`) |
| real-file decode + match | 15.26 ± 0.04 M orders/s (`bench_pipeline`) | 15.18 ± 0.17 M msg/s (`matching_engine`) | n/a |
| real-file decode + match + market data | n/a | 18.1-48.5 M msg/s (`market_manager` family) | n/a |

Matching row: one binary, both books, the identical stream (TSLA, 7044 events, top symbol of `testdata/itch_sample.bin` by executions, pre-market window 03:04 to 08:35). Both books produce identical fills (974 fills, 66858 shares), so the ratio is apples to apples: ~3.8x.
`n/a` means no comparable binary exists: CppTrader ships no isolated matching-only benchmark, liquibook has no ITCH decoder, this repo has no decode+match+market-data binary.
`bench_pipeline` pays a real loopback UDP RX hop and feeds this repo's synthetic wire model. CppTrader's in-process `matching_engine` reads the real file directly.

This repo's design is fixed-arena, no-allocation.
Matching-only on the identical real stream, it is ~3.8x liquibook's `OrderBook`. Liquibook's book allocates a `std::multimap` node per resting order, this repo's book is fixed arrays.
On the real-file path, `bench_pipeline` lands in the same band as CppTrader's `matching_engine`.
RX, not matching or decode, remains this repo's actual ceiling (see DPDK, below).

## Build

```
make
```

Wraps `cmake -G Ninja` + `ninja` into `build/`. No Boost dependency. `-DBENCH_NETWORK=OFF` skips every target that opens a real socket.

Every target, what it measures, how to run it: [BENCH.md](BENCH.md).

Sanitizer build: `cmake -G Ninja -B build-asan -DCMAKE_BUILD_TYPE=Debug && ninja -C build-asan` (ASan+UBSan, no LTO).

## Threading and scaling

`OrderBook` is instance-scoped, no lock, not thread-safe shared.
`score`/`test`/`engine.cpp` use 1 instance via `OrderBook::get()`.
`shard.h` gives each symbol its own instance, owned by 1 pinned worker, fed through 1 or more `spsc_queue.h` batch lanes.
Each lane is still SPSC, 1 producer thread max.
Best ratio is 1 producer thread per shard either direction.
More shards on 1 producer, or more producers on 1 shard, both cost throughput (see PERFORMANCE.md).

## Ingestion pipeline

`ingest/itch_wire.h`: ITCH-5.0-modeled binary protocol (type-tagged messages, big-endian fields, stock-locate indirection), sized to this engine's own field widths, not real ITCH's wider price/symbol fields. `bench_ingest`/`bench_ingest_rx`/`bench_pipeline` measure decode alone, RX+decode over real loopback UDP, and the full pipeline (RX -> decode -> live engine) wired together.

| stage | measured as | throughput |
|---|---|---|
| decode alone (no syscall) | `bench_ingest` | 1223 M orders/s |
| RX + decode, real loopback UDP, 32 msgs/datagram, 0 drops | `bench_ingest_rx` | 15.79 ± 0.13 M orders/s |
| RX + decode + live engine, wired, 32 msgs/datagram, 0 drops | `bench_pipeline` | 15.26 ± 0.04 M orders/s |
| matching engine alone, for comparison | `bench_engine` | 503 ± 20 M orders/s |

RX/syscall cost is the end-to-end ceiling, not decode or matching.
Matching and decode both sit 1-2 orders of magnitude above the RX floor and never become visible downstream of it.
DPDK is the correct next lever, not further engine or decode work.
Full derivation: PERFORMANCE.md.

[QuantCup]: http://www.quantcup.org/home/spec
[upstream]: https://github.com/ajtulloch/quantcup-orderbook
