# QuantCup limit order book, C++

Matching engine from the [QuantCup][] problem. Winning original: hand-coded C, intrusive linked lists, globals.

Upstream ([ajtulloch/quantcup-orderbook][upstream], `winning-cpp-engine` branch) ported to C++/STL/Boost: 7 `std::vector` members for order arena and price ladders. This fork replaces hot-path STL with fixed arrays, fixes 3 harness bugs, adds multi-core sharding with partitioned producers.

Full methodology, every experiment, TODO: [PERFORMANCE.md](PERFORMANCE.md).

## Modules

| module | files | status |
|---|---|---|
| engine | `order_book.h/.cpp`, `engine.cpp`, `types.h`, `constants.h` | done |
| harness | `score.cpp`, `spsc_queue.h`, `cpu_topology.h` | done |
| sharding | `shard.h`, `bench_sharded.cpp` | done |
| ingestion | none yet | TODO |
| DPDK | none yet | TODO, blocked on ingestion |

## Build

```
make
```

Wraps `cmake -G Ninja` + `ninja` into `build/`. Targets: `test` (correctness), `score` (official harness), `bench_engine` (engine only), `bench_sharded` (sharding scaling).

## Current performance

Box: AMD Ryzen 5 7600X, 6C/12T, Zen 4, performance governor. Absolutes swing 10-20% run to run, ratios stable. Full breakdown: PERFORMANCE.md.

| module | measure | upstream | this fork |
|---|---|---|---|
| engine only | M orders/s, bench_engine | 5.9 ns/order (~170 M/s) | 298-348 M/s |
| full pipeline | official score `0.5*(mean+sd)` | 80.53 | 44-52 (trimmed 41-46) |
| full pipeline | mean batch latency, 10 orders | 111 ns | 65-70 ns |
| sharding, matching only | scaling, 1-4 shards | n/a | near-linear, ~150-160 M/s/core |
| sharding, pipeline | fixed 4-core budget | n/a | 2 shards+2 producers beats 3 shards+1 producer, 1.6-1.9x |
| sharding, producer ratio | shards/producer and producers/shard sweeps | n/a | 1:1 optimal both directions, either extra shards or extra producers loses throughput |
| sharding, producer only | ns/order, real feed, round-robin vs per-destination vs submitBatch() | n/a | round-robin 4.61-4.94 ns (202-217 M/s), per-destination 3.05-3.89 ns (257-327 M/s), batched 4.02-4.17 ns (240-249 M/s) |

## Threading and scaling

`OrderBook` is instance-scoped, no lock, not thread-safe shared. `score`/`test`/`engine.cpp` use 1 instance via `OrderBook::get()`. `shard.h` gives each symbol its own instance, owned by 1 pinned worker, fed through 1 or more `spsc_queue.h` batch lanes. Each lane is still SPSC, 1 producer thread max. Best ratio is 1 producer thread per shard either direction (more shards on 1 producer, or more producers on 1 shard, both cost throughput, see PERFORMANCE.md).

[QuantCup]: http://www.quantcup.org/home/spec
[upstream]: https://github.com/ajtulloch/quantcup-orderbook
