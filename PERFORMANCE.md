# Performance

| setup | |
|---|---|
| CPU | AMD Ryzen 5 7600X (Zen 4) |
| OS, compiler | Linux 6.18.66-1-lts, GCC 16.2.1 |
| benchmark | [matching-engine-benchmark](https://github.com/flash1-dev/matching-engine-benchmark) (MEB) at `424e4e5` |
| this repo | `5620ebd` for the README table, `b7a8726` for the tables below |
| level index | `bitmap3` unless stated |

## Matching-engine benchmark

MEB replays the same synthetic order stream for each adapter and checks the canonical report hash, including maker and taker IDs. Its audit run checks best bid, best ask and depth at sampled points. The headline rates in the [README](README.md#result) time engine and adapter work through report publication, with the harness subtracting audit probes and timing prebuild separately.

The README table uses 10 timing runs plus one state audit per scenario. Every row shares the harness report queue except "own report ring" (`meb_adapter_transport.so`), which brings its own queue and is not a 1:1 comparison.

The upstream QuantCup row is the version patched by MEB. It passes the report hash and state audit on all five scenarios, but its `static` and `normal` timings exceed the harness probe-time cap, so MEB marks them and the worst-case score `INVALID`.

### Per-message comparison

Median M messages/s over three perf runs per cell. Every engine receives messages one at a time (`ME_NO_BATCH=1`), with the default report queue and seed 23 (1,996,097 messages per scenario). Matcher and drainer are pinned to cores 2 and 3. Prebuild time is added to the timed window. Every run passes the report hash.

| Engine | Static | Normal | Swing-25 | Swing-40 | Flash-crash | Lowest median |
|---|---:|---:|---:|---:|---:|---:|
| This repo | 30.62 | 30.44 | 28.32 | 29.63 | 29.38 | **28.32** |
| lcv3 | 20.48 | 16.76 | 17.26 | 16.24 | 16.60 | 16.24 |
| llc993 | 20.83 | 16.59 | 15.63 | 15.97 | 17.20 | 15.63 |
| cpp_orderbook | 14.96 | 14.45 | 14.10 | 14.21 | 14.07 | 14.07 |
| CppTrader | 14.94 | 13.69 | 13.57 | 13.39 | 14.35 | 13.39 |

The adapters differ on three points.

- **Delivery.** This repo and `cpp_orderbook` export `engine_on_batch`. MEB uses it by default. The other three use per-message callbacks. `ME_NO_BATCH=1` removes this difference.
- **Prebuild.** This repo converts new and modify messages into native orders ahead of the timer. lcv3 exports an empty prebuild hook. The adjusted rate charges the measured prebuild pass while preserving the original order of execution.
- **Build.** This repo uses `-O3 -march=native -DNDEBUG -flto`. The other C++ adapters use `-O3 -march=native` without LTO. llc993 uses Rust release mode with `target-cpu=native`.

## Level-index variants

Every variant has a `build/meb_adapter_<variant>.so` target with the same native order and report paths. The index controls how the matcher finds the best occupied price. `flat_scan` walks ticks using a best-price bound. All other variants track occupied prices explicitly. The `root_*` variants share 32-key blocks and differ in how they search the block minima.

Median M messages/s over three interleaved perf runs per cell. Same workload, cores, per-message dispatch and report queue as above. Prebuild time is excluded. Every run passes the report hash.

| Index | Static | Flash-crash |
|---|---:|---:|
| `bitmap3` (default) | 32.72 | **31.83** |
| `flat_scan` | **35.66** | 1.96 |
| `sorted_vector` | 33.80 | 30.45 |
| `rbtree` | 32.86 | 24.31 |
| `root_range` | 30.77 | 24.99 |
| `root_eytzinger` | 33.39 | 26.85 |
| `root_eytzinger_prefetch` | 32.91 | 26.42 |
| `root_tern_global` | 33.86 | 26.68 |
| `root_tern_global_branchy` | 33.14 | 25.94 |
| `root_tern_subtree` | 33.38 | 26.89 |
| `root_stree16` | 33.52 | 26.81 |

`top_search_bench` measures the search kernels alone: independent query throughput, dependent query latency, rebuild and minimum updates. The full engine also pays for maintaining the index as prices appear and disappear.

## Multi-book sharding

`bench_liquidity --scale` runs one pinned producer and four pinned `bitmap3` workers on physical cores. Eight hot symbols receive 75% of messages. In the shifted trace, eight different symbols receive that share. Every four messages contain three inserts, one cancel, and one expected fill. The legacy shard path counts both execution callbacks per fill. Every run checks the total against the expected count.

Each trial starts with fresh books. Hash placement uses the symbol hash. Initial LPT assigns the heaviest books to the least-loaded worker using the initial weights for both traces. Phase LPT uses exact weights for the shifted trace. It measures placement with foreknowledge. Live handoff cost remains unmeasured.

Rates are medians of three trials per cell, in M messages/s. Max/mean is the busiest worker's message count divided by the mean worker count. Pipeline includes submit and drain. Backlog drain preloads one window at a time and sums worker start, drain and join time across eight windows.

| Symbols | Traffic | Placement | Max/mean | Pipeline | Backlog drain |
|---:|---|---|---:|---:|---:|
| 64 | Initial | Hash | 1.38× | 136.16 | 302.11 |
| 64 | Initial | Initial LPT | 1.00× | 132.80 | 354.06 |
| 64 | Shifted | Hash | 1.38× | 136.22 | 302.97 |
| 64 | Shifted | Initial LPT | 1.36× | 136.09 | 328.18 |
| 64 | Shifted | Phase LPT | 1.00× | 135.37 | 373.38 |
| 256 | Initial | Hash | 1.75× | 138.19 | 328.91 |
| 256 | Initial | Initial LPT | 1.00× | 134.99 | 451.25 |
| 256 | Shifted | Hash | 1.38× | 135.91 | 369.01 |
| 256 | Shifted | Initial LPT | 1.37× | 134.81 | 397.81 |
| 256 | Shifted | Phase LPT | 1.00× | 135.00 | 436.53 |
| 512 | Initial | Hash | 1.75× | 139.60 | 349.96 |
| 512 | Initial | Initial LPT | 1.00× | 138.64 | 501.25 |
| 512 | Shifted | Hash | 1.38× | 139.36 | 421.18 |
| 512 | Shifted | Initial LPT | 2.12× | 143.63 | 313.09 |
| 512 | Shifted | Phase LPT | 1.00× | 139.64 | 473.01 |

Each trial replays 1.84 M, 8.13 M or 16.52 M messages at 64, 256 or 512 symbols. The benchmark needs about 10 GiB of RAM. At 512 symbols, the shifted workload makes the initial LPT assignment more imbalanced than hashing. Phase LPT restores even load and cuts drain time by about a third versus initial LPT. The single-producer pipeline stays around 133-144 M messages/s. These synthetic books have shallow depth, so the results cover placement and queue throughput for this workload.

## Liquibook replay

Compared with Liquibook at `2427613b`, both books built with `-O3 -flto` and pinned to CPU 2. Each benchmark alternates the engines and reports medians over timed passes. Both use the same local Nasdaq ITCH sample, `testdata/itch_sample.bin`.

| Benchmark | This repo | Liquibook | Ratio |
|---|---:|---:|---:|
| `compare_book`, 64 symbols, prebuilt per-symbol streams | 6.692 ns/event | 45.173 ns/event | 6.75× |
| `compare_e2e`, 16 symbols, in-memory decode and routing | 65.14 M input messages/s | 31.15 M input messages/s | 2.09× |

This replay uses the legacy QuantCup add/cancel interface. The translator rounds prices down to cents, models partial cancels as full deletes, and turns executions into synthetic takers. Taker events are below 0.1% of the sample, so this mostly measures add and cancel. The end-to-end rate counts every input message, including ignored messages. Both engines produce the same fill prices and quantities per symbol. Order identity and book state are not compared.

## Run the benchmarks

Build the [MEB harness and adapters](README.md#build) first. From the repo root, use `run_challenge.py` for repeated timing and one audit per scenario.

```bash
(
  cd third_party/meb
  ME_NO_BATCH=1 python3 scripts/run_challenge.py \
    --compare ../../build/meb_adapter.so ./lcv3_adapter.so ./llc993_adapter.so \
      ./cpp_orderbook_adapter.so ./cpptrader_adapter.so \
    --matcher-core 2 --drainer-core 3 --perf-runs 3
)
```

The challenge prints timed rates. For the adjusted comparison, divide each trial's `throughput_msgs_per_s` by `1 + prebuild_ratio` in the harness JSON and take the median. Use two different physical cores available on your machine.

Build and compare a specific index by its adapter target.

```bash
cmake --build build --target meb_adapter_bitmap3 meb_adapter_root_range
(
  cd third_party/meb
  ME_NO_BATCH=1 python3 scripts/run_challenge.py \
    --compare ../../build/meb_adapter_bitmap3.so ../../build/meb_adapter_root_range.so \
    --scenario flash-crash --matcher-core 2 --drainer-core 3 --perf-runs 3
)
```

```bash
cmake --build build --target bench_liquidity
./build/bench_liquidity --scale
./build/top_search_bench 2 7
./build/compare_book testdata/itch_sample.bin 64 2
./build/compare_e2e testdata/itch_sample.bin 16 2
```

For correctness, run `level_index_test` for differential index coverage, `native_ops_test` for reports and order lifecycle, and `compare_test` for the replay adapters.
