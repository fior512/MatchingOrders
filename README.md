# QuantCup limit order book, C++

Price time priority matching engine on fixed arrays with a selectable price level index, checked and ranked with the [matching-engine-benchmark][meb] and compared head to head with liquibook on NASDAQ ITCH data.

Started from the [QuantCup][] problem, upstream is [ajtulloch/quantcup-orderbook][upstream] (`winning-cpp-engine` branch).

## Result: matching-engine-benchmark

Benchmark: [flash1-dev/matching-engine-benchmark][meb], pinned at commit `424e4e5`.
Workload: 1 symbol calibrated to NVDA, 1,000,000 new orders (1,996,097 messages with cancels and modifies), 5 scenarios, seed 23.
Timed window includes the engine report stream through an SPSC queue and `engine_flush()`.
Correctness: SHA-256 of the whole report stream vs a byte identical consensus, plus a 192 point book state audit vs liquibook.
Ranking: worst of the 5 scenario medians.

Box for every number below: AMD Ryzen 5 7600X (Zen 4), cpu governor `powersave`, single box, gcc 16.2.1, `-O3 -march=native`, Linux 6.18.

### Conformance

| check | result |
|---|---|
| `scripts/conformance_check.py` report stream, 34 cases | 34/34 CONFORMANT |
| `scripts/conformance_check.py` book state, 33 cases (deep sweep case is report only) | 33/33 |
| harness `--mode audit`, scenario `normal` | hash PASS, state audit PASS 192/192, VALID |
| harness `--mode perf`, scenario `normal` | hash PASS, VALID |
| variants checked | flat_scan, bitmap3, sorted_vector, root_range, rbtree, root_eytzinger, root_eytzinger_prefetch, root_tern_global, root_tern_subtree, root_tern_global_branchy, root_stree16: all 34/34 report, 33 state |
| 5 variants, `--mode audit` scenario `flash-crash` | VALID, state audit 192/192 per variant |

### Same box, full challenge (10 perf runs + 1 audit run per scenario, median M msgs/s, `run_challenge.py`, no taskset)

The `meb (old engine)` row is the engine before the LevelIndex refactor (flat tick walk).
No full challenge exists for the current LevelIndex variants.

| engine | static | normal | swing-25 | swing-40 | flash-crash | worst | verdict |
|---|---|---|---|---|---|---|---|
| llc993 (Rust) | 19.21 | 14.77 | 14.01 | 15.13 | 15.37 | 14.01 (swing-25) | VALID |
| cpp_orderbook | 14.09 | 13.35 | 13.21 | 13.45 | 13.65 | 13.21 (swing-25) | VALID |
| cpptrader | 13.29 | 12.29 | 12.25 | 12.56 | 9.18 | 9.18 (flash-crash) | VALID |
| hroptatyr_clob | 5.59 | 6.00 | 5.81 | 6.04 | 6.26 | 5.59 (static) | VALID |
| meb (old engine, flat tick walk) | 19.94 | 8.98 | 1.46 | 0.85 | 0.50 | 0.50 (flash-crash) | VALID |
| liquibook | 0.065 | 6.53 | 4.39 | 7.58 | 4.76 | 0.065 (static) | VALID |
| quantcup upstream (u32 price patch) | 14.29 | 12.32 | 2.02 | 1.18 | 0.70 | n/a | INVALID on static, normal |
| geseq | 5.19 | 2.73 | 4.32 | 4.34 | 4.43 | n/a | INVALID on all 5 |

INVALID rows: the harness gates a run INVALID when audit probes take more than a quarter of the timed window (`docs/ANTI_CHEAT.md`).
Recorded `excluded_frac` in the static perf result files: quantcup 0.71, geseq 0.59.

### Same box, 3-run screen of the LevelIndex variants (median of 3 `harness --mode perf` runs, M msgs/s, scenario then run then variant interleaved)

| variant | static | normal | swing-25 | swing-40 | flash-crash | worst |
|---|---|---|---|---|---|---|
| baseline (pre refactor engine) | 19.98 | 11.60 | 1.81 | 1.05 | 0.63 | 0.63 |
| flat_scan (default) | 19.72 | 14.81 | 3.95 | 2.51 | 1.55 | 1.55 |
| bitmap3 | 19.52 | 17.18 | 16.79 | 16.93 | 16.87 | 16.79 |
| sorted_vector | 19.70 | 16.96 | 16.68 | 16.78 | 16.81 | 16.68 |
| root_range | 17.78 | 14.93 | 14.60 | 14.23 | 10.59 | 10.59 |
| rbtree | 18.12 | 14.53 | 14.00 | 13.85 | 9.39 | 9.39 |

The screen shows the flash-crash scenario last, all variants slowed there.
Per run values and the re-run of that scenario are in [PERFORMANCE.md](PERFORMANCE.md).

### Reference figures from the benchmark authors (not ours)

Worst case M msgs/s, seed 23, AWS Graviton4 (Neoverse-V2), median of 10 trials, as published by the benchmark.

| engine | worst case |
|---|---|
| FlashOne (publisher reference, closed) | 103.39 |
| lcv3 | 9.25 |
| e820 | 8.19 |
| geseq/cpp-orderbook | 7.94 |
| CppTrader | 7.26 |
| Exchange-core | 1.40 |
| QuantCup | 0.57 |
| Liquibook | 0.03 |

Different hardware: these do not compare to the Ryzen numbers above.

### Level index variant

| item | value |
|---|---|
| default in `engine/order_book.h` | `flat_scan` |
| fastest in the 3-run screen | `bitmap3` (worst 16.79), `sorted_vector` (worst 16.68) |
| selection | `-DOB_LEVEL_INDEX=<variant>` at compile time |

## Result: head to head against liquibook on ITCH

Numbers, protocol and limits: [PERFORMANCE.md](PERFORMANCE.md) section (d).

| benchmark | what is timed | ratio |
|---|---|---|
| `compare_book` | book calls only, top 64 symbols, 2,802,777 events | liquibook / quantcup ns per event = 9.78 |
| `compare_e2e` | raw ITCH bytes to book, top 16 symbols, 4,370,635 messages | quantcup / liquibook M msg/s = 2.34 |

Both ratios were measured before the price domain widening.

## Build

```
make
```

Runs `cmake -G Ninja` and `ninja` into `build/`.
The meb adapters are built only when `third_party/meb` exists.

liquibook resolution order:

| order | source |
|---|---|
| 1 | `third_party/liquibook` if present (gitignored) |
| 2 | CMake `FetchContent` of `enewhuis/liquibook` at `2427613b32f1667abae68a01df6af9ba8270f8e7` (network at configure time) |

```
git clone https://github.com/enewhuis/liquibook third_party/liquibook
git -C third_party/liquibook checkout 2427613b32f1667abae68a01df6af9ba8270f8e7
```

### Benchmark harness and baselines

```
git clone https://github.com/flash1-dev/matching-engine-benchmark third_party/meb
git -C third_party/meb checkout 424e4e5
make -C third_party/meb
(cd third_party/meb && scripts/build_baselines.sh liquibook quantcup)
make
```

Requires Boost, cmake, a C++17 compiler.
The audit mode checks against the `liquibook` baseline, so `liquibook_adapter.so` must exist.

Comparator adapters used in the full challenge (each script clones and builds one engine, needs its language toolchain):

```
(cd third_party/meb && for e in cpp_orderbook hroptatyr_clob llc993 cpptrader geseq; do bash additional_references/${e}_adapter/build.sh; done)
```

`llc993` needs cargo.

### Adapters per variant

`make` builds `build/meb_adapter.so` (default variant) and one `build/meb_adapter_<variant>.so` per variant.

| variant | adapter |
|---|---|
| flat_scan | `build/meb_adapter_flat_scan.so` |
| bitmap3 | `build/meb_adapter_bitmap3.so` |
| sorted_vector | `build/meb_adapter_sorted_vector.so` |
| root_range | `build/meb_adapter_root_range.so` |
| rbtree | `build/meb_adapter_rbtree.so` |
| root_eytzinger, root_eytzinger_prefetch, root_tern_global, root_tern_subtree, root_tern_global_branchy, root_stree16 | `build/meb_adapter_<variant>.so` |
| root_range with counters (`-DOB_TOP_STATS`) | `build/meb_adapter_root_range_stats.so` |

`OB_LEVEL_INDEX` is a compile definition set per target (`add_meb_adapter` in `meb/CMakeLists.txt`).
Every other binary (`test`, `compare_*`, `gateway`, `bench_*`) uses the default of `engine/order_book.h`.

### Sample data for compare_*

Gitignored, first 50 MB of the 2019-08-30 NASDAQ ITCH 5.0 day, 4,370,635 messages:

```
mkdir -p testdata
curl -r 0-52428800 -o testdata/itch_sample.gz "https://emi.nasdaq.com/ITCH/Nasdaq%20ITCH/08302019.NASDAQ_ITCH50.gz"
zcat testdata/itch_sample.gz > testdata/itch_sample.bin
```

### Sanitizer build

```
cmake -G Ninja -B build-asan -DCMAKE_BUILD_TYPE=Debug && ninja -C build-asan
```

## Run

Conformance and benchmark, from `third_party/meb`, with an absolute `.so` path:

```
python3 scripts/conformance_check.py $PWD/../../build/meb_adapter.so
./harness --engine $PWD/../../build/meb_adapter.so --scenario normal --mode perf
./harness --engine $PWD/../../build/meb_adapter.so --scenario normal --mode audit
python3 scripts/run_challenge.py --engine $PWD/../../build/meb_adapter.so
```

Head to head against liquibook, from the repo root, arguments `[itch_file] [symbol_count] [cpu]`:

```
ninja -C build compare_book compare_e2e compare_test
./build/compare_test
./build/compare_book testdata/itch_sample.bin 64 2
./build/compare_e2e  testdata/itch_sample.bin 16 2
```

Tests and microbench, from the repo root:

```
ninja -C build test self_trade_test query_test level_index_test top_search_bench
./build/test
./build/self_trade_test
./build/query_test
./build/level_index_test
./build/top_search_bench 2 7
```

| binary | checks |
|---|---|
| `test` | QuantCup correctness harness, 14 tests |
| `self_trade_test` | opt-in self trade hook |
| `query_test` | maker price fills, wide prices, `BestBid`, `BestAsk`, `DepthAt` for every variant |
| `level_index_test` | differential fuzz of every variant against `flat_scan`, `KeyIndex` against `std::set`, every `TopSearch` against `upper_bound`, SIGALRM watchdog per op |
| `compare_test` | both books give identical fills on 8 hand built cases (maker price buy and sell, wide price included) |
| `top_search_bench` | microbench of every `TopSearch` structure, args `[cpu] [rep_count]` |

## Method

| item | detail |
|---|---|
| meb perf | median of 10 fresh process runs per scenario for the full challenge, median of 3 for the screen |
| meb correctness | report stream SHA-256 on every perf run, state audit on the audit run |
| meb pinning | harness pins matcher and drainer threads (recorded: matcher cpu 2, drainer cpu 3) |
| compare_* input | `testdata/itch_sample.bin`, symbols ranked by event count, top N kept |
| compare_* books | both behind one `Adapter` interface, same events in the same order |
| compare_* passes | 3 warmup passes, then alternating passes until at least 10 passes and 2 s of timed work per book |
| compare_* statistic | median, p10, p90 over passes |
| compare_* untimed | book and fill sink reset, fill hash check after every timed pass |
| compare_* build | Release `-O3 -flto`, pinned with `sched_setaffinity` |
| compare_* gate | per symbol rolling hash of fills (price, qty), fill count, share count, identical for both books, mismatch exits 1 |

## Limits

| limit | detail |
|---|---|
| cpu governor | `powersave` for every number, not `performance` |
| screen vs full challenge | variant numbers are 3 run medians, comparator numbers are 10 run medians, no full challenge for the current variants |
| old engine row | challenge row `meb (old engine)` and screen row `baseline` differ (normal 8.98 vs 11.60), not reconciled |
| drift | in the screen, flash-crash ran last and all variants slowed in run 2 and 3 |
| single box | one CPU model, one machine, one seed (23) |
| published figures | Graviton4, theirs, not comparable |
| compare_* sample | ITCH sample is mostly pre market, takers are 0.090% of `compare_book` events and 0.087% of `compare_e2e` events |
| compare_* trades | 2534 fills in `compare_book`, 1090 in `compare_e2e`, results measure add and cancel more than matching |
| compare_* price | measured before the widening, engine domain then was [1, 65534]: 3 adds skipped in `compare_book`, 0 in `compare_e2e` |
| compare_* IOC | engine has no IOC, taker is add then cancel of the leftover, same for both books |
| compare_* X | treated as a full cancel, partial cancel is not modeled |
| compare_* books | symbols whose peak live orders exceed 65535 or whose order count exceeds `kMaxNumOrders - 1` are excluded |
| price domain | ticks [1, 262142], `kMaxPrice` 262143 is the empty ask sentinel |
| gateway price | wire format price is u16, gateway accepts up to 65535 |
| order ids | 2,000,000 per book, bump allocated, never reused until `initialize()` |
| memory per book | 52,194,324 bytes `flat_scan`, 56,455,208 `bitmap3`, 58,485,780 `sorted_vector`, 65,827,008 `root_range`, 56,388,728 `rbtree` plus heap nodes (`sizeof(BasicOrderBook)`) |
| invalid comparators | quantcup upstream and geseq are INVALID in the harness, numbers shown are untrusted |

## Modules

| module | folder | role |
|---|---|---|
| engine | `engine/` | order book, level index variants, top search structures, QuantCup API (`engine.h`) |
| meb | `meb/` | adapter of the engine to the matching-engine-benchmark C ABI, one `.so` per variant |
| compare | `compare/` | head to head harness against liquibook on ITCH |
| harness | `harness/` | QuantCup `score` and `test`, SPSC queue, CPU topology, correctness and microbench binaries |
| sharding | `sharding/` | symbol sharded exchange, 1 pinned worker per shard |
| ingest | `ingest/` | real ITCH 5.0 decoder (`itch_real.h`), modeled wire format (`itch_wire.h`), decode and RX benches |
| gateway | `gateway/` | TCP order entry process, risk checks, WAL staging |
| wal | `wal/` | group commit write ahead log with crash replay |
| include | `include/` | performance counter headers |
| testdata | `testdata/` | ITCH sample (gitignored) |

Data flow of the gateway process and engine internals: [DATAFLOW.md](DATAFLOW.md).
Measured results: [PERFORMANCE.md](PERFORMANCE.md).

[QuantCup]: http://www.quantcup.org/home/spec
[upstream]: https://github.com/ajtulloch/quantcup-orderbook
[meb]: https://github.com/flash1-dev/matching-engine-benchmark
