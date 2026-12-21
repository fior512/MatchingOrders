# QuantCup limit order book, C++

Price time priority matching engine on fixed arrays with a 3 level occupancy bitmap price index.\
Forked from [ajtulloch/quantcup-orderbook](https://github.com/ajtulloch/quantcup-orderbook) and improved

## Result

[matching-engine-benchmark][meb] at commit `424e4e5`, median M msgs/s.

| engine | lang | static | normal | swing-25 | swing-40 | flash-crash | worst |
|---|---|---|---|---|---|---|---|
| this repo | C++ | 31.70 | 32.06 | 31.05 | 31.22 | 30.54 | **30.54** |
| [ajtulloch][upstream] (upstream) | C++ | 14.29 | 12.32 | 2.02 | 1.18 | 0.70 | 0.70 |
| [lcv3][lcv3] | C++ | 19.96 | 16.99 | 16.85 | 17.22 | 17.49 | 16.85 |
| [llc993][llc993] | Rust | 19.51 | 14.94 | 14.24 | 14.73 | 15.48 | 14.24 |
| [cpp_orderbook][cpp_orderbook] | C++ | 14.07 | 13.37 | 13.34 | 13.43 | 13.68 | 13.34 |
| [CppTrader][cpptrader] | C++ | 13.36 | 12.26 | 12.27 | 13.73 | 14.35 | 12.26 |
| this repo + own report ring | C++ | 55.36 | 51.06 | 49.06 | 49.46 | 47.42 | 47.42 |

| hardware | |
|---|---|
| CPU | AMD Ryzen 5 7600X (Zen 4), 6C/12T, max 5.46 GHz, L2 6 MiB, L3 32 MiB |
| RAM | 61 GB |
| OS | Linux 6.18.66-1-lts |
| compiler | g++ 16.2.1, rustc 1.100.0-nightly (llc993) |

| doc | content |
|---|---|
| [PERFORMANCE.md](PERFORMANCE.md) | benchmark methodology, per-message comparison, index variants, sharding, [Liquibook][liquibook] replay |
| [DATAFLOW.md](DATAFLOW.md) | engine internals, gateway, WAL, sharding |
| [ROADMAP.md](ROADMAP.md) | planned work |

## Features vs comparators

`Y` built in, `P` partly built in, `A` added by the benchmark adapter, empty: not available

### Used by the benchmark

| | ours | ajtulloch | llc993 | cpp_orderbook | CppTrader | lcv3 |
|---|:---:|:---:|:---:|:---:|:---:|:---:|
| limit order | Y | Y | Y | Y | Y | Y |
| IOC | Y | A | Y | Y | Y | Y |
| modify (cancel + reinsert) | Y | A | P | A | Y | Y |
| client order id map | Y | A | Y | Y | Y | A |
| reject cancel/modify of a non resting order | Y | A | Y | Y | Y | Y |
| trade at maker price | Y | A | Y | Y | Y | Y |
| execution reports (ack, trade, reject) | Y | P | P | P | P | Y |
| best bid, best ask, depth at price | Y | A | Y | P | Y | Y |

### Beyond the benchmark

| | ours | ajtulloch | llc993 | cpp_orderbook | CppTrader |
|---|:---:|:---:|:---:|:---:|:---:|
| market, FOK, AON | | | P | P | Y |
| iceberg, stop, post-only, GTD | | | P | P | P |
| reduce qty keeping priority | | | Y | | Y |
| market data feed (L1/L2/L3) | | | | | Y |
| book snapshot | P | | Y | P | Y |
| multi symbol | Y | | Y | | Y |
| multi-core | Y | | Y | | |
| gateway, risk, WAL | P | | P | | |
| self trade prevention | P | | | | |

## Build

```bash
make
```

Benchmark harness and comparators (needs Boost, cargo for llc993):

```bash
git clone https://github.com/flash1-dev/matching-engine-benchmark third_party/meb
git -C third_party/meb checkout 424e4e5
make -C third_party/meb
(cd third_party/meb && scripts/build_baselines.sh liquibook quantcup)
(cd third_party/meb && for e in lcv3 llc993 cpp_orderbook cpptrader; do bash additional_references/${e}_adapter/build.sh; done)
make
```

| output | content |
|---|---|
| `build/meb_adapter.so` | default `bitmap3` |
| `build/meb_adapter_<variant>.so` | one per level index variant |
| `build/meb_adapter_transport.so` | own report ring |

Other default variant: `-DOB_LEVEL_INDEX=<variant>`.

## Run

From `third_party/meb`:

```bash
python3 scripts/conformance_check.py $PWD/../../build/meb_adapter.so
python3 scripts/run_challenge.py --engine $PWD/../../build/meb_adapter.so
```

Tests in `build/`: `test`, `query_test`, `self_trade_test`, `level_index_test`, `native_ops_test`, `compare_test`.

## Limits

| limit | detail |
|---|---|
| price | ticks [1, 262142] |
| resting orders | 65,535 per book (`kMaxLiveOrders`), abort beyond; a client id already resting also aborts |
| order ids | native ops: recycled, unbounded per run. Legacy `limit()`: 2,000,000 per book until `initialize()` |
| memory | 80,455,240 bytes per `bitmap3` book + 2 MB client id map with native ops |

[upstream]: https://github.com/ajtulloch/quantcup-orderbook
[meb]: https://github.com/flash1-dev/matching-engine-benchmark
[lcv3]: https://github.com/lc-lukaszczerwinski/public
[llc993]: https://github.com/llc-993/matching-core
[cpp_orderbook]: https://github.com/geseq/cpp-orderbook
[cpptrader]: https://github.com/chronoxor/CppTrader
[liquibook]: https://github.com/enewhuis/liquibook
