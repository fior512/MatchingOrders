# QuantCup limit order book, C++

Price time priority matching engine on fixed arrays with a 3 level occupancy bitmap price index.
Started from [QuantCup][] via [ajtulloch/quantcup-orderbook][upstream].

## Result

[matching-engine-benchmark][meb] at commit `424e4e5`, conformance check 34/34, VALID on all 5 scenarios.
Full challenge (10 perf + 1 audit per scenario), median M msgs/s, same box and session: AMD Ryzen 5 7600X, governor `powersave`.

| engine | static | normal | swing-25 | swing-40 | flash-crash | worst |
|---|---|---|---|---|---|---|
| this repo (`bitmap3`) | 31.70 | 32.06 | 31.05 | 31.22 | 30.54 | **30.54** |
| lcv3 | 19.96 | 16.99 | 16.85 | 17.22 | 17.49 | 16.85 |
| llc993 (Rust) | 19.51 | 14.94 | 14.24 | 14.73 | 15.48 | 14.24 |
| cpp_orderbook | 14.07 | 13.37 | 13.34 | 13.43 | 13.68 | 13.34 |
| CppTrader | 13.36 | 12.26 | 12.27 | 13.73 | 14.35 | 12.26 |
| this repo + custom transport (asymmetric, `meb_adapter_transport.so`) | 55.36 | 51.06 | 49.06 | 49.46 | 47.42 | 47.42 |

The custom transport row uses an engine owned report ring, no comparator supplies one.
Build flags, LTO and optional hooks of each engine: [PERFORMANCE.md](PERFORMANCE.md) section (g).
Where the gain comes from and what caps it, measured before the native move: [PERFORMANCE.md](PERFORMANCE.md) section (f).
Other variants, liquibook head to head, microbenchmarks: [PERFORMANCE.md](PERFORMANCE.md).
Engine internals: [DATAFLOW.md](DATAFLOW.md).

## Features vs comparators

Read from the comparator sources and adapters cloned by meb at commit `424e4e5`.
lcv3 source is not cloned, its column comes from its meb adapter only.

### Features used by the benchmark

| | ours | llc993 | cpp_orderbook | CppTrader | lcv3 |
|---|---|---|---|---|---|
| limit order | Y | Y | Y | Y | Y |
| native IOC | Y | Y | Y | Y | Y |
| modify (cancel + reinsert) | Y | Y | N (adapter) | Y | Y |
| native execution reports | Y | partial | Y | partial | Y |
| client order id map in engine | Y | Y | Y | Y | N (adapter) |

### Features beyond the benchmark

| | ours | llc993 | cpp_orderbook | CppTrader |
|---|---|---|---|---|
| market, FOK, AON | N | partial | market, FOK, AON partial | Y |
| iceberg, stop, post-only, GTD | N | partial (not wired in) | post-only partial | iceberg, stop, trailing |
| reduce qty keeping priority | N | Y | N | Y |
| market data feed (L1/L2/L3) | N | N | N | Y |
| book snapshot | N (best bid, best ask, depth at price only) | Y | partial | Y |
| multi symbol in engine | N (via `shard.h`) | Y | N | Y |
| multi-core | Y | Y | N | N |
| gateway, risk, WAL | Y (gateway only) | risk, journal, snapshot | N | N |
| self trade prevention | partial (silent cancel of resting) | N | N | N |

## Roadmap

Phase 1: move what meb times from the adapter into the engine, so the result is engine work 1:1 with the comparators.
Phase 2: optimize the engine and report path.
Phase 3: features outside meb.

| phase | item | why |
|---|---|---|
| 1 done | native IOC (`Tif` in `OB::Order`), residual dropped by the matcher | 15% of meb orders |
| 1 done | native execution reports (ack, fill, cancel, reject) with maker and taker order ids | adapter copies reports, no id in `trader` field |
| 1 done | client order id map in the engine, cancel and modify return accepted or rejected | adapter `order_slots` layer removed |
| 1 done | native modify (cancel + reinsert) | 20% of meb resting orders |
| 2 done | report written as 4 x 16 B stores | +28% to +34% measured |
| 2 done, separate target | engine owned report transport (`engine_get_transport`), `build/meb_adapter_transport.so`, +55% to +65% | harness push is 76% of the window, no comparator supplies one |
| 2 tried, not kept | prefault arena at init, build hardening flags off | inside run spread, [PERFORMANCE.md](PERFORMANCE.md) section (g) |
| 2 done | order id recycling in the arena, doubly linked FIFO | 2M ids per book lifetime cap, +5% |
| 2 | CI runs `query_test`, `level_index_test`, `self_trade_test`, TSan job | correctness of variants and threaded paths |
| 3 | market, FOK, post-only, reduce keeping priority, L2 snapshot, market data feed | parity with CppTrader, not exercised by meb |

## Build

```
make
```

Benchmark harness and comparators (needs Boost, cargo for llc993):

```
git clone https://github.com/flash1-dev/matching-engine-benchmark third_party/meb
git -C third_party/meb checkout 424e4e5
make -C third_party/meb
(cd third_party/meb && scripts/build_baselines.sh liquibook quantcup)
(cd third_party/meb && for e in llc993 cpp_orderbook cpptrader; do bash additional_references/${e}_adapter/build.sh; done)
make
```

`make` builds `build/meb_adapter.so` (default `bitmap3`) and `build/meb_adapter_<variant>.so` per variant.
Other variant as default: `-DOB_LEVEL_INDEX=<variant>`.

## Run

From `third_party/meb`:

```
python3 scripts/conformance_check.py $PWD/../../build/meb_adapter.so
python3 scripts/run_challenge.py --engine $PWD/../../build/meb_adapter.so
```

Tests from the repo root: `test`, `self_trade_test`, `query_test`, `level_index_test`, `compare_test` in `build/`.

## Limits

| limit | detail |
|---|---|
| clock | governor `powersave`, single box, seed 23 |
| price | ticks [1, 262142] |
| order ids | legacy `limit()`: 2,000,000 per book until `initialize()`. Native ops: recycled, unbounded rests per run |
| resting orders | 65,535 per book (`kMaxLiveOrders`), `failLoud` aborts beyond, a client id already resting also aborts |
| memory | 80,455,240 bytes per `bitmap3` book plus 2 MB client id map when native ops are used |

[QuantCup]: http://www.quantcup.org/home/spec
[upstream]: https://github.com/ajtulloch/quantcup-orderbook
[meb]: https://github.com/flash1-dev/matching-engine-benchmark
