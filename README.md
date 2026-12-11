# QuantCup limit order book, C++

Price time priority matching engine on fixed arrays with a 3 level occupancy bitmap price index.
Started from [QuantCup][] via [ajtulloch/quantcup-orderbook][upstream].

## Result

[matching-engine-benchmark][meb] at commit `424e4e5`, conformance check 34/34, VALID on all 5 scenarios.
Full challenge (10 perf + 1 audit per scenario), median M msgs/s, same box and session: AMD Ryzen 5 7600X, governor `powersave`.

| engine | static | normal | swing-25 | swing-40 | flash-crash | worst |
|---|---|---|---|---|---|---|
| this repo (`bitmap3`) | 19.53 | 17.30 | 17.02 | 17.07 | 17.07 | **17.02** |
| llc993 (Rust) | 19.60 | 14.98 | 14.29 | 14.77 | 15.69 | 14.29 |
| cpp_orderbook | 14.11 | 13.38 | 13.34 | 13.45 | 13.70 | 13.34 |
| CppTrader | 13.35 | 12.27 | 12.34 | 12.64 | 13.04 | 12.27 |

Other variants, liquibook head to head, microbenchmarks: [PERFORMANCE.md](PERFORMANCE.md).
Engine internals: [DATAFLOW.md](DATAFLOW.md).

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
| order ids | 2,000,000 per book until `initialize()` |
| memory | 56,455,208 bytes per `bitmap3` book |

[QuantCup]: http://www.quantcup.org/home/spec
[upstream]: https://github.com/ajtulloch/quantcup-orderbook
[meb]: https://github.com/flash1-dev/matching-engine-benchmark
