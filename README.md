# QuantCup limit order book, C++

Price time priority matching engine on fixed arrays, benchmarked head to head against liquibook on real NASDAQ ITCH data.

Started from the [QuantCup][] problem, upstream is [ajtulloch/quantcup-orderbook][upstream] (`winning-cpp-engine` branch).

## Build

```
make
```

Runs `cmake -G Ninja` and `ninja` into `build/`.
liquibook is resolved in this order: `third_party/liquibook` if present (gitignored), else CMake `FetchContent` of `enewhuis/liquibook` at commit `2427613b32f1667abae68a01df6af9ba8270f8e7` (needs network at configure time).
Manual clone:

```
git clone https://github.com/enewhuis/liquibook third_party/liquibook
git -C third_party/liquibook checkout 2427613b32f1667abae68a01df6af9ba8270f8e7
```

Sample data (gitignored, first 50 MB of the 2019-08-30 NASDAQ ITCH 5.0 day, 4,370,635 messages):

```
mkdir -p testdata
curl -r 0-52428800 -o testdata/itch_sample.gz "https://emi.nasdaq.com/ITCH/Nasdaq%20ITCH/08302019.NASDAQ_ITCH50.gz"
zcat testdata/itch_sample.gz > testdata/itch_sample.bin
```

Run from the repo root:

```
ninja -C build compare_book compare_e2e compare_test test self_trade_test
./build/compare_test
./build/compare_book testdata/itch_sample.bin 64 2
./build/compare_e2e  testdata/itch_sample.bin 16 2
./build/test
./build/self_trade_test
```

Arguments: `[itch_file] [symbol_count] [cpu]`.
`compare_test` checks both books give identical fills on 5 hand built cases.
`test` is the QuantCup correctness harness, `self_trade_test` checks the opt-in self trade hook.
Sanitizer build: `cmake -G Ninja -B build-asan -DCMAKE_BUILD_TYPE=Debug && ninja -C build-asan`.

## Results

Box: AMD Ryzen 5 7600X, pinned to cpu 2.
3 runs per benchmark, table shows the median of the 3 per run medians.
`p10` and `p90` are from the run that holds that median.

`compare_book`: book only, top 64 symbols, 2,802,777 events.

| book | ns/event | run range | p10 | p90 | M events/s |
|---|---|---|---|---|---|
| quantcup | 4.613 | 4.607 to 4.634 | 4.606 | 4.624 | 216.76 |
| liquibook | 45.07 | 44.97 to 45.36 | 44.83 | 45.27 | 22.19 |
| ratio liquibook / quantcup | 9.78 | 9.75 to 9.79 | | | |

`compare_e2e`: raw ITCH bytes to book, top 16 symbols, 4,370,635 messages, 1,247,393 events.

| book | M msg/s | run range | p10 | p90 | M events/s |
|---|---|---|---|---|---|
| quantcup | 75.11 | 74.77 to 75.90 | 74.03 | 75.65 | 21.44 |
| liquibook | 32.14 | 32.01 to 32.25 | 31.55 | 32.39 | 9.17 |
| ratio quantcup / liquibook | 2.34 | 2.34 to 2.35 | | | |

## Method

- Input: `testdata/itch_sample.bin`, symbols ranked by event count, top N kept.
- Both books sit behind one `Adapter` interface and receive the same events in the same order.
- Interleaved passes: 3 warmup passes, then alternating quantcup and liquibook passes until at least 10 passes and 2 s of timed work per book.
- Statistic: median, p10, p90 over passes (154 to 155 passes in `compare_book`, 35 in `compare_e2e`).
- Books and fill sinks are reset outside the timer before every pass.
- Fill hashes are checked after every timed pass, outside the timer.
- Binary is a Release build (`-O3 -flto`), pinned with `sched_setaffinity`.

`compare_book`:

- Events are built once before timing, order ids are dense per symbol indices into preallocated handle arrays.
- Timed region is `apply(adapter, event)` over the 64 prebuilt streams.
- Metric is pass ns divided by event count.

`compare_e2e`:

- Whole file is in memory, timed region walks every length prefixed message.
- Per message: decode (`ingest/itch_real.h`), locate to book routing, ref to order map, book call.
- Ref map is the same open addressing `RefMap` for both books.
- Metric is 4,370,635 divided by pass time, so messages of unselected symbols are paid for too.

Event reconstruction (one `Translator` shared by both binaries):

| ITCH message | event |
|---|---|
| A, F | add |
| D | cancel |
| X | full cancel of the order |
| U | cancel plus add on the same side |
| E, C on a resting order | taker: opposite side IOC order, size is min(executed, remaining), price is the resting price (E) or the C price |
| P and all other types | ignored |

Taker = add, then cancel of the unfilled remainder.

Gate: per symbol rolling hash over each fill (price, qty), plus fill count and share count, must be identical for both books.
Any mismatch exits with code 1.

| benchmark | fills | shares | gate hash (all symbols folded) |
|---|---|---|---|
| `compare_book` | 2534 | 670456 | `0x9ba475243075e4a3` |
| `compare_e2e` | 1090 | 231922 | `0x8e2f54fd0a325bb3` |

## Limits

| limit | detail |
|---|---|
| few trades | taker events are 0.090% of `compare_book` events (2534) and 0.087% of `compare_e2e` events (1090) |
| mostly adds and cancels | sample is mostly premarket, results measure add and cancel, not matching |
| price range | engine price is u16 cents, adds outside [1, 65534] cents (or 0 shares) are skipped: 3 in `compare_book`, 0 in `compare_e2e`, with their dependent events dropped |
| trade price | engine reports the aggressor limit price as trade price, the liquibook adapter uses the same convention, trade price is not independently verified |
| IOC | engine has no IOC, taker is add then cancel of the leftover, same for both books |
| X | treated as a full cancel, partial cancel is not modeled |
| memory | engine book is ~44 MB static, `compare_e2e` runs 16 symbols |
| one box | single CPU model, single core, single file |

## Modules

| module | folder | role |
|---|---|---|
| engine | `engine/` | order book, QuantCup API (`engine.h`) |
| harness | `harness/` | QuantCup `score` and `test`, SPSC queue, CPU topology, `self_trade_test` |
| sharding | `sharding/` | symbol sharded exchange, 1 pinned worker per shard |
| ingest | `ingest/` | real ITCH 5.0 decoder (`itch_real.h`), modeled wire format (`itch_wire.h`), decode and RX benches |
| gateway | `gateway/` | TCP order entry process, risk checks, WAL staging |
| wal | `wal/` | group commit write ahead log with crash replay |
| compare | `compare/` | head to head harness against liquibook |

Data flow of the gateway process: [DATAFLOW.md](DATAFLOW.md).
Engine changes: [PERFORMANCE.md](PERFORMANCE.md).

[QuantCup]: http://www.quantcup.org/home/spec
[upstream]: https://github.com/ajtulloch/quantcup-orderbook
