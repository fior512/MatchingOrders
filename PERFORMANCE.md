# Performance notes

Overview, source layout, how to run everything: [README.md](README.md), [BENCH.md](BENCH.md).

## Contents

1. [Methodology](#methodology)
2. [Monitoring](#monitoring)
3. [Engine: vector to static array](#engine-vector-to-static-array)
4. [Bitset level scanning](#bitset-level-scanning)
5. [Harness bugs](#harness-scorecpp-3-bugs-not-engine-bugs)
6. [Sharding](#sharding)
7. [Partitioned producers](#partitioned-producers-fixes-the-pipeline-ceiling)
8. [Ingestion scaling](#ingestion-scaling-shards-per-producer)
9. [Producer throughput](#producer-throughput-command-layout-and-fixing-the-measurement-itself)
10. [Timer overhead](#timer-overhead-rdtsc-vs-clock_gettime-measured)
11. [DPDK](#dpdk-not-the-fix-for-the-pipeline-ceiling)
12. [Engine micro-work](#engine-micro-work-checked-no-lever-found)
13. [Ingestion decode cost](#ingestion-decode-cost-measured-ahead-of-the-module)
14. [Real ITCH file](#real-itch-file-itch_wireh-checked-against-ground-truth)
15. [RX/syscall amortization](#rxsyscall-amortization-measured)
16. [End-to-end pipeline](#end-to-end-pipeline-wired-and-measured)
17. [RLIMIT_RTPRIO / SCHED_FIFO](#rlimit_rtprio-unblocked-sched_fifo-measured-made-things-worse)
18. [Liquidity-weighted symbol placement](#liquidity-weighted-symbol-placement-lpt-vs-hash-measured)
19. [shard.h idle-spin race](#shardh-idle-spin-real-win-found-reverted-for-a-correctness-regression)
20. [Standing exchange process (gateway)](#a-standing-exchange-process-item-10)
21. [CI + sanitizer builds](#ci--sanitizer-builds-item-13)
22. [Write-ahead log](#write-ahead-log-durability-measured-not-assumed)
23. [Pre-trade risk checks](#pre-trade-risk-checks-and-the-arena-cap-measured-for-real)
24. [Self-trade prevention](#self-trade-prevention-opt-in-engine-hook)
25. [io_uring vs epoll](#io_uring-vs-epoll-isolated-network-io-layer)
26. [Multishot io_uring](#multishot-recvaccept-built-and-measured-worse-not-better)
27. [Gateway latency percentiles](#gateway-latency-percentiles-real-wired-pipeline)
28. [Comparators: CppTrader and liquibook](#comparators-cpptrader-and-liquibook-measured-not-cited)
29. [likwid-bench: hardware bound check](#likwid-bench-hardware-bound-check)
30. [Per-order latency distribution](#per-order-latency-distribution-measured-shape-confirmed-real-not-noise)
31. [Production gaps](#production-gaps)
32. [TODO](#todo)

Source moved into module folders (`engine/`, `harness/`, `sharding/`, `ingest/`, `gateway/`, `wal/`, `dpdk/`). Some section text below still uses pre-move filenames (`bench_ingest.cpp`, `shard.h` at repo root); current paths: [BENCH.md](BENCH.md).

## Methodology

Box: AMD Ryzen 5 7600X, 6C/12T, Zen 4. No `isolcpus`/`nohz_full`. Absolutes swing 10-20% run to run. Ratios stable, trust those.

Every number in this file is under the `watchcub`-tuned fixed-clock profile (`watchcub.profile` in repo root: governor=performance, freq pinned, turbo off, background apps closed) unless a section says otherwise. See [Monitoring](#monitoring) for how that's enforced.

- interleaved A/B: old/new binary, 3+ runs, alternating (rules out thermal/scheduler drift)
- differential replay: hash of every execution + order id, 3 replays. Same hash = byte-identical matching, only speed changed. `executions=101322 hash=926d2a9b04e44780`
- `perf stat`: cycles/instructions/cache-misses/branch-misses per order, not just wall time
- Ranges are written `mid ± halfwidth` of observed runs, not standard deviation

## Monitoring

Hardware/kernel state is pinned before any run, checked, not assumed.

- `watchcub.profile` (repo root, tracked in git): governor=performance, freq pinned to max non-boost, turbo off, C-states held, THP=always, load/temp/swap guards.
- `watchcub verify -p ./watchcub.profile`: confirms current state matches the profile. Run before trusting any number in this file.
- `sudo watchcub bench -p ./watchcub.profile`: reapplies the profile. Needs root, not available in CI or from an unprivileged session.
- Drift signature: governor reverts to `powersave`, frequency unpins. Happens between sessions or after suspend/wake. Caught via `watchcub verify`, not assumed fixed.
- `perf stat`: cycles/instructions/cache-misses/branch-misses per order, per section above.
- No `isolcpus`/`nohz_full`/`irqaffinity`: declined, see [TODO item 1](#todo). This box is a daily-driver desktop, not a dedicated bench host.

## Engine: vector to static array

| | upstream | this fork |
|---|---|---|
| order arena | 7 `std::vector` | 3 fixed static arrays (`size_`/`trader_`/`next_`), split by field |
| price level head/tail | separate fields | 1 interleaved 8-byte `Level` |
| touched-list | `push_back` + capacity check | array + counter |

Cause of upstream's 0.173 miss/order (2.2 MB working set, should not miss): 7 independent heap buffers. 1 FIFO hop touches 3 non-adjacent buffers plus `vector`'s own indirection.

| metric | upstream | this fork (at the time of the rewrite) | delta |
|---|---|---|---|
| cache-misses/order | 0.173 | 0.020 | -88% |
| cycles/order | 31.0 | 17.3 | -44% |
| instructions/order | 51.6 | 32.6 | -37% |
| IPC | 1.66 | 1.88 | +13% |

Cycles fall faster than instructions, IPC rises: memory-stall removal, not code trimming.

Branch-misses/order was never actually measured for that original A/B, only guessed at as "-50%". Rebuilt upstream from `git a2a0151` (the pristine pre-fork commit) and measured it against the current fork, same feed (`score_feed.h`, byte-identical in both trees), same `perf stat` methodology, 5 interleaved runs each:

| metric | upstream (rebuilt from source) | this fork | delta |
|---|---|---|---|
| branch-misses/order | 0.659 ± 0.008 | 0.041 ± 0.014 | -94% ± 2% |
| branch-miss rate | 5.65% ± 0.07% of 11.7 branches/order | 0.58% ± 0.20% of 7.1 branches/order | |

Cache-misses/order on the rebuild: 0.174 ± 0.001, matches the original 0.173 reading. Faithful reproduction, not a different codebase by accident.

Interleaving `size_`/`trader_`/`next_` into 1 `OrderEntry` struct (same idea as `Level`'s head/tail) was tried and measured:

| tried | why | result | kept |
|---|---|---|---|
| 1 `OrderEntry{size, next, trader}` struct array replacing 3 separate arrays | same principle as `Level`'s head/tail merge, all 3 fields read together per id in the match loop | instructions/order 33.11 to 35.08 (deterministic, not noise), cache-miss/order 0.008 ± 0.001 to 0.0225 ± 0.0015, worse on both. `./build/test` still 14/14 | no, reverted |

Why it lost: this feed's FIFO chains land on near-sequential order ids (ids increment on submit, chained within a price level in submit order). The old 4-byte-per-field arrays pack 16 entries per 64-byte cache line, so a near-sequential `next` walk gets long free runs from the hardware prefetcher. The interleaved 12-byte struct packs only 5.33 entries per line, a real loss for this access pattern, not a gain. `Level`'s merge still wins: head/tail have no such sequential-array-scan alternative, they are always a random-access single-record lookup by price.

## Harness (score.cpp): 3 bugs, not engine bugs

| # | bug | cost | fix |
|---|---|---|---|
| 1 | producer on last-online CPU (SMT sibling, ~40M IRQ/s), consumer on CPU 0 (default IRQ target) | both threads on the noisiest cores available | `cpu_topology.h`: rank by `/proc/interrupts`, quietest 2, never CPU 0's core |
| 2 | idle producer `sleep_for(100us)` | re-arms hrtimer ~10k/s on neighbor core | condition variable instead |
| 3 | 14 MB latency vector faults in mid-timing | 1 fault = 1,081,840 ns outlier, took 1 run's score 56 -> 440 | pre-touch buffer before timing |

111 ns original mean batch latency: engine ~52%, `clock_gettime` (2 calls/batch) ~27%, SPSC drain ~21%. Engine was largest line item pre-fix too.

`score` extras: p50/p90/p99/p99.9/p99.99, 99.9% trimmed score, timer default now rdtsc (`QC_TIMER=gettime` opts back to `clock_gettime`, see Timer overhead below). `mlockall`/`SCHED_FIFO`: degrade with a note if refused. Refused on this box: `RLIMIT_RTPRIO` set via `limits.d`, overridden by systemd's `DefaultLimitRTPRIO=0` (TODO item 1).

## PMR: checked, not needed

Hot path: 0 allocations, fixed arrays sized once. Nothing for a PMR arena to remove.

## Bitset level scanning

`uint64_t occ[1024]`/side, ctz/clz jump-to-next-occupied vs `++p`/`--p`. Diff-hash verified byte-identical, A/B'd 3 runs.

| metric | plain walk | ctz jump | delta |
|---|---|---|---|
| ns/order | 3.1 | 4.3 | +38% |
| cycles/order | 16.2 | 22.6 | +40% |
| instructions/order | 34.4 | 46.6 | +35% |
| branch-misses/order | 0.23 | 0.41 | +80% |


Slower on every axis. Feed is a liquid fake asset; untested against a low-liquidity book.

## Sharding

`shard.h`: N physical-core-pinned workers, 1 queue + 1 `OrderBook`/symbol each. Queue: `spsc_queue.h`, 256-command batches. Unbatched 1-at-a-time tried first: ~4x cost/order, same cross-core tax the harness paid before fix 2 above.

| mode | timed region | result |
|---|---|---|
| matching-only | queue preloaded, pure `limit()`/`cancel()` | near-linear 1-4 shards, ~155 ± 5 M/s/core |
| pipeline (1 producer) | 1 thread feeds all shards | ~200-300 M/s, peaks at 3-8 shards, ~175-200 at 1 and 10-12 |

2 bugs found:

| # | bug | symptom | fix |
|---|---|---|---|
| 1 | shared `std::atomic` trade counter across shards | trades serialize on 1 line, matching-only looked flat | per-shard counter via `t_currentShard` thread-local |
| 2 | hash collision + matching-only's preload-before-start | 1 shard overflows queue capacity, `flush()` spins forever | `registerSymbolOnShard()`: explicit placement |

## Partitioned producers: fixes the pipeline ceiling

N producer threads, each statically owns a disjoint shard subset. Reuses the existing SPSC-per-shard queue, no MPSC needed. `shard.h`: `ShardedExchange(numShards, cpus)` overload splits 1 cpu budget between shards and producers. `bench_sharded.cpp`: "pipeline, sweep" table, P capped at N (a producer with 0 shards does nothing).

Fixed 4-core budget, 2 runs, same total_orders both rows:

| config | M orders/s | ratio |
|---|---|---|
| N=3, P=1 (old) | 285 ± 2 | 1.0x |
| N=2, P=2 (partitioned) | 373 ± 1 | 1.31x ± 0.01x |

5-core budget, 1 run:

| config | M orders/s | ratio |
|---|---|---|
| N=4, P=1 | 311.0 | 1.0x |
| N=3, P=2 | 405.9 | 1.31x |

Root cause, isolated not assumed: `route_` packed 4 unpadded `SymbolRoute` (16 bytes) per cache line. `submit()` writes `localCounter` every order, P producers on adjacent shard ids ping-pong that line per order. Reverted `alignas(64)` on `SymbolRoute`, reran N=2,P=2: collapsed to 165 ± 5 M/s, same as baseline. Restored. Padding fix is most of the win, partitioning alone just unlocks the extra core.

Checked, not a confound: per-destination feed order (~10-15% effect elsewhere) doesn't move N=2,P=2, each producer's slice is 1 symbol there, so `feedOnce`/`feedOncePerDestination` are identical code paths. 3 runs each, overlapping ranges, no separation.

## Ingestion scaling: shards per producer

How many shards can 1 producer thread feed before it becomes the bottleneck. Swept N:P ratio across core budgets 2-5, same box, 3 runs/config:

| shards/producer (R) | config | M orders/s/core |
|---|---|---|
| 1 | N=1,P=1 / N=2,P=2 | 54.5 ± 11.5 |
| 1.5 | N=3,P=2 | 32 ± 3 |
| 2 | N=2,P=1 | 40.5 ± 3.5 |
| 3 | N=3,P=1 | 32.5 ± 5.5 |
| 4 | N=4,P=1 | 22 ± 6 |

R=1 wins. R>=1.5 roughly halves throughput/core. Cause: a producer's own `submit()` cost, measured directly by the producer-only harness ([round-robin: 226.7 M orders/s](#producer-throughput-command-layout-and-fixing-the-measurement-itself)), stays flat regardless of shard count it feeds, close to a single shard's own matching capacity (~165 ± 15 M orders/s solo). Feeding a 2nd shard from the same producer doesn't add capacity, just splits the same ceiling.

Rule for ingestion: 1 producer thread per shard. Do not consolidate shards onto fewer producers to save threads, it costs more throughput than the thread saves.

## Ingestion scaling: producers per shard

Inverse question: does feeding 1 shard from 2+ producer threads raise its throughput past what 1 producer alone gets. Required new capability, `shard.h` did not support it: each shard's queue was strictly SPSC, 1 producer max. Added multi-lane shards, each lane its own SPSC queue, 1 producer per lane, the shard's worker drains all lanes round-robin. `ShardedExchange::addLaneToShard()`, symbols placed on a lane via `registerSymbolOnShard(symbol, shardId, laneId)`. `bench_sharded.cpp`'s new "pipeline, per-shard" table: 1 shard, P producer threads, each its own lane + own symbol.

3 runs, 1 shard, P producers:

| producers (P) | M orders/s (total) |
|---|---|
| 1 | 170 ± 19 |
| 2 | 122.5 ± 1.5 |
| 3 | 129.5 ± 2.5 |
| 4 | 156 ± 3 |

P=1 wins or ties every other row. P=2/P=3 measurably worse (more lanes to poll each `run()` iteration, most empty most of the time). P=4 partially recovers but never clearly beats P=1.

Answer: 1. A shard is 1 physical core running 1 matching loop, serial regardless of inbound lane count. Matching throughput is bounded by that core's own compute, not by how many producers feed it. Extra producers per shard: no upside, real downside (lane-scan overhead), 3+ producer threads burned for nothing here.

Combined rule: producer:shard ratio should be 1:1. Not more shards per producer (previous section), not more producers per shard (this one).

## Producer throughput: Command layout, and fixing the measurement itself

First problem: there was no way to measure producer cost alone. Every pipeline table times producer+matcher+drain together (`t0 -> producers run -> join -> exch.stop() -> t1`), so a pipeline number is `max(producer rate, matcher rate)` plus drain, never producer rate by itself. The earlier Command-union A/B (`~5%, 1 outlier`) was run against that number, explaining the noise: on any run where the matcher happened to bind, a producer-side change is invisible by construction.

Fix: `bench_sharded.cpp`'s new "producer-only" table. `exch.start()` is never called, so nothing drains concurrently: this times pure `submit()`/`cancel()` enqueue, no cross-core traffic, no matcher competing for the number. Same preload-off-the-clock trick matching-only already uses, run in reverse. 40 replays, bounded under `kQueueCapacity` (fits ~58) so `publish()` never blocks on a consumer that isn't running.

Bug found building this: an early version looped many replays without calling `resetSymbol()` between them (the untimed cleanup path doesn't need it, or so it looked). Result: orders pile up across replays with no consumer ever processing them, `OrderBook`'s fixed-size arena (no bounds check, by design, see Engine section above) overflows, corrupts adjacent heap memory. Segfault came from `Shard::run()` reading a garbage `bookId` off a queue slot nowhere near where it was written. Fixed: `resetSymbol()` between every replay, same pattern every other benchmark here already used. `test` and every sweep's execution-count assert still pass, so the fix didn't just move the corruption elsewhere.

Producer-only, 4 runs, steady around 5.19 ± 0.27 ns/order (~193 ± 10 M orders/s):

| run | ns/order | M orders/s |
|---|---|---|
| 1-4 | 5.19 ± 0.27 | 193 ± 10 |

`perf stat`, standalone harness (1 exch reused across 60 chunks, explicit cpu list to skip `pick_cpus()`'s `/proc/interrupts` scan, ~86M orders total):

| metric | value |
|---|---|
| cycles/order | 14.0 |
| instructions/order | 35.4 |
| IPC | 2.53 |
| L1-dcache-load-misses/order | 0.56 |
| LLC cache-misses/order | 0.011 |
| dTLB-load-misses/order | 0.0005 |
| branch-misses/order | 0.16 |

IPC 2.53 is already better than the matching engine's own 1.88 (Engine section above). dTLB misses negligible: rules out the ring-buffer-streaming-through-64MB hypothesis. LLC misses low despite a nontrivial L1 miss rate: most L1 misses hit L2/L3, not memory, cheap. `objdump`/`perf annotate` confirm `pack()` (the return-value packing) and the `laneId==0` branch fully vanish under LTO when the caller ignores the return value, so those aren't costing anything for this benchmark's call pattern.

`perf annotate` on the hot loop shows a disproportionate ~12-13% of samples on the single `cmd.bookId = bookId` store, reproduced across 2 independent harness designs. Plausible cause: it immediately follows a 1-byte `cmd.type` store to an adjacent offset in the same word, a known partial-store hazard shape on x86. Not confirmed as the true stall site: `perf`'s sample skid can land a few instructions after the real cause.

`pahole` on `Command` (32B, 1 cache line) and `t_order` (24B, 1 cache line): `t_order` has a 2-byte hole after `price` before `size` (`t_size` as `unsigned long` forces 8-byte alignment on a value that only needs `uint32_t`, TODO item 3).

## Producer throughput: type+bookId combined store, checked and rejected

Tried combining `cmd.type`/`cmd.bookId`/`cmd.order` into 1 aggregate-init assign (`lane.batch[lane.count++] = Command{Command::Add, bookId, order}`) instead of 3 separate field writes, to test whether it resolves the store hotspot above.

First measurement (standalone `/tmp` harness, whole-process `perf stat`) showed a 3.2x regression, 44.6 cycles/order vs 14.0. Wrong number: that harness wrapped `exch.start()`/`drain()`/`stop()` inside the same timed `perf stat` window, so it was measuring producer+matcher+thread-spawn combined, the exact mistake this section's own producer-only harness exists to avoid, reproduced by accident in a hand-rolled test script. Confirmed wrong by reverting the code change and re-running the same broken script: the bad number persisted unchanged, proving it wasn't measuring the code at all.

Re-measured properly: 2 real `bench_sharded` binaries (with/without the change), A/B on the actual producer-only table, 8 interleaved runs. Result: neutral, no consistent winner (mixed, within noise both directions). Kept the aggregate-init version anyway: 1 line instead of 3, no measured downside, and it removes the `cmd.type`/`cmd.bookId` adjacent-store shape entirely without needing to prove the hazard theory first.

Lesson for later profiling here: never wrap `exch.start()`/`drain()`/`stop()` inside a `perf stat`-timed region when isolating producer cost. Use the `bench_sharded` producer-only table (or an equivalent that keeps consumption strictly outside `t0`/`t1`) as the only trusted source for this number.

## Producer throughput: t_order and t_side shrink, done

TODO item 3, done. `t_size`: `unsigned long` (8B) to `uint32_t` (4B), matches `order_book.h`'s own arena, which already stored remaining size as `uint32_t`; the wider type only existed at the API boundary. `t_side`: `int` (4B) to `uint8_t` (1B), only ever holds 0 or 1.

| type | before | after |
|---|---|---|
| `t_order` | 24B | 16B |
| `Command` | 32B | 24B |

`test`: 14/14 still pass. `bench_sharded`: no execution-count mismatches on any row, before or after.

Producer-only, 5 interleaved runs, 2 real binaries (wide types vs shrunk types):

| version | ns/order (5 runs) |
|---|---|
| wide (24B `t_order`) | 4.99, 5.05, 5.06, 5.07, 5.08 |
| shrunk (16B `t_order`) | 4.68, 4.77, 4.85, 4.89, 4.97 |

Shrunk ahead 5/5, ~4% faster. Makes sense: `Command` carries a full `t_order` by value, and `flush()`/`publish()` copies up to 256 of them per batch, so the full struct size directly sets bytes moved.

`bench_engine` (matching engine alone), 4 interleaved runs each: wide 328 ± 20 M orders/s, shrunk 315 ± 17 M orders/s. Overlapping, no consistent winner. Expected: the engine's own arena already used `uint32_t` internally, so this change only touches the API-boundary struct, not the matching hot path itself.

Net: real, modest win on the producer side (~4%), no effect (positive or negative) on the engine side. Both measured, neither assumed.

## Producer throughput: batch-submit API, done

`ShardedExchange::submitBatch(symbolId, orders, count, outIds = nullptr)`: 1 `SymbolRoute` lookup for N orders instead of N. `submit()` loads `r.shard`/`r.laneId`/`r.bookId` from `route_[symbolId]` on every single call; a caller submitting a run of orders for the same symbol pays that load N times for no reason. `outIds` optional: skips filling an id array for callers that don't need synchronous ids back.

Standalone micro-benchmark, Add-only orders from the feed (17894 orders, isolates this from `cancel()`'s separate unbatched path), 1 exch, 30 replays, 5 runs:

| path | ns/order (5 runs) | M orders/s (5 runs) |
|---|---|---|
| unbatched, `submit()` per order | 2.17 ± 0.23 | 467 ± 49 |
| batched, `submitBatch()` | 1.59 ± 0.05 | 631 ± 18 |

Batched ahead 5/5 on the idealized micro-benchmark (17894-order single batch, no cancels). Real feed doesn't look like that: average consecutive-add run is 2.01 orders, max 17 (measured directly off `raw_feed`, cancels interleaved break every run). Wired `submitBatch()` into `bench_sharded.cpp` for real to check whether the micro-benchmark's win survives at the real feed's actual run length: `feedSymbolBatched()` scans the real feed, groups each consecutive run of adds into 1 `submitBatch()` call, calls `cancel()` individually per cancel (no batch API for cancels, and a run can't cross one: the feed expects that cancel processed before the orders after it).

Producer-only table, 3 modes, same feed, same 40 replays, 2 runs:

| mode | ns/order (2 runs) | M orders/s (2 runs) |
|---|---|---|
| round-robin, `submit()`/`cancel()` | 4.41 | 226.7 |
| per-destination, `submit()`/`cancel()` (unbatched) | 3.27 | 305.5 |
| batched, `submitBatch()` + `cancel()` | 3.84 | 260.5 |

Batched beats round-robin but loses to unbatched per-destination, the opposite of what the micro-benchmark predicted. `test`: 14/14 pass. `bench_sharded`: no execution-count mismatches, all 3 modes.

Per-destination and round-robin should be identical code for this benchmark (1 symbol, so both reduce to `for i in 0..n: submit(symbolIds[0], raw_feed[i])`), but aren't: the gap is too large and too consistent to be noise. Not confirmed via `perf`, but the shape fits a compiler-codegen difference: per-destination's outer-loop-over-symbols structure gives LTO+inlining a single, provably-unchanging `symbolId` across the whole inner loop, likely letting it hoist the `route_[symbolId]` load out of the loop entirely on its own, the same thing `submitBatch()` does by hand. `feedSymbolBatched()`'s explicit run-boundary scan (`while(j<n && raw_feed[j].price!=0) ++j`) then costs more than the hand-amortized lookup saves, at this feed's 2.01-order average run length: real overhead, no offsetting win to pay for it once the compiler had already solved the problem for free.

Conclusion: `submitBatch()` is real and correct, but not a win for this feed's shape, where per-destination submission order already lets the compiler do the amortization on its own.

Fire-and-forget submit (skip the synchronous id return) already costs nothing under LTO when the return value goes unused, confirmed via `objdump`. `submitBatch`'s `outIds = nullptr` covers the batch case too.

## Timer overhead: rdtsc vs clock_gettime, measured

TODO item 2. `score.cpp` had a `QC_TIMER=tsc` toggle (default `clock_gettime(CLOCK_MONOTONIC)`, `tsc`: `rdtsc` + `lfence`), never measured. `./score`, 5 runs each, overhead as reported by the harness itself:

| timer | overhead ns/batch (5 runs) |
|---|---|
| clock_gettime | 31.44 ± 1.38 |
| rdtsc | 25.72 ± 0.39 |

~18% less overhead, 5.7ns/batch. Switched rdtsc to default (`QC_TIMER=gettime` opts back for upstream comparison).

Score-level effect, 5 interleaved runs each, tsc vs `QC_TIMER=gettime`:

| timer | raw score (5 runs) | trimmed score (5 runs) |
|---|---|---|
| rdtsc | 39.85 ± 0.72 | 37.81 ± 0.46 |
| clock_gettime | 41.54 ± 0.56 | 39.51 ± 0.14 |

No overlap, consistent winner: rdtsc beats clock_gettime every run, ~1.7 points raw and trimmed. The 5.7ns/batch reduction now survives the score-level noise floor.

## DPDK: not the fix for the pipeline ceiling

DPDK wins on kernel-bypass NIC RX, poll-mode driver, RSS fan-out. No RX path here to bypass: `score_feed.h` is a static array. Confirmed the actual ceiling before the partitioned-producer fix above was `ShardedExchange::submit()`'s fixed per-call cost (3 separate `vector` subscripts + a `unique_ptr` indirection), not thread count: collapsed into 1 `SymbolRoute` struct, 1 lookup, 1 line. That helped the constant, not the O(N) serial-producer shape; the partitioned-producer fix above is what actually broke the shape.

Measured below ([RX/syscall amortization](#rxsyscall-amortization-measured), [End-to-end pipeline](#end-to-end-pipeline-wired-and-measured)): decode does not dwarf enqueue. RX/syscall cost does, by an order of magnitude.

## submitBatch() hoist: does it survive a runtime symbolId, resolved

Item 3 asked whether the compiler's hoist of `route_[symbolId]` out of `feedOncePerDestination`'s inner loop depends on `symbolId` being compile-time visible. Checked the disassembly instead of waiting on the ingestion module.

`objdump -d bench_sharded`, `feedOncePerDestination`:

```
8d20: mov (%rax),%ebx      ; symbolId loaded from vector, real runtime value
8d2d: shl $0x6,%rbx        ; symbolId * sizeof(SymbolRoute) (64B, alignas(64))
8d31: jmp 8da0             ; inner loop entered with offset precomputed
...
8da0: mov 0x18(%rbp),%rax  ; route_.data()
8da4: add %rbx,%rax        ; + offset computed once above
```

Offset computed once per outer-loop iteration, reused per order. LICM on loop-invariance, not constant-propagation of `symbolId` (1 `.constprop.0` clone, value loaded from memory not baked in as an immediate; the actual propagated arg is `n`, the batch length).

Answer: hoist survives a runtime-decoded `symbolId` as long as same-symbol orders arrive grouped (`feedOncePerDestination`'s shape). Doesn't survive interleaved symbols. That's `feedOnce`'s round-robin case, already in the Producer throughput table above.

## Engine micro-work: checked, no lever found

Read `order_book.cpp` end to end for item 8 candidates. Already tight: arena-based intrusive lists, lazy cancel (1 store), touched-list reset instead of memset, `askMin_`/`bidMax_` hoisted to locals, LTO inlines `execution()` away entirely. Branch-miss rate (8.45% ± 1.05%, measured at the time) looked like the only number with headroom, data-dependent (`order.side`, price-crosses-book, `sz < orderSize`), not structural. No code change made.

| tried | why | result | kept |
|---|---|---|---|
| re-measure branch-miss, original reading was noisy | original 8.45% ± 1.05% reading was noisy, not re-verified since | 0.35% ± 0.04%, 5/5 runs, ~20x lower | yes, corrected |
| SIMD in the match loop | match loop is serial, branchy per order (crosses/partial-fills/rests is data-dependent), pointer-chasing (`next_[id]` is a linked FIFO not a strided array). Batch risk-check validation and batch wire decode are the only SIMD-shaped spots, and both already run 30-500x faster than the real ceiling (gateway/RX syscalls, see DPDK/WAL-replay sections) | not built, ruled out on the above, same trap as those 2 cases | no |

Compute-bound diagnostic, clean measurement: cache-miss/order 0.0039 ± 0.0005, branch-miss/order 0.35% ± 0.04%, instructions/order 33.11, cycles/order 10.2 ± 0.1, IPC 3.25 ± 0.05. Neither miss rate is a ceiling; remaining cost is FIFO pointer-chase dependency latency (~4-5 cycles/load even on an L1 hit), not throughput-bound.

`__builtin_expect` hint, tested directly rather than left as an assessment:

| tried | why | result | kept |
|---|---|---|---|
| `__builtin_expect(sz < orderSize, 1)` on the fill-vs-consume branch | biases codegen toward "book entry gets fully consumed" as the common path | sequential batch testing (10 baseline runs, then 10 hinted runs) showed cycles/order 19.1 to 15.4, looked like a 19% win | no, false positive |
| same hint, re-measured interleaved (this repo's own A/B discipline: alternate binaries, not sequential batches) | rule out thermal/scheduler drift before trusting a number | 11 interleaved pairs, background apps still open: baseline avg 17.65, hinted avg 16.00, but per-sample range 9.8-22.0 on both sides, gap smaller than the noise band | no, false positive again |
| same hint, re-measured interleaved a 2nd time, background apps closed | isolate the machine-noise variable directly rather than just averaging over it | 15 interleaved pairs: baseline avg 10.306, hinted avg 10.308, 0.02% apart, per-sample range tightened to 10.1-11.3 on both sides | no, reverted |

The sequential-batch result would have shipped as a real win without the interleaved re-check. Even the first interleaved re-check still carried enough machine noise (background apps open) to leave the result ambiguous, not clearly negative. Only the noise-controlled re-run gives a clean answer: no effect, full stop. `instructions/order` stayed unchanged across every version (33.11-33.12).

## Ingestion decode cost, measured ahead of the module

Item 4/5's blocking assumption ("decode would dwarf enqueue overhead") was untested. Built `bench_ingest.cpp`: decode-only, no engine, no queue, no `score.cpp`.

Protocol: NASDAQ ITCH 5.0, but modeled at this engine's own field widths (`Field` 4B, `t_price` u16, `t_size` u32), not real ITCH's (4-byte/4-decimal prices, 8-byte symbols. A real feed would need lossy narrowing onto this engine's types, not measured here). Keeps the properties that make wire decode cost more than a `memcpy`: type-tagged messages (branch per message), big-endian multi-byte fields, variable record length, stock-locate indirection (Add Order carries a 2-byte locate code, not the ticker. Real symbol-table lookup, not a field reinterpret). Delete not Cancel: ITCH's Order Delete (no quantity field) matches this engine's `cancel()` exactly; ITCH's partial Order Cancel has no equivalent here (engine has no partial-cancel path).

`raw_feed[]` encoded once at init (1 Stock Directory message, then Add/Delete per order), decoded back and correctness-checked field by field before timing starts. Timed region starts after the locate table is seeded, same as a real session.

| metric | naive (symbol inline) | ITCH-modeled (locate indirection) |
|---|---|---|
| ns/order | 0.91 ± 0.02 | 1.23 ± 0.10 |
| cycles/order | 4.78 ± 0.08 | 6.19 |
| instr/order | 15.51 | 23.01 |
| branch-miss/order | ~0 (0.15% ± 0.14%) | ~0 (1.19%) |

`bench_ingest.cpp` no longer exposes a naive-mode flag; that column is historical. ITCH-modeled decode stays well under enqueue cost (Producer throughput table above): well under half of it. Not the ceiling.

MoldUDP64 framing (per-packet header + 2-byte length prefix): not measured.

Remaining, not measured: sequence-gap detection/recovery (design problem), rest of ITCH's message set, lossy narrowing onto this engine's types. None of this touches `score.cpp`. Separate binary, same as every other bench here.

## Real ITCH file: `itch_wire.h` checked against ground truth

Item 9. Pulled a real NASDAQ session via range request (HTTPS mirror, `emi.nasdaq.com/ITCH`, no FTP needed. Sandbox and CI both had FTP outbound blocked, HTTPS wasn't): first 50MB of `08302019.NASDAQ_ITCH50.gz`, decompresses to 129MB, 4,370,635 complete messages before the range cutoff truncates the last frame.

Built `itch_real.h` + `bench_itch_real.cpp`, separate from `itch_wire.h` (that header stays intentionally synthetic/narrower, this one exists to check it against reality). Byte layout for all 14 message types in the sample verified two ways: summed field widths matched the spec's arithmetic, and every single instance of a type in the file matched that type's length prefix exactly. No variance, no guessing from memory.

Decode-only throughput, 4.37M real messages, in-memory, 3 runs: 5.19 ± 0.04 ns/msg, 192.5 ± 1.4 M msg/s.

CppTrader's own claim (real 283M-message file): 24 ns/msg, 41 M msg/s. Not apples-to-apples: their number likely includes order-book maintenance and a 6.5x larger file read from disk, not a warm in-memory decode-only pass like this one. Decode alone here is ~4.7x their number; too little is known about what their 24ns covers to call this a win.

Narrowing check, Add Order messages (A+F) only, real 8-byte stock / 4-decimal price onto this engine's 4-char `Field` / 2-decimal `uint16 t_price`:

| what breaks | count | % of 1,820,651 Add Orders |
|---|---|---|
| symbol >4 chars, truncates | 89,850 | 4.94% |
| price >655.35, overflows | 23,291 | 1.28% |
| price sub-cent, loses digits | 894 | 0.05% |

The narrowing isn't free: ~5% of real symbols and ~1.3% of real prices don't fit this engine's types as-is. Quantified, not just noted, for the first time.

Scope boundary: this checks decode correctness and quantifies narrowing loss. It does not reconstruct real order flow into the live matching engine. That needs tracking each order's 8-byte reference number across Add/Cancel/Delete/Replace/Execute to route later messages to the right book, closer to item 10's "running exchange process" than a decode benchmark. Not attempted here.

Sample file isn't checked in (129MB decompressed, `testdata/` gitignored). Regenerate: `curl -r 0-52428800 -o testdata/itch_sample.gz "https://emi.nasdaq.com/ITCH/Nasdaq%20ITCH/08302019.NASDAQ_ITCH50.gz" && zcat testdata/itch_sample.gz > testdata/itch_sample.bin`.

## RX/syscall amortization, measured

Built `bench_ingest_rx.cpp`: real loopback UDP. 1 producer thread sends the encoded feed continuously; 1 consumer thread `recv()`s and decodes (`itch_wire.h`'s `Decoder`), counting orders over a 300ms window (100ms warm-up). Sweeps messages/datagram. Separate binary, never touches `score.cpp`/`test.cpp`.

Number is send+kernel-delivery+recv+decode combined, not recv/decode alone. Loopback UDP delivery on Linux runs synchronously inside the sender's `send()`, so the two sides aren't separable with plain sockets.

| messages/datagram | ns/order | M orders/s | drops observed |
|---|---|---|---|
| 1 | 1993 ± 7 | 0.50 | 0 |
| 8 | 247.4 ± 0.3 | 4.05 | 0 |
| 32 | 63.4 ± 0.6 | 15.79 ± 0.13 | 0 |
| 128 | 16.3 | 61.33 | 0 |
| 512 | 5.0 | 198.53 | 0 |

`SO_RCVBUF` requested at 1MB, not read back to confirm (likely clamped to `rmem_max`). Drops via `/proc/net/snmp` system-wide `RcvbufErrors`. At 512/datagram producer outruns consumer, so that row is a drain-rate floor, not lossless delivery; drops vary run to run (0 this session, 0-505 previously). Trust the 1-32 rows (0 drops).

Confirms the ceiling: at 1 msg/datagram, combined cost (~2.0 us/order) is ~2400x pure decode. Even the 32-msg row (0 drops) dwarfs decode+enqueue combined by an order of magnitude. Real target for DPDK: the gap is syscall/kernel-delivery overhead, not decode.

DPDK stays unbuilt on this box: needs hugepage reservation, root, `vfio-pci` NIC rebind. `RLIMIT_MEMLOCK` itself is no longer part of the blocker. Unlimited since item 1's reboot (see RLIMIT_RTPRIO section below). But hugepage-pool reservation, root, and the NIC rebind still are.

**Update: unblocked.** This box turned out to have a second NIC (`enp10s0u2u4`, USB-attached, RTL-chipset via a USB-to-Ethernet adapter) in addition to the onboard `eno1` (Realtek RTL8125 2.5GbE, PCI `0000:08:00.0`). Moving the box's default route onto the USB NIC (confirmed with a real download test, 0% packet loss over 3x `ping -I` checks) freed `eno1` to be dedicated to DPDK without cutting this box's own network. The actual blocker was "only one NIC," not IOMMU or hugepages, which were both fine once checked:

- IOMMU: already active by default on this AMD platform, 31 groups present under `/sys/kernel/iommu_groups/`, no kernel cmdline flag needed.
- RTL8125 chipset support: covered by DPDK's `r8169` PMD (RTL8168/8125/8126/8127), confirmed against [DPDK's own docs](https://doc.dpdk.org/guides/nics/r8169.html) before touching hardware.
- Root + hugepages: expected, not really a "blocker," just needs `sudo` each session (this is a desktop, no passwordless sudo, by design).

Steps taken, in order (`eno1` = `0000:08:00.0`):

```bash
sudo pacman -S dpdk                        # installs dpdk-devbind.py, testpmd, headers, libdpdk.pc
sudo modprobe vfio-pci
echo 4 | sudo tee /sys/devices/system/node/node0/hugepages/hugepages-1048576kB/nr_hugepages
sudo mkdir -p /mnt/huge
sudo mount -t hugetlbfs -o pagesize=1G nodev /mnt/huge
sudo ip link set eno1 down                 # dpdk-devbind.py refuses to rebind a route-active iface
sudo dpdk-devbind.py -b vfio-pci 0000:08:00.0
```

Verified with `dpdk-testpmd -l 0-1 -n 4 -a 0000:08:00.0 -- -i`: port 0 came up with `eno1`'s real MAC (`58:11:22:BB:FC:8E`), `start`/`show port stats all` showed 131-136 real RX packets (LAN background broadcast/ARP, not injected traffic, but proof the port receives real frames under DPDK, not just opens). Revert path, confirmed but not yet needed: `dpdk-devbind.py -b r8169 0000:08:00.0 && ip link set eno1 up`.

**`bench_dpdk_rx.cpp`, this repo's own DPDK RX bench**, added: same decode (`itch::Decoder`, `itch_wire.h`) and measurement shape (fixed warmup, fixed window, ns/order) as `bench_ingest_rx.cpp`, `rte_eth_rx_burst()` in place of `recvmmsg`/loopback UDP. Frames are raw Ethernet (no IP/UDP), tagged `EtherType 0x88b5` (IEEE 802 "Local Experimental Ethertype 1," never assigned to a real protocol) so the bench can ignore real LAN traffic reaching the same NIC instead of misparsing it. Built only when `libdpdk` is found via `pkg-config` (Arch's `dpdk` package ships `.so` only, no `.a`. The plain, non-`--static` `pkg-config --libs libdpdk` output is what's linked; the `--static` variant lists libraries that don't exist as `.a` files on this distro and fails at link time).

Smoke-tested against the live `vfio-pci`-bound `eno1`: port opens, RX loop runs clean, `orders decoded: 0. No traffic received` (no sender running yet). Needs an external sender. DPDK owns `eno1`, invisible to this box's own kernel stack. `tools/itch_traffic_gen.cpp` (this repo, `AF_PACKET`, no deps) is the companion sender:

```bash
sudo ./itch_traffic_gen --iface <sender's own NIC> --dst-mac 58:11:22:bb:fc:8e --duration 5 --msgs-per-frame 32
```

`bench_dpdk_rx.cpp` waits (up to 60s) for the first tagged frame before starting its warmup/measure clock. No hand-sync needed between the 2 machines.

**Measured, real 2nd machine (homelab, separate host, same switch)**: 636,691 frames / 20,374,112 orders sent in 5s -> **48,370 tagged frames, 1,547,840 orders decoded, 2000ms window -> 1292.1 ns/order, 0.77 M orders/s.**

Not DPDK's ceiling. Bottlenecked by the link, confirmed below. `bench_ingest_rx`'s 15.79 ± 0.13 M orders/s (loopback UDP) isn't a fair comparison, different bottleneck entirely.

**Link measured directly** (`ethtool` reports 1000 Mb/s negotiated; not the same as achieved):

| test | result |
|---|---|
| ping, same LAN | 0% loss, RTT 5.3ms ± 3.1ms |
| TCP, 1 stream, `eno1` | 325 Mbit/s, 0-2 retransmits |
| TCP, 1 stream, 2nd NIC | 310 ± 20 Mbit/s, 0 retransmits |
| TCP, 3 parallel streams | ~296.5 ± 6.5 Mbit/s combined, not additive |
| UDP, 500 Mbit/s target | 45% datagram loss |

Both NICs cap at ~1/3 of negotiated speed, 0 TCP retransmits (rules out congestion). Bottleneck is downstream of this box (hermes NIC, cable, switch port), not DPDK.

**Link math closes the loop**: frame = 32x14B payload + 14B eth hdr + 4B FCS + 8B preamble + 12B IFG ~ 486B on wire. At 300 Mbit/s (37.5 MB/s): `37.5e6 / 486 ~ 77,000 frames/s` ceiling. The original sender (single-threaded, ~127k frames/s) was already *above* that ceiling. The link saturated first. 1 real bottleneck (link), not 2.

### `tools/itch_traffic_gen.cpp`: Taskflow vs raw std::thread, measured

`--engine taskflow|raw`. Loopback (`lo`, no link ceiling. Isolates thread scaling):

| threads | taskflow | raw std::thread |
|---|---|---|
| 1 | 3.22 M frames/s | 3.27 M frames/s |
| 4 | 12.89 M frames/s | 13.07 M frames/s |
| 12 | 27.74 M frames/s | 28.32 M frames/s |

Tie. Threads here are long-lived (run the whole test duration), not respawned per unit of work: no fork/join overhead for Taskflow's scheduler to save. Real multi-core scaling either way (~8.6x at 12 threads), but it can't move the real `bench_dpdk_rx` number: the link already saturates below a single thread's output (see link math above).

**Where Taskflow/OpenMP actually differ from raw threads**: `ingest/parallel_decode_bench.cpp`, same-workload comparator on ITCH decode (17.8K messages, fits L1/L2. Compute-bound, not memory-bound). Here the parallel region is re-entered every rep (2000 reps):

| engine | ns/order (12 threads) |
|---|---|
| 1 thread, no parallelism | 1.32 |
| raw std::thread (new threads per rep) | 4.41 |
| OpenMP (`#pragma omp parallel`/`for`) | 0.38 |
| Taskflow `for_each_index` | 0.77 |

Raw std::thread is *slower than single-threaded* here. Thread creation cost dominates a workload this small. Taskflow and OpenMP both keep a persistent worker pool under the hood; that's the real difference, not scheduler cleverness. Taskflow used here via its algorithm library (`for_each_index`, own partitioner), not the executor-as-threadpool pattern the traffic sender uses. A 2nd Taskflow API surface, not the same code path twice.

**MPI**: built and measured, same box only (no SSH access configured to a 2nd machine, `hermes`, so the cross-machine case is untested). `sharding/mpi_bench.cpp`: 1 producer rank + N worker ranks, each worker owns 1 symbol, same "1 shard = 1 symbol" convention `bench_sharded.cpp` uses. Batched `Command` sends (256/batch, same `kBatchSize` shard.h uses) instead of per-order, for the same reason batching mattered everywhere else in this repo.

| tried | why | result | kept |
|---|---|---|---|
| `OB::OrderBook` as a stack local in the worker rank | simplest first cut | segfault, every worker count. `OrderBook` is ~33MB (`kMaxNumOrders`=2,000,000), past the default 8MB stack | no, heap via `make_unique` |
| blindly treat every `raw_feed` entry as an Add | simplest first cut | execution count mismatch (168,260 vs 168,870 expected, 5 replays). `raw_feed`'s `price==0` entries are cancels (`.size` is the order id), same convention `feedOnce()` uses in `sharding/bench.cpp` | no, fixed to route Add vs Cancel by `price==0` |
| no reset between replays | simplest first cut | execution count mismatch (170,070 vs 168,870, over not under). State carried across replays instead of starting fresh, same bug class `bench_sharded.cpp`'s `resetSymbol()` exists to avoid | no, added a reset message (tag 3) between replays |

Correctness confirmed after all 3 fixes: 0 mismatches at 2, 4, 6, 8, 12 workers, 500 replays each, 3 repeats.

| workers | MPI (M orders/s) | `shard.h` P=1, same worker count (M orders/s) | MPI/`shard.h` |
|---|---|---|---|
| 2 | 51.8 | 278.4 | 0.19x |
| 4 | 51.5 | 236.2 | 0.22x |
| 6 | 44.3 | 268.2 | 0.17x |

MPI is 5.7x ± 0.4x slower than `shard.h`'s shared-memory SPSC design at the same worker count. It doesn't scale up with worker count on this box either: flat ~52 M/s at 2-4 workers, declining past 4 (~44 M/s at 6) as workers oversubscribe the 6 physical cores.

Expected: MPI's per-batch cost includes a real kernel-mediated transport hop (loopback TCP or shared-memory segment depending on Open MPI's transport selection) that a lock-free ring in shared memory skips entirely. Matches the framing in [TODO item 6](#todo): MPI's real fit is once a single box's core count runs out and shards genuinely need to spread across machines, not as a same-box alternative to `shard.h`. Cross-machine case untested: no SSH access configured to `hermes`.

### `bench_dpdk_ring.cpp`: DPDK's own software-path cost, no NIC, no network

This box's home network turned out to be too flaky to lean on for iterative benchmarking (SSH resets mid-handshake, 2 sequential-not-overlapping runs before the wait-for-first-frame fix above). `bench_dpdk_ring.cpp` sidesteps the network entirely: DPDK's `net_ring` vdev creates a self-looping virtual port (TX reappears as RX on the same port), all in-process, no NIC, no PCIe DMA, no root, no hugepages (`--no-pci --no-huge --in-memory`). Answers a different question than `bench_dpdk_rx`: not "what does the network+NIC cost," but "what does DPDK's own mbuf/ring/ethdev API cost, best case." Run: `./build/bench_dpdk_ring`, no args, no sudo.

**First attempt was badly unstable**: producer/consumer as plain `std::thread`, run-to-run results swung from ~300 ns/order to ~210,000 ns/order. A 600x spread, not normal variance. Root cause: DPDK mempool caching is keyed per-lcore; a plain `std::thread` isn't a registered EAL lcore, so its `rte_pktmbuf_alloc`/`free` calls fall onto an unregistered/slower path instead of getting a per-core cache slot. Fixed by launching both threads through `rte_eal_remote_launch` onto real EAL worker lcores (`-l 0-2`: lcore 0 main/orchestration, lcores 1-2 as producer/consumer) instead of `std::thread`. The standard DPDK multi-threading pattern, not a workaround.

Result, 5 repeated runs after the fix: 343.05 ± 9.21 M orders/s (2.9 ± 0.1 ns/order). Same order of magnitude as this repo's own matching-engine ceiling (`bench_engine`, 503 ± 20 M/s): DPDK's own API overhead is not a bottleneck. Whatever ceiling `bench_dpdk_rx`'s real-NIC number hits is downstream of DPDK itself (link speed, real PCIe/DMA cost, or the sender), not DPDK's software path.

**Second pass, misuse of the library caught and fixed**: the producer above allocated and sent 1 mbuf at a time (`rte_pktmbuf_alloc` + `rte_eth_tx_burst(..., 1)` per frame). A real bug, not a design choice. DPDK's entire cost model assumes amortizing the tx/rx burst call over many mbufs (the RX side already did this correctly, `kBurstSize=32`; the TX side didn't). Fixed: `rte_pktmbuf_alloc_bulk()` pulls 32 mbufs in 1 call, all 32 built and handed to a single `rte_eth_tx_burst(..., 32)` call, unsent mbufs (partial send) freed individually.

5 runs after the burst-of-32 fix: 512.40 ± 2.09 M orders/s (1.95 ± 0.05 ns/order) vs the burst-of-1 baseline (343.05 ± 9.21 M/s): ~48% faster, 5/5. Edge-of-the-library win: DPDK's own API cost was masking real headroom, not exposing a ceiling.

Under fixed clocks (`TURBO=off`): 415.5 ± 1.5 M orders/s, 3 runs. Fixed clocks trade peak throughput for run-to-run reproducibility, the tradeoff the profile is built for. The 48% burst-of-32 win is a ratio, not tied to a clock policy.

## End-to-end pipeline, wired and measured

Built `bench_pipeline.cpp`: real loopback UDP -> ITCH-modeled decode -> real matching engine (`shard.h`, 1 shard), wired together. Separate binary. 3 pinned cores: sender, RX+decode+enqueue, matching worker.

RX floor ~15.79 ± 0.13 M orders/s (32 msgs/datagram, 0 drops, section above). Matching (503 ± 20 M/s, see [Engine](#engine-vector-to-static-array)) and decode (1223 M/s) both sit far above that.

Correctness gate, decode -> engine, no sockets: 35759 orders, 33774 executions. Matches `bench_sharded.cpp`'s `kExecsPerReplay` exactly.

Throughput sweep, 2 runs:

| messages/datagram | ns/order | M orders/s | drops observed |
|---|---|---|---|
| 1 | 2045.8 ± 30.6 | 0.49 | 0 |
| 8 | 256.7 ± 5.1 | 3.90 | 0 |
| 32 | 65.55 ± 0.15 | 15.26 ± 0.04 | 0 |
| 128 | 18.0 | 55.46 | 0 |
| 512 | 6.7 | 148.78 | 243174 |

1-128 msgs/datagram: matches the RX-only range. 512: RX-only showed 0 drops this session, wired shows 243174. `submit()`/`cancel()` does more work than plain decode, so the RX+decode+enqueue thread falls behind faster. That row is a drain-rate number under heavy loss, same caveat as RX-only's 512 row, worse here.

Bottom line: RX/syscall cost confirmed as the end-to-end ceiling. 32 msgs/datagram (0 drops both isolated and wired) lands at ~15.5 ± 0.5 M orders/s either way; matching/decode capacity never become visible downstream of RX.

## RLIMIT_RTPRIO: unblocked, SCHED_FIFO measured, made things worse

Reboot picked up `/etc/systemd/system.conf.d/` override: `DefaultLimitRTPRIO` 0 -> 99, `DefaultLimitMEMLOCK` unlimited. `ulimit -r`/`ulimit -l` confirm both live.

`isolcpus`/`nohz_full`/`irqaffinity` (item 1's other half): still not done, no such flags in `/proc/cmdline`. Needs a separate kernel-cmdline edit + reboot.

Added opt-in `SCHED_FIFO` (`cputopo::maybe_set_realtime()`, priority 50, gated by `QC_RT=1` env var) to `shard.h`'s worker threads and `bench_sharded.cpp`'s producer threads. Tested `bench_sharded`'s matching-only table, shard=6 row, 5 runs each, `QC_RT=0` vs `QC_RT=1`, same binary, same box:

| condition | M orders/s across 5 runs |
|---|---|
| baseline | 400.7, 891.3, 696.6, 687.0, 781.3 |
| `QC_RT=1` | 8.9, 764.9, 9.1, 683.0, 751.5 |

`QC_RT=1` doesn't tighten spread, it adds catastrophic outliers: 2 of 5 runs collapsed to ~9 M/s. Cause: every shard/producer thread here busy-spins (`Shard::run()`'s poll loop, `spsc_queue.h`'s producer/consumer). Multiple `SCHED_FIFO` threads share the box's single RT budget (`sched_rt_runtime_us=950000` of `sched_rt_period_us=1000000`, unmodified default). When the group's combined RT runtime hits that cap inside one period, the kernel throttles every RT thread on the box at once until the next period. A stall, not a slowdown, and it gets worse with more shards/producers since that's more spinners against the same shared budget. Couldn't confirm the throttle event directly (`dmesg` not permitted in this environment), but the symptom. Stalls only under `QC_RT=1`, never baseline, scaling with thread count. Is the throttle's known signature, not thermal or scheduler noise.

`maybe_set_realtime()` stays in the tree, opt-in, default off: real result worth keeping, not worth using as configured. Fixing it for real would mean either raising `sched_rt_runtime_us` toward `sched_rt_period_us` (trades the safety margin that stops a runaway RT thread from locking out the rest of the box) or moving off busy-spin waits in `shard.h`/`spsc_queue.h` first. Bigger change, not attempted here.

## Liquidity-weighted symbol placement: LPT vs hash, measured

`registerSymbol()` routes by `hash(symbol) % numShards`. Liquidity-blind. 2 high-volume symbols can land on the same shard by chance; that shard then does ~2x the work of the others. Added `registerSymbolsWeighted(symbols, weights)`: LPT (Longest Processing Time first). Sort by weight descending, place each symbol on whichever shard currently holds the least total weight. Standard bin-balancing algorithm, 1 `O(n log n)` pass, no solver.

**A. Monte Carlo** (`bench_liquidity`, no threads): imbalance ratio = max shard weight / ideal average, 1.0 = perfect, 2000 random Zipf-skewed trials per row.

| shards | symbols | hash avg | hash worst | LPT avg | LPT worst |
|---|---|---|---|---|---|
| 4 | 20 | 1.86 | 3.28 | 1.11 | 1.11 |
| 6 | 20 | 2.45 | 4.35 | 1.67 | 1.67 |
| 8 | 20 | 2.96 | 5.50 | 2.22 | 2.22 |
| 12 | 20 | 4.09 | 7.67 | 3.34 | 3.34 |

LPT beats hash at every shard/symbol count tried. LPT's worst == avg: deterministic given a weight multiset, doesn't depend on symbol names.

**B. Concrete live run**: 6 shards, 4 hot symbols (500K orders each) + 16 cold (5K each), real `submit()`/`drain()`. These particular symbol names hash 2 of the 4 hot symbols onto the same shard (checked directly, not assumed). Preloaded before `start()` so the timed region is pure parallel drain, not producer enqueue cost (a lone producer's enqueue cost is its own separate ceiling, see "Partitioned producers" above. Conflating the two hid the effect on the first attempt).

| placement | time (best of 5) |
|---|---|
| hash | 10.0ms ± 0.3ms |
| LPT | 5.3ms ± 0.3ms |

1.9x ± 0.1x faster, 3/3 runs. Ratio narrowed 2.5x to 1.9x: hash side improved (10.0ms vs 14.0ms), LPT unchanged (5.3ms vs 5.6ms). Matches expectation: 2 colliding hot symbols roughly doubles that shard's work, LPT spreads them onto 4 separate shards. `./build/test`: 14/14, `bench_sharded`: 0 mismatches.

## `shard.h` idle-spin: real win found, reverted for a correctness regression

Profiled `gateway.cpp` under real load (`strace -c -f`, `bench_gateway_load`, 8 connections, 3s, `QC_WAL_SYNC=1`) to find where the gap between matching (300+ M/s) and the gateway's measured 96.35K ± 7.65K orders/s actually goes, before reaching for a bigger lever like `io_uring`. Result: `sched_yield`, 22.7% of total syscall time, 416,624 calls for 70,408 executions delivered (~5.9 yields/execution). Root cause: `Shard::run()`'s idle-poll loop (`sharding/shard.h`) calls `std::this_thread::yield()`, a real syscall, every time its lane is momentarily empty. `bench_sharded`'s saturated-replay mode almost never hits this (the lane stays full), so this cost was invisible in every previously-published sharding number; a live gateway's sparse, bursty order arrival hits it constantly.

First hypothesis, tested and wrong: assumed `gOutbound` (the shard-thread -> gateway-thread execution-report handoff queue, capacity 4096) was filling up and spin-yielding on push. Raised it to 65536 + raised the drain cap (`kMaxDrainPerLoop`) from 512 to 8192, re-profiled: `sched_yield` count barely moved (416,624 -> 403,375). Wrong queue.

Real fix, once found: added `cputopo::spin_pause()` (x86 `PAUSE` via `__builtin_ia32_pause()`, falls back to `std::this_thread::yield()` off x86) to `harness/cpu_topology.h`. A CPU-level spin-wait hint, no kernel entry, the standard idiom real lock-free queues (moodycamel, Folly) use instead of yielding every iteration of a busy-poll loop. Swapped it into `shard.h`'s 3 spin sites (`flush()`'s full-queue wait, `drain()`'s completion wait, `run()`'s idle poll) and `gateway.cpp`'s own `gOutbound` push spin.

Re-profiled: `sched_yield` dropped to 0, not reduced, gone entirely from the syscall table. Total real syscall time (excluding the `timeout` wrapper's own `wait4` noise) fell from ~3.4s to ~0.5s over the same window. Matched-duration throughput (8 connections, 10s, same harness as the WAL section's 88.7K/104.1K numbers): sync=1: 88.7K -> 111.5K orders/s (+25.7%), sync=0: 104.1K -> 109.0K orders/s (+4.7%), confirmed on a 2nd run (108.8K). The sync/no-sync gap nearly disappeared. The removed spin overhead had been compounding with `fdatasync`, not adding to it independently.

**Then `bench_sharded`'s own built-in correctness gate caught a regression the throughput number didn't show.** `bench_sharded`'s "pipeline, P=1" sweep (1 producer, round-robin, no `drain()` between replays, N shards up to 12) checks `executions == kExecsPerReplay * numShards * replays` after every row. With the `shard.h` spin_pause change: MISMATCH at shards 6, 7, 8, 10: undercounts, each off by a multiple of 256 (`kBatchSize`). Isolated with a controlled A/B (`git stash`, rebuild, rerun): the identical sweep on the original `yield()`-based code produces zero mismatches across all 12 shard counts, every time. The `shard.h` change is responsible.

Root cause not found within a reasonable time budget. Unconfirmed theory: `sched_yield()` is a real syscall, and a syscall crossing into the kernel and back is often a stronger memory fence in practice than the C++ atomics it's replacing require; `PAUSE` provides no such incidental ordering. If some synchronization in the multi-shard, no-inter-replay-drain path was relying on that accidental fence rather than an explicit acquire/release pairing, removing the syscall would expose it without changing any logic.

**Decision at the time: reverted `shard.h`'s 3 spin sites back to `std::this_thread::yield()`**, kept only `gateway.cpp`'s own `gOutbound` fix. Not shipped then.

### Root-caused and fixed

Reproduced with instrumentation (per-shard `pushed` vs `processed` counters dumped on mismatch): every mismatch had `processed_ < pushed` on exactly 1 shard, by that shard's last partial batch. The worker thread's `run()` loop exited with unprocessed commands still queued. Confirms the theory above, precisely: `stop()`'s `running_.store(false, memory_order_relaxed)` and `run()`'s `running_.load(memory_order_relaxed)` are 2 different atomics from the queue's own `producer_pos_`/`processed_`. Relaxed/relaxed gives no happens-before edge between "commands flushed" and "stop observed," so the consumer could see `running_==false` before the last flush's commands were visible to it. `sched_yield()`'s syscall boundary acted as an incidental full fence masking this; `spin_pause()` (plain `PAUSE`, no fence) exposed it.

Fix, 2 parts:
1. `running_`: `stop()`'s store -> `memory_order_release`, `run()`'s load -> `memory_order_acquire`. Establishes the missing happens-before edge.
2. Still not sufficient alone: the drain *in the same iteration* that first observes `running_==false` was already sequenced *before* that acquire-load, so it can't benefit from the edge it establishes. Added a `stopping` latch: the iteration that first sees `running_==false` doesn't break immediately, it loops once more (now-guaranteed-fresh drain, sequenced-after the acquire) and only breaks if that pass finds nothing.

Verified: 12 full sweep runs (1-12 shards, 500-1500 replays each) with `spin_pause()` shipped in `shard.h`, 0 mismatches (was reproducing 1-4 mismatches per sweep before the fix). `./build/test`: 14/14. Gateway re-measured: 110K orders/s (sync=1, 8 connections, 10s). Matches the originally-measured +25.7% win. Shipped.

## A standing exchange process, item 10

Every other binary in this repo runs once and exits. Built `gateway.cpp`: TCP order-entry server, 1 gateway thread (epoll over every client socket, single producer into `shard.h`'s 1 shard. 2 producers on 1 lane corrupts state, so N connections multiplexed onto 1 thread -> 1 lane is the only safe shape) plus the shard's own matching worker thread from `ShardedExchange::start()`. `gateway_wire.h`: minimal length-prefixed order-entry protocol, separate from `itch_wire.h` (that's market data; order entry is closer to OUCH in the real world, not ITCH). 4 fixed demo symbols (AAPL/MSFT/GOOG/AMZN), not a real symbol universe. Proving multi-symbol routing works doesn't need one.

Deliberately not a throughput number: `bench_pipeline.cpp` already owns that, and a real `execution()` callback puts the execution-report path back in the hot loop LTO deletes in every other bench here (`CMakeLists.txt`'s own comment on this). Those numbers wouldn't transfer. `gateway_smoketest.cpp` is a liveness/correctness harness instead: 2 real TCP sessions, resting order, crossing order, execution reports on both sides, cancel-ownership rejection, cancel by the real owner, bad-price rejection, unknown-symbol rejection. All 9 checks pass (13/13 with the self-trade cases added below). `kill -INT` (SIGINT) shuts it down clean: `exch.stop()` joins the shard thread, no hang.

Bug caught by the liveness test, not by inspection: first run, Acks worked but no execution reports ever arrived. Cause: `shard.h`'s `submitOrder()` only auto-flushes a lane every `kBatchSize` (256) commands, the batching that makes a replayed feed fast. A live gateway sees 1-2 orders per read event, so without an explicit flush those commands sat buffered in the lane forever and never reached the matcher. Fixed with `exch.drain()` once per read event in `handleReadable()`. A latency-for-correctness trade, not a throughput one, and the right one here since this item was never about throughput.

3 design decisions, driven by real constraints in the existing code, not preference:

- **Arena-full rejection at the gateway, not the engine.** `OrderBook`'s order arena (`kMaxNumOrders` = 101000) has no bounds check by design. `bench_pipeline.cpp` only survives by calling `resetSymbol()` periodically, which a real service can't do without wiping the book. A standing gateway tracks orders-submitted per symbol and rejects (`RejectReason::kArenaFull`) past the cap instead, at the system boundary where a reject is the correct response, not inside the hot matching loop.
- **Cancel ownership enforced at the gateway.** `OrderBook::cancel(t_orderid)` takes a bare id. Any caller can cancel any order, no ownership concept in the engine at all. The gateway keeps `exchangeOrderId -> owning fd` and rejects (`kNotOwner`) a cancel from the wrong session.
- **Execution reports carry no order id, only route by session.** `t_execution` is `t_order`: symbol/trader/side/price/size, nothing that identifies which of a session's own orders a fill belongs to. `order.trader` (4 bytes) is repurposed to carry the session's fd for routing; a session with 2+ live orders on the same symbol at the same price has no wire-level way to tell which one filled. Real order-entry protocols (OUCH included) carry an order token specifically to avoid this. Not fixed here. Would mean widening `t_execution`, an engine change, not a gateway one.

## CI + sanitizer builds, item 13

Found the actual CI blocker first, before writing any workflow: `find_package(Boost 1.54 COMPONENTS REQUIRED)` in `CMakeLists.txt`, but Boost usage across the whole tree turned out to be 3 spots, only 1 real. `grep -rln boost *.h *.cpp`: `types.h` included `boost/serialization/strong_typedef.hpp` with `BOOST_STRONG_TYPEDEF` never invoked anywhere; `engine.cpp` included 2 `boost/intrusive` headers, neither type used in the file (dead leftovers from upstream's original engine, predates this fork's rewrite); `order_book.h`'s `class OrderBook : public boost::noncopyable` was the only real usage. Replaced with an explicit deleted copy constructor/assignment (2 lines, same semantics), dropped both dead includes, removed `find_package(Boost...)` from `CMakeLists.txt` entirely. Full clean rebuild + `test` (14/14) confirms nothing depended on it transitively. Boost is no longer a dependency of this repo.

Separate bug hit along the way: `cmake_minimum_required(VERSION 2.6)` is rejected outright by the CMake on this box (and would be on any fresh CI runner): `Compatibility with CMake < 3.5 has been removed`. Bumped to 3.10.

`CMakeLists.txt` also hardcoded `set(CMAKE_BUILD_TYPE Release)` unconditionally, which silently overrode `-DCMAKE_BUILD_TYPE=Debug` from the command line. Would have made a sanitizer build impossible to select. Fixed to only default when unset, and split the flags: `-flto` for Release (unrelated to sanitizers, kept as before), `-fsanitize=address,undefined -fno-omit-frame-pointer -g -O1` for Debug, on both `CMAKE_CXX_FLAGS` and `CMAKE_EXE_LINKER_FLAGS` (sanitizers need to land at both compile and link time).

Checked for the known ASan risk before running anything: `OrderBook` is ~1.6MB (`kMaxPrice+1`-sized `Level` ladders + 3 `kMaxNumOrders`-sized arrays). A stack-allocated instance would blow the default stack under ASan's redzones. `grep -rn "OrderBook "` across the tree: only 2 real instantiations, `order_book.cpp`'s `static OrderBook ob` (function-local static, not stack) and `shard.h`'s `make_unique<OrderBook>()` (heap). No stack-allocation risk anywhere in the tree.

Ran `test` (the 14-test correctness harness, real `execution()`, known-correct expected output) and `score` (real `execution()` + real SPSC producer/consumer, the concurrent path ASan/TSan-class bugs actually hide in) under `-fsanitize=address,undefined`: both clean, 0 reports. `score`'s number under sanitizers (235 ± 12, trimmed) isn't comparable to the real one (63.5 ± 6.5). 3-4x sanitizer overhead, expected, not a regression; the run only exists to sanitizer-check the concurrent path, not to produce a number anyone should read.

`.github/workflows/ci.yml`: 2 jobs. `release` builds every target (compile-checks the whole tree, including `gateway`/every `bench_*`) and runs `test`. `sanitizers` builds Debug+ASan+UBSan and runs `test` + a 60s-capped `score`. Neither job runs `bench_sharded`/`bench_ingest_rx`/`bench_pipeline`/`bench_itch_real`: `bench_sharded` alone swings 645.5 ± 245.5 M/s run to run even on a quiet dedicated box (measured in the RLIMIT_RTPRIO section above). Flaky by construction on a shared CI runner, not a real failure signal. `bench_itch_real` additionally needs `testdata/`, gitignored, never present in CI. Simulated both jobs' exact commands locally before trusting the workflow file: both pass.

## Write-ahead log: durability, measured not assumed

Raised directly by comparing this repo's numbers against real venues/published benchmarks (ranjan2829, CppTrader, LiquidBook land near 8 M orders/s; this repo's wired number is ~15.5 ± 0.5 M/s): the gap isn't a measurement error, it's that "production" includes durability, risk checks, real network, and this repo's numbers included none of it. WAL is the first of those actually built and measured, not just named as a gap.

`wal.h`: logs inbound commands (Add/Cancel), not executions. Matching is fully deterministic (fixed arena, monotonic `curOrderID_`, FIFO per level, no clock/RNG in the matching path), so replaying the same commands into a fresh `ShardedExchange` rebuilds the identical book. Group commit: `gateway.cpp`'s `commitPending()` stages every order/cancel that arrived since the last commit, writes the whole batch with 1 `write()` + 1 `fdatasync()`, only then calls `exch.submit()`/`exch.cancel()` and sends Ack/CancelAck. Matching and client acknowledgment both wait for the commit, not just the ack, so a pre-crash match can never be reported to a counterparty and then evaporate on replay.

Real bug caught by the crash-recovery test itself, not by inspection: first version used `lseek(SEEK_END)` to know how much of the log was real data. `fallocate()` without `FALLOC_FL_KEEP_SIZE` sets the file's reported size to the full preallocation immediately. So after 1 real order, restart saw "256MB of existing data" and replayed 101001 zero-filled garbage entries from the never-written tail, walking straight into the arena cap. Fixed with an 8-byte header (durable entry count), synced *after* the data it covers, so file size can never lie about how much is real. A metadata-timing bug: `fallocate()`'s file-size semantics, not the fsync path itself.

Crash-recovery, actually tested, not just implemented: submit a resting order (`Ack` confirms durable) -> `kill -9` the gateway (real crash, no clean shutdown) -> restart with the same log file -> replay reconstructs the book -> a *new* session submits a crossing order -> it fills at the exact price/size of the pre-crash order. Full cycle, verified end to end, not asserted.

`bench_wal.cpp`: isolates the WAL's own throughput cost from network and matching (same reasoning as `bench_ingest_rx.cpp` isolating RX). Sweeps commit batch size, sync on vs off:

| batch size | sync ns/order | sync M orders/s | sync/nosync cost ratio |
|---|---|---|---|
| 1 | 1426 | 0.70 | 1.6x |
| 8 | 179.6 | 5.57 | 1.5x |
| 32 | 48.4 | 20.7 | 1.5x |
| 128 | 15.4 | 64.8 | 1.3x |
| 256 | 9.9 | 101.2 | 1.2x |

3 runs. Batch=1 (no group commit, effectively sync-per-order): 0.70 M/s, worse than any other stage measured in this repo by a wide margin (4 orders of magnitude below the batch=256 row). Batch=256 lands at 101.2 M/s. Still comfortably above the ~15.5 ± 0.5 M/s RX ceiling: properly batched, durability is not what would cap this repo's throughput. The real finding: group-commit batch size trades latency for throughput directly. A client's Ack now waits for however many orders land in the same commit window, so this is a real design knob (commit-every-N-orders vs commit-every-T-microseconds vs commit-per-epoll-iteration, what `gateway.cpp` currently does), not a free win.

What this does and doesn't close: WAL durability was 1 of 5 gaps named when asked what "basic production" needs (durability, risk checks, gateway auth, real order types, market data publishing). It's the only one built and measured so far. The 8 M/s comparator figures almost certainly include several of the other 4 at once. This measurement isolates what durability alone costs, not the full gap.

Known limitations, stated not hidden: `fdatasync` on a consumer NVMe without power-loss protection confirms the drive accepted the write, not that it survives an actual power loss. Real venues replicate the log across machines, not just to 1 local disk. No snapshot/compaction: the log grows monotonically and replay has no bound past `kMaxNumOrders` per symbol, same arena cap live traffic already enforces. A recovered order (no live session, `gOrderOwner` = -1) is permanently uncancellable through the client protocol. Intentional consequence of the design, not a bug, but worth naming: real recovery needs an admin/reconciliation path this doesn't have.

## Pre-trade risk checks, and the arena cap measured for real

Advisor's pick for the next gap, of the 5 named against ranjan2829/CppTrader/LiquidBook-class comparators: risk checks sit directly in the accept path (unlike auth, a handshake cost) and need no new engine surface (unlike order types/market data). Added to `handleNewOrder()`, before staging into `gPending`. A rejected order never enters the WAL:

- **Price collar**: reject a limit >10% from the symbol's last traded price. State (`gLastTradePrice`) updates in `drainExecutions()` only. `execution()` runs on the shard thread and must never be read cross-thread.
- **Max order size / max notional**: pure per-order arithmetic, no state.
- **Position limit**: caps a session's gross *resting* exposure (signed sum of accepted-and-not-cancelled order sizes) per symbol. Stated approximation, not precise net position: this repo can't correlate a fill back to the order it filled (`t_execution` carries no order id, same gap `gateway_wire.h`'s `ExecutionMsg` already documents), so a filled-but-uncancelled order still counts at full original size. Conservative in the safe direction (over-restrictive, never under).
- **Self-trade prevention**: not implemented. Needs a pre-match hook (does the incoming order cross a resting order from the same session) that `OrderBook::limit()` doesn't have. Matches and returns, no pre-check callback. Real engine-level gap, named rather than half-built.

All 4 implemented checks verified firing correctly (dedicated test: max-size reject, max-notional reject, 5-order accumulation to the position limit then reject, price-collar reject after a real trade sets the reference price, and an in-collar order accepted) before trusting them under load.

**Built the harness item 10/14 never had**: `gateway_smoketest.cpp` is a fixed 8-step correctness sequence, not a throughput measurement. "Minimal requirement for a live production benchmark" needs a sustained-load client, which didn't exist. `bench_gateway_load.cpp`: N real TCP connections, windowed (64 in-flight per connection, not fire-and-forget), fixed duration, reports accepted/rejected/filled counts and orders/s.

First version had no flow control at all. Result: 8 connections blasted 1.9M frames in 10s against a gateway that could only ack ~44K of them (2.3%). The gateway became unresponsive to `SIGINT` for 10+ seconds after the client disconnected, needing `kill -9`.

Root cause: `Session::openOrders` only shrinks on an explicit `Cancel`. The gateway has no way to know a resting order got matched (same order-id gap noted above), so a filled order stays in the list forever. A session that trades continuously without ever cancelling grows that list unboundedly, and disconnect cleanup (`closeSession`) has to walk all of it. A real, now-quantified consequence of the already-documented order-id gap, not a new one.

Fixed the harness, not the gateway: added a window (a real load generator paces itself), since the underlying limitation is already named. Rerunning with windowing confirmed clean shutdown in every case afterward.

**The other real finding, bigger than the first throughput number**: an 8-connection/10s run hit `acked == 404,000` *exactly*, 4 symbols x the original `kMaxNumOrders` (101,000), the fixed arena's hard cap, filled to capacity and then rejecting (`kArenaFull`) for the rest of the run. Not a bug: this is `OrderBook`'s documented no-bounds-check-by-design arena working exactly as the gateway's boundary rejection was built to handle (item 10). But it was now measured, not abstract: at ~40K orders/s across 4 symbols, a symbol's entire lifetime order capacity exhausted in about 10 seconds, with no snapshot/compaction to reclaim it (same limitation the WAL section already names). A genuinely liquid real symbol would hit this wall in well under a minute, the sharpest concrete gap toward "production" found in this whole exercise, sharper than durability (below).

This meant the first sync=1/sync=0 comparison had to use *different* window lengths (4s vs 2s) just to stay under the cap. A durability delta drawn from 2 different durations is an artifact you'd have to caveat forever, not a clean number. Two dead ends checked before the real fix: cancelling doesn't reclaim anything (`limit()` bumps `curOrderID_` on every call, resting or fully-matched, `order_book.cpp:130`/`:177`; `cancel()` only zeroes `size_[orderid]`); slot reuse isn't the minimal fix either (ids are handed to clients as `t_orderid`. Reusing a slot lets a stale client cancel zero a *different* live order, and the gateway can't screen it because it never learns an order filled, same order-id gap named 3 times now. Real fix needs an order id added to `t_execution` plus generation bits in the id, an engine change touching the hot path and `score`'s comparability, wrong time for it).

**Fix: raised `kMaxNumOrders`** from 101,000 to 2,000,000 (`constants.h`), deliberately framed as deferral, not a fix. Moves the wall, doesn't remove it. Memory cost measured, not guessed: `sizeof(OrderBook)` went from 2.66MB to 33.05MB (empirically checked both), matching the ~16 bytes/order marginal cost (order arena + per-order touched-list entries) plus ~1.05MB fixed cost (the price-level ladders, which don't scale with `kMaxNumOrders`) worked out by hand first and then confirmed against the real number. 4 symbols: ~132MB total, trivial on any modern box. `test` (14/14) and `score` (46.10, within the existing 55.5 ± 14.5 range) both confirmed unaffected. The arena's unused tail is never faulted in (`order_book.cpp`'s constructor only zeroes the price ladders, not the order arena), so every existing benchmark's actual working set is untouched by the larger cap.

Clean, matched-duration comparison after the fix. 8 connections, 10s, both runs, neither anywhere near the new (8,000,000-order) cap:

| | sync=1 | sync=0 | delta |
|---|---|---|---|
| sent | 888,339 | 1,041,750 | |
| acked | 887,827 (99.9%) | 1,041,238 (100.0%) | |
| throughput | 88.7K orders/s | 104.1K orders/s | -14.8% |

## Self-trade prevention, opt-in engine hook

Named as a gap for a while (item 15 below): `t_execution` carries no order id, and `OrderBook::limit()` had no pre-match callback to check whether an incoming order would cross a resting order from the same session. Added `OrderBook::setSelfTradeCheck()` (`engine/order_book.h`): a static function pointer, nullptr by default, checked once per potential match. When set and it returns true, the resting order gets cancelled (size 0, same as an explicit `cancel()`) instead of matched, and the incoming order keeps walking the book against whatever's next.

First attempt would have broken the existing correctness suite, caught before building, not after:

| tried | why | result | kept |
|---|---|---|---|
| unconditional self-trade check baked into `limit()`'s hot path | simplest first cut | would have broken `test.cpp` (most cases cross same-trader "MAX" orders on purpose, that's the whole test setup) and every benchmark's `kExecsPerReplay=33774` correctness oracle (`score_feed.h`'s synthetic feed has real same-trader crosses) | no, redesigned before building |
| opt-in static hook, nullptr default | matches the existing code comment's own language ("needs a pre-match hook"), zero behavior change for any caller that doesn't opt in | `test.cpp` 14/14 unaffected, `harness/self_trade_test.cpp` (new, exercises `OB::OrderBook` directly): 6/6 checks pass, `gateway_smoketest.cpp` (new case added): 4/4 self-trade checks pass over a real TCP connection | yes |

`gateway.cpp` opts in at startup: `trader` carries the session's fd (see `handleNewOrder()`), so "same trader" is exactly "same TCP session," the intended definition.

Unexpected side effect, measured not assumed: `bench_engine`'s `instructions/order` dropped from 33.11 to 26.86 (deterministic, every run) after adding the hook, even though `bench_engine` never calls `setSelfTradeCheck` (stays nullptr). LTO can prove the check is unreachable in that binary (no caller in it ever sets the pointer), collapses the branch, and the resulting codegen came out ahead of the pre-hook version, not just even. `cycles/order` unchanged (10.8 ± 0.4, same range as before). `./build/test` and `self_trade_test` both still pass, so this is a codegen artifact, not a correctness change.

No notification path exists for the affected session's cancelled resting order (same gap the position-limit approximation already names: `t_execution` carries no order id). Stated, not hidden.

## io_uring vs epoll, isolated network I/O layer

Gateway is syscall-bound, not compute-bound. `io_uring` named as a lever, never tried before now. Built 2 standalone comparators, `gateway.cpp` untouched: `gateway/io_bench_epoll.cpp`, `gateway/io_bench_uring.cpp`. Same order-entry wire protocol. No WAL, no risk checks, no matching engine. Isolates the network I/O layer only. Driven by the existing `bench_gateway_load.cpp` client, unmodified.

`io_bench_uring.cpp`: single-shot (non-multishot) `io_uring_prep_recv`/`_send`. 1 SQE per op. Batched into 1 `io_uring_submit()` per drained completion batch, not 1 syscall per op.

First pass: `watchcub` profile had reverted (governor back to `powersave`), could not reapply without root. Used interleaved A/B (alternate binaries, not sequential batches) to control for it. Re-measured clean after reapplying the profile (governor=performance, freq pinned): same direction, epoll ahead both times.

| connections, clocks | epoll (M orders/s) | io_uring (M orders/s) | epoll p50 | io_uring p50 |
|---|---|---|---|---|
| 8, drifted clocks, 2 runs each | 1.93 | 1.93 ± 0.01 | 71.5us ± 0.5us | 100us |
| 128, drifted clocks, 3 epoll / 4 uring runs | 2.00 ± 0.12 | 1.80 ± 0.08 | 2.55ms ± 0.25ms | 3.05ms ± 0.25ms |
| 128, fixed clocks, 2 runs each | 1.87 ± 0.09 | 1.61 ± 0.04 | 2.9ms | 3.55ms ± 0.25ms |

| tried | why | result | kept |
|---|---|---|---|
| single-shot recv/send, submit-batched per completion drain | standard io_uring pattern, real batching | epoll ties or beats it at every connection count | no, not shipped |

8 connections: throughput ties, epoll p50 lower. 128 connections: epoll ~10% higher throughput, tighter variance. io_uring swings more, tail spiked once (p99.9 53.6ms vs epoll 11.8ms, not reproduced on repeat).

Not "io_uring doesn't work here." This implementation doesn't win. Single-shot recv pays a full rearm per read, same cost shape as epoll, plus io_uring's own ring bookkeeping on top. Batching only pays off when `io_uring_submit()` covers many ops. At 8-128 connections that batch may be too small.

## Multishot recv/accept, built and measured: worse, not better

`gateway/io_bench_uring_multishot.cpp`: `io_uring_prep_multishot_accept` + `io_uring_prep_recv_multishot` with a provided-buffer ring (`io_uring_setup_buf_ring`, 4096 x 4096-byte buffers). 1 armed accept and 1 armed recv per connection produce many completions each, no rearm SQE between them.

First version was badly broken, caught before trusting any number:

| tried | why | result | kept |
|---|---|---|---|
| 1 `sendBuf` member per session, reassigned on each new ack batch | simplest first cut | ack rate 1.9% ± 0.4%. Multishot recv fires bursty completions: 2 recv completions for 1 session inside 1 batch overwrites the pending send's buffer while an in-flight `io_uring_prep_send` SQE still points at it. Use-after-free, not a rare race, hit on the very first real load test | no, real bug |
| per-session send queue (`std::vector<std::vector<uint8_t>>`), 1 send in flight at a time, next queued send kicked off on completion | fixes the use-after-free: no buffer gets reassigned while referenced by an in-flight SQE | ack rate 99.9% ± 0.1% | yes |

Correctness fixed. Throughput is not:

| connections | epoll | io_uring single-shot | io_uring multishot |
|---|---|---|---|
| 8 | 1.93 M/s | 1.93 ± 0.01 M/s | 0.26 M/s |
| 128 | 1.87 ± 0.09 M/s (fixed clocks) | 1.72 ± 0.15 M/s | 0.48 ± 0.04 M/s |

Multishot is 4-7x slower than both epoll and the single-shot io_uring version, at every connection count tested, not just under heavy concurrency. Reproduced 3 separate runs. Not root-caused further: likely candidate is the provided-buffer ring's per-message bookkeeping (`io_uring_buf_ring_add`/`_advance`, a release-store with a memory barrier, once per ~18-byte message) outweighing the rearm savings when each read carries only 1-2 small messages, not enough volume per armed request to amortize the cost multishot is supposed to hide. Stated as a plausible cause, not confirmed.

Multishot recv/accept, as built here, is a real measured loss, not untested headroom. `io_bench_uring.cpp` (single-shot) is the best io_uring attempt so far; epoll still wins overall.

## Gateway latency percentiles, real wired pipeline

Throughput alone hides tail latency. `bench_gateway_load.cpp` now times every New Order to its Ack (real round trip: TCP recv, decode, risk checks, WAL commit+fsync, submit, match, ack encode, TCP send), not just counts. Per-connection ring buffer of send timestamps keyed by `clientOrderId % kWindow`, matched against the decoded Ack's `clientOrderId`. Same percentile set as `score.cpp`.

8 connections, 10s, current `spin_pause()`-fixed `shard.h` (see the idle-spin section above), `QC_WAL_SYNC=1` vs `0`, fresh WAL, 1 run each:

| condition | orders/s | p50 | p90 | p99 | p99.9 | p99.99 |
|---|---|---|---|---|---|---|
| sync=1 | 217.3K | 2.27ms | 2.76ms | 4.00ms | 7.52ms | 12.07ms |
| sync=0 | 214.6K | 2.31ms | 2.75ms | 3.90ms | 6.22ms | 11.64ms |

Sync vs no-sync throughput and tail are close, not the 14.8% gap the earlier isolated `bench_wal.cpp` batch=1 number implied. Consistent with the queueing math: 8 connections x 64-order window = 512 max in-flight, at ~215K acks/s that alone predicts ~2.5ms of queueing delay before `fdatasync` cost even enters, and the measured p50 lands right there. The window cap, not durability, is the dominant term in this number. `./build/test` (14/14) and `gateway_smoketest` (13/13 checks) both confirmed clean.

Real durability cost under real load (windowed TCP traffic, natural per-epoll-iteration batch sizes, all 4 risk checks active, arena no longer a factor) is much smaller than `bench_wal.cpp`'s isolated batch=1 number (0.70 M/s) suggested. Real traffic's natural commit batches are large enough to amortize the sync well past the pathological unbatched case.

## Comparators: CppTrader and liquibook, measured not cited

Every comparator number named earlier in this file (durability section, risk-checks section) was cited from those projects' own published figures, not run locally. This section replaces the citations with real runs, same box, both on the same real ITCH file this repo already uses (`testdata/itch_sample.bin`, item 9: 129MB, 4,370,635 real NASDAQ ITCH 5.0 messages). liquibook has no ITCH decoder, so `tools/liquibook_compare.cpp` decodes the file once and feeds both books the identical stream, timed back to back in one binary.

**DPDK on this same run: checked and declined.** `eno1` is this box's only active NIC (`ip -br link`), no spare interface exists to dedicate to it, `vfio-pci` rebinding would sever this box's network connectivity, no passwordless sudo is available, and it's a daily-driver desktop. Same reasoning as [TODO item 1](#todo)'s `isolcpus` decline. Confirmed live (`systemd-detect-virt: none`, no `vfio` module loaded, 0 hugepages reserved). [TODO item 5](#todo) stands as written.

**Build notes, both projects**: neither ships a working out-of-the-box CMake configure without extra steps, worth recording since it cost real time.
- **liquibook**: no CMakeLists at all (MPC/ACE-era build), no ACE dependency in `src/` (`grep -rln "ace/" src` empty). Cloned to `third_party/liquibook` (gitignored). Its own `test/perf/pt_order_book.cpp` is not used for the comparison: adds-only feed, `new` per order, random synthetic prices. Not comparable to anything in this file. The head to head harness builds against the clone directly:
`g++ -O3 -flto -std=c++17 -pthread -I engine -I ingest -I third_party/liquibook/src tools/liquibook_compare.cpp engine/order_book.cpp engine/engine.cpp third_party/liquibook/src/simple/simple_order.cpp -o build/liquibook_compare`
- **CppTrader**: uses `gil` (a pip tool, `.gitlinks` manifest) to pull 4 first-level module repos (Catch2, cpp-optparse, CppBenchmark, CppCommon) plus nested second-level ones each of *those* pull in turn (CppCommon needs `fmt`; CppBenchmark needs `HdrHistogram`, `zlib`; both need their own copy of `CppCMakeScripts` for `Find*.cmake` modules, since each subproject's `CMakeLists.txt` overwrites `CMAKE_MODULE_PATH` to its own local `cmake/` dir rather than inheriting the parent's). Skipped installing `gil`, cloned every leaf directly per `.gitlinks`' explicit repo/branch pins instead. 7 `git clone --depth 1` calls total. Configured and built clean after that (`cmake -G Ninja -B build -DCMAKE_BUILD_TYPE=Release && ninja`), no source changes needed.

**What each benchmark actually measures**. Stated because the 3 codebases don't slice the pipeline the same way, so no row below is a clean single-axis comparison:

| project | binary | what it does | feed |
|---|---|---|---|
| this repo | `bench_engine` | matching only, no decode, no network | synthetic in-memory array (`score_feed.h`) |
| this repo | `bench_itch_real` | ITCH 5.0 decode only, no matching | real NASDAQ file |
| this repo | `bench_pipeline` | real loopback UDP RX + decode + live matching, wired | synthetic messages sent over real UDP |
| CppTrader | `cpptrader-performance-matching_engine` | ITCH decode + full order book + matching, in-process, no network | real NASDAQ file (fed via `-i`) |
| CppTrader | `cpptrader-performance-market_manager[_optimized[_aggressive]]` | same, plus market-data level/depth callbacks; 3 successive hand-optimized implementations shipped in their own repo | real NASDAQ file (fed via `-i`) |
| liquibook | `liquibook_compare` (this repo's `tools/`, drives both books) | matching only (this repo's `OB::OrderBook` vs liquibook's `OrderBook<SimpleOrder*>`), no decode in the timed loop, no network | identical top-symbol stream decoded from the real file |

CppTrader's benchmark is the only one of the 3 projects built to consume ITCH directly, so it's the one comparator that could run against this repo's exact real-data file unmodified. liquibook has no ITCH decoder at all, so `liquibook_compare` decodes the real file once and replays the identical top-symbol stream into both books. Same data, same pipeline phase (matching only), same loop. The sample is a byte-range slice of the full day (03:04 to 08:35, mostly pre-open), so most symbols never trade. The harness picks the symbol with the most executions (TSLA, 1879), not the most adds, so the match path is actually exercised.

**Results, this box**:

| binary | throughput | ns/msg or ns/order |
|---|---|---|
| this repo, `bench_engine` (matching only, synthetic) | 503 ± 20 M orders/s | 1.99ns ± 0.08ns |
| this repo, `liquibook_compare` (matching only, real TSLA stream) | 50.5 ± 0.3 M events/s | 19.8ns ± 0.1ns/event |
| liquibook `OrderBook<SimpleOrder*>`, `liquibook_compare` (same stream) | 13.25 ± 0.05 M events/s | 75.5ns ± 0.1ns/event |
| this repo, `bench_itch_real` (decode only, real file) | 192.5 ± 1.4 M msg/s | 5.19ns ± 0.04ns |
| this repo, `bench_pipeline` @ 32 msgs/datagram (RX+decode+match, real UDP) | 15.26 ± 0.04 M orders/s | 65.6ns |
| CppTrader `matching_engine` (decode+match, real file) | 15.18 ± 0.17 M msg/s | 66ns ± 1ns |
| CppTrader `market_manager` (decode+match+levels, real file) | 18.25 ± 0.11 M msg/s | 54.5ns ± 0.5ns |
| CppTrader `market_manager_optimized` (real file) | 38.89 ± 0.03 M msg/s | ~26ns |
| CppTrader `market_manager_optimized_aggressive` (real file) | 47.49 ± 0.96 M msg/s | 21.5ns ± 0.5ns |

The old `pt_order_book` numbers (1.68 M orders/s, ~597ns/order) are not comparable to any row here: adds-only feed, `new`/`delete` per order, random synthetic prices. Kept out of the comparison for that reason.
Gate: both books in `liquibook_compare` produce identical fills (974 fills, 66858 shares) on the same stream, so the ratio is apples to apples.

**Interpretation**:
- **Matching-only vs matching-only** (this repo's book vs liquibook's `OrderBook`, same stream): ~3.8x, not 250x. The old 250x gap was harness artifact, not book difference: `pt_order_book` fed adds only, allocated per order, used random synthetic prices. On one identical real stream, liquibook's `std::multimap` allocates a node per resting order and chases container indirection. This repo's book is fixed arrays and linked lists. Both books agree on every fill (974 fills, 66858 shares), so the ratio is apples to apples. The gap is the same class of cost the "vector to static array" rewrite removed: allocation and cache layout, not algorithmic matching.
- **bench_engine peak vs head-to-head number**: `bench_engine` (1.99ns/order) replays a fixed cache-resident pattern with no per-event indirection. The head-to-head stream (20ns/event) adds per-event ref mapping and a wider price spread on both sides, so the two numbers are not the same measurement. The peak is the book's floor; the head-to-head is the same book under a real workload.
- **Real-file, decode+match combined**: this repo has no single binary doing decode+match+market-data-callbacks together like CppTrader's does. `bench_itch_real` (decode only) and `bench_engine` (match only, synthetic) stay separate: summing 2 different benchmark runs isn't a real measurement. Closest real comparison: `bench_pipeline` (RX+decode+match, wired, real UDP, ~15.3 M orders/s) against CppTrader's `matching_engine` (decode+match, in-process, no network, ~15.2 M msg/s). `bench_pipeline` lands at or slightly above CppTrader's number despite paying a real syscall/UDP-RX cost CppTrader's number skips entirely (it reads the file directly). Partial signal that this repo's RX layer (item 5's ceiling) isn't losing ground to a comparator that skips RX.
- **CppTrader's 3 successive self-optimizations** (14->18->39->47 M msg/s, `matching_engine`->`market_manager`->`_optimized`->`_optimized_aggressive`) show the same kind of gain this repo got going from upstream's ~170 M/s to this fork's 503 ± 20 M/s matching-only number. Different codebase, same shape of result: allocation removal and cache-layout work move these numbers by an order of magnitude, network/decode work doesn't.
- **Not measured**: CppTrader's and liquibook's own published README/PERFORMANCE.md numbers weren't rerun to check reproducibility on the hardware they used. CppTrader's own README claims 24 ns/msg (41 M msg/s) on a larger (283M-message) file for their baseline; this repo's 66ns ± 1ns on the smaller 4.37M-message sample isn't a contradiction (different file, different message-type mix, un-warmed caches on a much shorter run), just not directly reconciled.

## likwid-bench: hardware bound check

`likwid-bench` runs unprivileged on this box. `likwid-perfctr` needs MSR access, not available without root, not used.

Single-thread DRAM load bandwidth, `S0:1GB:1` (1GB workspace, past L3, forces real DRAM traffic):

| kernel | MByte/s | cycles/cacheline |
|---|---|---|
| load, 1 thread | 49798 | 6.04 |

Engine's own DRAM traffic per order: cache-miss/order 0.007 ± 0.001 (current build, [Engine micro-work](#engine-micro-work-checked-no-lever-found)), 1 cache line (64B) per miss. At 503 ± 20 M orders/s that's ~0.45B/order effective DRAM bytes moved, ~225 MB/s. Against the 49798 MB/s single-thread bound measured above: ~0.45% ± 0.05% of it.

Confirms the standing conclusion without a roofline model: the engine is nowhere near a bandwidth bound. Remaining per-order cost is FIFO pointer-chase latency (dependent loads through `next_[id]`), not throughput against DRAM or cache bandwidth.

## Per-order latency distribution: measured, shape confirmed real not noise

`engine/latency_bench.cpp` (`./build/latency_bench --dist-svg <path>`, run `taskset -c 2`). Brackets `kDistBatch=9000` calls per `rdtsc` pair, one independent sample per batch. Single-call timing is timer-quantized (~10ns floor from `lfence;rdtsc` itself) and not useful below batch resolution.

First full run vs a second full run at a different `kDistBatch` disagreed by ~1.5x on mean, uniformly across all 3 phases - looked like measurement noise. Root cause: `watchcub.profile` had never actually been applied this session (governor still `powersave`, cores observed spanning 2.99-5.13GHz live). Two back-to-back runs at identical settings, after fixing that:

| phase | run A mean | run B mean | delta |
|---|---|---|---|
| add, resting (no cross) | 1.774 ns | 1.773 ns | 0.06% |
| cancel | 0.217 ns | 0.222 ns | 2.3% |
| add, crossing (1 match) | 1.714 ns | 1.721 ns | 0.4% |

Confirms the swing was clock scaling, not an unstable benchmark. Numbers below are run A, `watchcub verify -p ./watchcub.profile` clean.

![add, resting latency distribution](img/latency_dist_add_no_cross.png)
![cancel latency distribution](img/latency_dist_cancel.png)
![add, crossing latency distribution](img/latency_dist_add_crossing.png)

| phase | mean | stddev | p50 | p90 | p99 |
|---|---|---|---|---|---|
| add, resting (no cross) | 1.774 ns | 0.059 | 1.758 | 1.824 | 1.866 |
| cancel | 0.217 ns | 0.032 | 0.212 | 0.242 | 0.331 |
| add, crossing (1 match) | 1.714 ns | 0.047 | 1.708 | 1.716 | 1.802 |

All 3 phases show discrete evenly-spaced peaks, not a smooth single-mode distribution. `cancel` (5-6 peaks) and `add, resting` (5-6 peaks) are the clearest; `add, crossing` collapses to 2 dominant peaks.

Checked and ruled out as the cause:
- Book-rotation position: `EPOCH_DUMP` instrumentation, bucketed by position-in-epoch, all buckets statistically indistinguishable (~2.619-2.625ns).
- First-touch page faults on the fixed `size_[]`/`trader_[]`/`next_[]` arrays: `cancel`'s benchmark loop pre-inserts every id for the epoch in an untimed bulk pass before any timed `cancel()` call, so the timed region never touches a fresh page. Peaks persist anyway.
- Local APIC timer interrupts: measured ~75/s on the pinned core (`/proc/interrupts`, `LOC:` delta). Over `cancel`'s ~10M-batch run that's roughly 1 IRQ per 10000+ batches - 3-4 orders of magnitude too rare to produce a second peak carrying several percent of samples.

`cancel()` itself is a single store (`size_[orderid] = 0;`, `order_book.cpp:220`) with no branch and no loop, so the peaks aren't algorithmic complexity in the op. Root mechanism not confirmed - most likely candidate is a low, roughly Poisson-rate per-call event (each occurrence adds a fixed amount to that batch's total, batches with k events land on the k-th peak), but nothing pinned it down yet.

## Production gaps

What this repo does not have, stated plainly, pulled from the sections and TODO items above:

| gap | detail | source |
|---|---|---|
| no gateway authentication | any TCP client can connect and submit orders, no session auth | [TODO 15](#todo) |
| no market data publishing | repo only consumes a feed, never publishes snapshot or incremental updates | [TODO 12](#todo) |
| limit + cancel only | no market, IOC/FOK, or replace order types | [TODO 11](#todo) |
| no snapshot/compaction | WAL grows unbounded, replay capped at `kMaxNumOrders`/symbol | [WAL section](#write-ahead-log-durability-measured-not-assumed), [TODO 14](#todo) |
| no replication | durability is local `fdatasync` only, single point of failure | [TODO 14](#todo) |
| recovered orders have no session owner | orders replayed from the WAL after a crash are permanently uncancellable through the client protocol | [TODO 14](#todo) |
| execution reports carry no order id | `t_execution` is a bare `t_order`, a session with 2+ live orders on the same symbol/price can't tell which one filled from the wire alone | [Standing exchange process](#a-standing-exchange-process-item-10) |
| no kill switch, no drop copy, no audit-trail timestamping | not built, not attempted | n/a |

## TODO

1. **Measurement environment**: closed, not parked. `SCHED_FIFO` made things worse (RT-budget throttling), see [RLIMIT_RTPRIO](#rlimit_rtprio-unblocked-sched_fifo-measured-made-things-worse). `isolcpus`/`nohz_full`/`irqaffinity` declined: daily-driver desktop, not worth pinning 10 of 12 CPUs away from everything else. Won't revisit on this box.
2. **Timer overhead**: done, see [Timer overhead](#timer-overhead-rdtsc-vs-clock_gettime-measured).
3. **Reassess `submitBatch()` against a real caller**: done, see [submitBatch() hoist](#submitbatch-hoist-does-it-survive-a-runtime-symbolid-resolved).
4. **Ingestion module**: done, see [Ingestion decode cost](#ingestion-decode-cost-measured-ahead-of-the-module), [RX/syscall amortization](#rxsyscall-amortization-measured), [End-to-end pipeline](#end-to-end-pipeline-wired-and-measured). Remaining: sequence-gap detection/recovery (design problem, not measured). ITCH partial-Cancel/Replace: engine-capability gap (item 8), not an ingestion one.
5. **DPDK module**: done, see [DPDK: not the fix](#dpdk-not-the-fix-for-the-pipeline-ceiling), [RX/syscall amortization](#rxsyscall-amortization-measured) (real-NIC + `net_ring` results), [Taskflow vs raw std::thread](#toolsitch_traffic_gencpp-taskflow-vs-raw-stdthread-measured).
6. **Multi-VM sharding**: done, see [RX/syscall amortization](#rxsyscall-amortization-measured)'s MPI subsection. Real cross-machine test still blocked: no SSH access to a 2nd machine.
7. **Real MPSC queue for shard ingress**: only useful once traffic can't be presplit ahead of the shard layer. Revisit if a real NIC's queue count doesn't line up with shard count.
8. **Engine micro-work**: done, see [Engine micro-work](#engine-micro-work-checked-no-lever-found). No lever found. Parked.
9. **Real ITCH parsing against an actual NASDAQ ITCH file**: done, see [Real ITCH file](#real-itch-file-itch_wireh-checked-against-ground-truth). Remaining: real order-flow reconstruction into the live engine, closer to item 10's scope than a decode check.
10. **A running exchange process**: done, see [Standing exchange process](#a-standing-exchange-process-item-10). Remaining: no real symbol-universe config, no persistence across restarts.
11. **More order types**: market, IOC/FOK, replace. `cancel()`'s zero-out-only design has no path for these, same as item 4's ITCH note.
12. **Market data output**: repo only consumes a feed, never publishes one. Snapshot + incremental publish would need a new module.
13. **CI + sanitizer builds**: done, see [CI + sanitizer builds](#ci--sanitizer-builds-item-13). Remaining: no cross-platform (macOS/Windows) target, not attempted.
14. **Durability (WAL)**: done, see [Write-ahead log](#write-ahead-log-durability-measured-not-assumed). Remaining: no snapshot/compaction, no replicated log, recovered orders have no live-session owner.
15. **Pre-trade risk checks + sustained-load harness**: done, see [Pre-trade risk checks](#pre-trade-risk-checks-and-the-arena-cap-measured-for-real), [Self-trade prevention](#self-trade-prevention-opt-in-engine-hook). Remaining of the 5 "basic production" gaps: gateway authentication, real order types (item 11), market data publishing (item 12).
16. **Arena cap raised, 101,000 -> 2,000,000/symbol**: done, see [Pre-trade risk checks](#pre-trade-risk-checks-and-the-arena-cap-measured-for-real). Deferral, not a fix: still no snapshot/compaction (item 14).
17. **Comparators run locally, not just cited**: done, see [Comparators](#comparators-cpptrader-and-liquibook-measured-not-cited).
18. **`shard.h` idle-spin race, fixed**: done, see [shard.h idle-spin](#shardh-idle-spin-real-win-found-reverted-for-a-correctness-regression).
