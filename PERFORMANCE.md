# Performance notes

Lab notebook. Every experiment, result, rejection. README.md is current-state only.

## Methodology

Box: AMD Ryzen 5 7600X, 6C/12T, Zen 4, performance governor. No `isolcpus`/`nohz_full`. Absolutes swing 10-20% run to run. Ratios stable, trust those.

- interleaved A/B: old/new binary, 3+ runs, alternating (rules out thermal/scheduler drift)
- differential replay: hash of every execution + order id, 3 replays. Same hash = byte-identical matching, only speed changed. `executions=101322 hash=926d2a9b04e44780`
- `perf stat`: cycles/instructions/cache-misses/branch-misses per order, not just wall time

## Engine: vector to static array

| | upstream | this fork |
|---|---|---|
| order arena | 7 `std::vector` | fixed static arrays, 1 arena |
| price level head/tail | separate fields | 1 interleaved 8-byte `Level` |
| touched-list | `push_back` + capacity check | array + counter |

Cause of upstream's 0.173 miss/order (2.2 MB working set, should not miss): 7 independent heap buffers. 1 FIFO hop touches 3 non-adjacent buffers plus `vector`'s own indirection.

| metric | upstream | this fork | delta |
|---|---|---|---|
| cache-misses/order | 0.173 | 0.020 | -88% |
| cycles/order | 31.0 | 17.3 | -44% |
| instructions/order | 51.6 | 32.6 | -37% |
| branch-misses/order | baseline | measured | -50% |
| IPC | 1.66 | 1.88 | +13% |

Cycles fall faster than instructions, IPC rises: memory-stall removal, not code trimming. Counterexample to "SoA always wins": `size_`/`trader_`/`next_` read together per-id, 1 interleaved arena beats splitting them.

## Harness (score.cpp): 3 bugs, not engine bugs

| # | bug | cost | fix |
|---|---|---|---|
| 1 | producer on last-online CPU (SMT sibling, ~40M IRQ/s), consumer on CPU 0 (default IRQ target) | both threads on the noisiest cores available | `cpu_topology.h`: rank by `/proc/interrupts`, quietest 2, never CPU 0's core |
| 2 | idle producer `sleep_for(100us)` | re-arms hrtimer ~10k/s on neighbor core | condition variable instead |
| 3 | 14 MB latency vector faults in mid-timing | 1 fault = 1,081,840 ns outlier, took 1 run's score 56 -> 440 | pre-touch buffer before timing |

111 ns original mean batch latency: engine ~52%, `clock_gettime` (2 calls/batch) ~27%, SPSC drain ~21%. Engine was largest line item pre-fix too.

`score` extras: p50/p90/p99/p99.9/p99.99, 99.9% trimmed score, `QC_TIMER=tsc` (rdtsc, ~15 ns/call less, off by default for score comparability). `mlockall`/`SCHED_FIFO`: degrade with a note if refused, no sudo on this box to confirm clean.

## PMR: checked, not needed

Hot path: 0 allocations, fixed arrays sized once. Nothing for a PMR arena to remove.

## Bitset level scanning: checked, made things worse

`uint64_t occ[1024]`/side, ctz/clz jump-to-next-occupied vs `++p`/`--p`. Diff-hash verified byte-identical, A/B'd 3 runs.

| metric | plain walk | ctz jump | delta |
|---|---|---|---|
| ns/order | 3.1 | 4.3 | +38% |
| cycles/order | 16.2 | 22.6 | +40% |
| instructions/order | 34.4 | 46.6 | +35% |
| branch-misses/order | 0.23 | 0.41 | +80% |

Slower on every axis. Feed clusters 48 levels in a narrow window, `askMin_`/`bidMax_` persist at tightest bound, plain walk crosses 0-1 empty levels almost always. Bitset adds a load+ctz+branch to solve a problem (long empty runs) this feed doesn't have. Reverted, not flagged: nothing here exercises the case it'd help.

## Sharding: engines scale, one producer does not

`shard.h`: N physical-core-pinned workers, 1 queue + 1 `OrderBook`/symbol each. Queue: `spsc_queue.h`, 256-command batches. Unbatched 1-at-a-time tried first: ~4x cost/order, same cross-core tax the harness paid before fix 2 above.

| mode | timed region | result |
|---|---|---|
| matching-only | queue preloaded, pure `limit()`/`cancel()` | near-linear 1-4 shards, ~150-160 M/s/core |
| pipeline (1 producer) | 1 thread feeds all shards | flat, ~110-170 M/s regardless of N |

2 bugs found:

| # | bug | symptom | fix |
|---|---|---|---|
| 1 | shared `std::atomic` trade counter across shards | trades serialize on 1 line, matching-only looked flat | per-shard counter via `t_currentShard` thread-local |
| 2 | hash collision + matching-only's preload-before-start | 1 shard overflows queue capacity, `flush()` spins forever | `registerSymbolOnShard()`: explicit placement |

## Partitioned producers: fixes the pipeline ceiling

N producer threads, each statically owns a disjoint shard subset. Reuses the existing SPSC-per-shard queue, no MPSC needed. `shard.h`: `ShardedExchange(numShards, cpus)` overload splits 1 cpu budget between shards and producers. `bench_sharded.cpp`: "pipeline, sweep" table, P capped at N (a producer with 0 shards does nothing).

Fixed 4-core budget, interleaved A/B, 5 runs, same total_orders both rows:

| config | M orders/s | ratio |
|---|---|---|
| N=3, P=1 (old) | 107-131 | 1.0x |
| N=2, P=2 (partitioned) | 172-231 | 1.6-1.9x |

Root cause, isolated not assumed: `route_` packed 4 unpadded `SymbolRoute` (16 bytes) per cache line. `submit()` writes `localCounter` every order, P producers on adjacent shard ids ping-pong that line per order. Reverted `alignas(64)` on `SymbolRoute`, reran N=2,P=2: collapsed to 160-170 M/s, same as baseline. Restored. Padding fix is most of the win, partitioning alone just unlocks the extra core.

Checked, not a confound: per-destination feed order (~10-15% effect elsewhere) doesn't move N=2,P=2, each producer's slice is 1 symbol there, so `feedOnce`/`feedOncePerDestination` are identical code paths. 3 runs each, overlapping ranges, no separation.

## Ingestion scaling: shards per producer

How many shards can 1 producer thread feed before it becomes the bottleneck. Swept N:P ratio across core budgets 2-5, same box, 3 runs/config:

| shards/producer (R) | config | M orders/s/core |
|---|---|---|
| 1 | N=1,P=1 / N=2,P=2 | 43-66 |
| 1.5 | N=3,P=2 | 29-35 |
| 2 | N=2,P=1 | 37-44 |
| 3 | N=3,P=1 | 27-38 |
| 4 | N=4,P=1 | 16-28 |

R=1 wins. R>=1.5 roughly halves throughput/core. Cause: a producer's own submit() cost was inferred here (~110-140 M orders/s ceiling per thread, from the P=1 table above, flat regardless of shard count it feeds), later measured directly and precisely by the producer-only harness (round-robin: 202-217 M orders/s, see "Producer throughput: batch-submit API" below): still flat regardless of shard count, still close to a single shard's own matching capacity (~150-180 M orders/s solo), the inferred number was just an underestimate from a noisier measurement. Feeding a 2nd shard from the same producer doesn't add capacity, just splits the same ceiling.

Rule for ingestion: 1 producer thread per shard. Do not consolidate shards onto fewer producers to save threads, it costs more throughput than the thread saves.

## Ingestion scaling: producers per shard

Inverse question: does feeding 1 shard from 2+ producer threads raise its throughput past what 1 producer alone gets. Required new capability, `shard.h` did not support it: each shard's queue was strictly SPSC, 1 producer max. Added multi-lane shards, each lane its own SPSC queue, 1 producer per lane, the shard's worker drains all lanes round-robin. `ShardedExchange::addLaneToShard()`, symbols placed on a lane via `registerSymbolOnShard(symbol, shardId, laneId)`. `bench_sharded.cpp`'s new "pipeline, per-shard" table: 1 shard, P producer threads, each its own lane + own symbol.

3 runs, 1 shard, P producers:

| producers (P) | M orders/s (total) |
|---|---|
| 1 | 151-189 |
| 2 | 121-124 |
| 3 | 127-132 |
| 4 | 153-159 |

P=1 wins or ties every other row. P=2/P=3 measurably worse (more lanes to poll each `run()` iteration, most empty most of the time). P=4 partially recovers but never clearly beats P=1.

Answer: 1. A shard is 1 physical core running 1 matching loop, serial regardless of inbound lane count. Matching throughput is bounded by that core's own compute, not by how many producers feed it. Extra producers per shard: no upside, real downside (lane-scan overhead), 3+ producer threads burned for nothing here.

Combined rule: producer:shard ratio should be 1:1. Not more shards per producer (previous section), not more producers per shard (this one).

## Producer throughput: Command layout, and fixing the measurement itself

First problem: there was no way to measure producer cost alone. Every pipeline table times producer+matcher+drain together (`t0 -> producers run -> join -> exch.stop() -> t1`), so a pipeline number is `max(producer rate, matcher rate)` plus drain, never producer rate by itself. The earlier Command-union A/B (`~5%, 1 outlier`) was run against that number, explaining the noise: on any run where the matcher happened to bind, a producer-side change is invisible by construction.

Fix: `bench_sharded.cpp`'s new "producer-only" table. `exch.start()` is never called, so nothing drains concurrently: this times pure `submit()`/`cancel()` enqueue, no cross-core traffic, no matcher competing for the number. Same preload-off-the-clock trick matching-only already uses, run in reverse. 40 replays, bounded under `kQueueCapacity` (fits ~58) so `publish()` never blocks on a consumer that isn't running.

Bug found building this: an early version looped many replays without calling `resetSymbol()` between them (the untimed cleanup path doesn't need it, or so it looked). Result: orders pile up across replays with no consumer ever processing them, `OrderBook`'s fixed-size arena (no bounds check, by design, see Engine section above) overflows, corrupts adjacent heap memory. Segfault came from `Shard::run()` reading a garbage `bookId` off a queue slot nowhere near where it was written. Fixed: `resetSymbol()` between every replay, same pattern every other benchmark here already used. `test` and every sweep's execution-count assert still pass, so the fix didn't just move the corruption elsewhere.

Producer-only, 4 runs, steady around 4.9-5.0 ns/order (~200 M orders/s):

| run | ns/order | M orders/s |
|---|---|---|
| 1-4 | 4.92-5.46 | 183-203 |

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

`bench_engine` (matching engine alone), 4 interleaved runs each: wide 308-348 M orders/s, shrunk 298-332 M orders/s. No consistent winner, noise-level. Expected: the engine's own arena already used `uint32_t` internally, so this change only touches the API-boundary struct, not the matching hot path itself.

Net: real, modest win on the producer side (~4%), no effect (positive or negative) on the engine side. Both measured, neither assumed.

## Producer throughput: batch-submit API, done

`ShardedExchange::submitBatch(symbolId, orders, count, outIds = nullptr)`: 1 `SymbolRoute` lookup for N orders instead of N. `submit()` loads `r.shard`/`r.laneId`/`r.bookId` from `route_[symbolId]` on every single call; a caller submitting a run of orders for the same symbol pays that load N times for no reason. `outIds` optional: skips filling an id array for callers that don't need synchronous ids back.

Standalone micro-benchmark, Add-only orders from the feed (17894 orders, isolates this from `cancel()`'s separate unbatched path), 1 exch, 30 replays, 5 runs:

| path | run | ns/order | M orders/s |
|---|---|---|---|
| unbatched, `submit()` per order | 1 | 2.39 | 418.4 |
| unbatched, `submit()` per order | 2 | 1.94 | 515.5 |
| unbatched, `submit()` per order | 3 | 1.95 | 512.8 |
| unbatched, `submit()` per order | 4 | 2.06 | 485.4 |
| unbatched, `submit()` per order | 5 | 1.96 | 510.2 |
| batched, `submitBatch()` | 1 | 1.61 | 621.1 |
| batched, `submitBatch()` | 2 | 1.60 | 625.0 |
| batched, `submitBatch()` | 3 | 1.54 | 649.4 |
| batched, `submitBatch()` | 4 | 1.63 | 613.5 |
| batched, `submitBatch()` | 5 | 1.63 | 613.5 |

Batched ahead 5/5 on the idealized micro-benchmark (17894-order single batch, no cancels). Real feed doesn't look like that: average consecutive-add run is 2.01 orders, max 17 (measured directly off `raw_feed`, cancels interleaved break every run). Wired `submitBatch()` into `bench_sharded.cpp` for real to check whether the micro-benchmark's win survives at the real feed's actual run length: `feedSymbolBatched()` scans the real feed, groups each consecutive run of adds into 1 `submitBatch()` call, calls `cancel()` individually per cancel (no batch API for cancels, and a run can't cross one: the feed expects that cancel processed before the orders after it).

Producer-only table, 3 modes, same feed, same 40 replays, 8 interleaved runs:

| mode | ns/order (8 runs) | M orders/s (8 runs) |
|---|---|---|
| round-robin, `submit()`/`cancel()` | 4.61, 4.75, 4.76, 4.80, 4.90, 4.94, 4.76, 4.74 | 202-217 |
| per-destination, `submit()`/`cancel()` (unbatched) | 3.05, 3.07, 3.15, 3.16, 3.17, 3.25, 3.54, 3.89 | 257-327 |
| batched, `submitBatch()` + `cancel()` | 4.02, 4.02, 4.04, 4.08, 4.11, 4.17, 5.36 (1 outlier) | 187-249 |

Batched beats round-robin (4.0-4.2 ns vs 4.6-4.9 ns) but loses to unbatched per-destination (3.1-3.9 ns), the opposite of what the micro-benchmark predicted. `test`: 14/14 pass. `bench_sharded`: no execution-count mismatches, all 3 modes.

Per-destination and round-robin should be identical code for this benchmark (1 symbol, so both reduce to `for i in 0..n: submit(symbolIds[0], raw_feed[i])`), but aren't: 3.05-3.89 ns vs 4.61-4.94 ns is too large and too consistent to be noise. Not confirmed via `perf`, but the shape fits a compiler-codegen difference: per-destination's outer-loop-over-symbols structure gives LTO+inlining a single, provably-unchanging `symbolId` across the whole inner loop, likely letting it hoist the `route_[symbolId]` load out of the loop entirely on its own, the same thing `submitBatch()` does by hand. `feedSymbolBatched()`'s explicit run-boundary scan (`while(j<n && raw_feed[j].price!=0) ++j`) then costs more than the hand-amortized lookup saves, at this feed's 2.01-order average run length: real overhead, no offsetting win to pay for it once the compiler had already solved the problem for free.

Conclusion: `submitBatch()` is real and correct, but not a win for this feed's shape, where per-destination submission order already lets the compiler do the amortization on its own. It should still be a win in a setting the compiler can't optimize around: a real caller passing `symbolId` at runtime, decoded per-message from a wire format, where the compiler has no way to prove it's loop-invariant, so hand-amortizing the lookup would matter again. That's not testable without the ingestion module (TODO item 4).

Other levers, not yet tried: fire-and-forget submit for callers that don't need the synchronous id back (already free under LTO when the return value is unused, confirmed via `objdump`, so this one may already be a non-issue for real callers, `submitBatch`'s `outIds = nullptr` covers the batch case too).

## DPDK: not the fix for the pipeline ceiling

DPDK wins on kernel-bypass NIC RX, poll-mode driver, RSS fan-out. No RX path here to bypass: `score_feed.h` is a static array. Confirmed the actual ceiling before the partitioned-producer fix above was `ShardedExchange::submit()`'s fixed per-call cost (3 separate `vector` subscripts + a `unique_ptr` indirection), not thread count: collapsed into 1 `SymbolRoute` struct, 1 lookup, 1 line. That helped the constant, not the O(N) serial-producer shape; the partitioned-producer fix above is what actually broke the shape.

DPDK re-enters once a real wire feed exists: ITCH/FIX decode cost per order would dwarf enqueue overhead, becomes an ingestion-module question then, see TODO.

## TODO

1. **Measurement environment**: sd still the largest term in official score. `isolcpus`+`nohz_full`+`irqaffinity`, `RLIMIT_RTPRIO` (needs sudo, not on this box).
2. **Timer overhead**: ~40% of mean batch latency is `clock_gettime`. `QC_TIMER=tsc` already helps, off by default for score comparability.
3. **Reassess `submitBatch()` against a real caller**: wired into `bench_sharded.cpp` and measured against the real feed, not just the idealized micro-benchmark, no win there (see Producer throughput section above): per-destination's unbatched loop already lets the compiler hoist the `SymbolRoute` lookup on its own for a compile-time-visible `symbolId`. Open question until the ingestion module exists: does that hoist still happen when `symbolId` is decoded at runtime, not loop-invariant to the compiler.
4. **Ingestion module**: wire-protocol decode, replaces `score_feed.h`'s static array.
5. **DPDK module**: kernel-bypass RX, RSS fan-out. Blocked on ingestion.
6. **Multi-VM sharding**: 1 `ShardedExchange`/VM, disjoint symbols, trades SPSC hop for network hop. Only worth it past single-host core count.
7. **Real MPSC queue for shard ingress**: only useful once traffic can't be presplit ahead of the shard layer. Revisit if a real NIC's queue count doesn't line up with shard count.
8. **Engine micro-work**: smallest lever left. Cache misses already 0.02/order.
