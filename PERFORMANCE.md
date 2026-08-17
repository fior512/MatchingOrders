# Performance notes

Box: AMD Ryzen 5 7600X, 6C/12T, Zen 4, performance governor, no isolcpus, no nohz_full. Numbers vary 10-20% run to run here, noisy sandbox, not code. Ratios (old vs new, N shards vs 1) are stable, trust those over absolute ns.

## Summary

| metric | before | after |
|---|---|---|
| official score `0.5*(mean+sd)` | 80.53 | 44-52 (trimmed 41-46) |
| mean batch latency, 10 orders, full pipeline | 111 ns | 65-70 ns |
| engine alone (`bench_engine`) | 5.9 ns/order | 3.3 ns/order (~300M/s) |
| instructions/order | 51.6 | 32.6 |
| cycles/order | 31.0 | 17.3 |
| cache-misses/order | 0.173 | 0.020 |
| test suite | 14/14 | 14/14, unchanged |

Verification: interleaved old/new A/B, 3+ runs each. Differential replay (hash of every execution report + order id, 3 replays): same hash old vs new, `executions=101322 hash=926d2a9b04e44780`.

## Engine: vector -> static array

| | old | new |
|---|---|---|
| order arena | 7 `std::vector` (size_, trader_, next_, bid/ask head/tail/touched) | fixed static arrays, 1 arena |
| price level head/tail | separate fields | interleaved, 1 8-byte `Level` struct |
| touched-list | `vector::push_back`, capacity check/order | array + counter |

Cause of old cache-miss rate (0.173/order, 2.2MB working set that should not miss): 7 independently heap-allocated backing stores. 1 FIFO hop touched 3 non-adjacent buffers (`size_`/`trader_`/`next_`) plus vector's own `_M_start` indirection.

| metric | delta |
|---|---|
| cache-misses/order | -88% |
| cycles/order | -44% |
| instructions/order | -37% |
| branch-misses/order | -50% |
| IPC | +13% (1.66 -> 1.88) |

Cycles falling faster than instructions + IPC rising = memory-stall removal, not code trimming. Counterexample to "SoA always beats AoS": `size_`/`trader_`/`next_` read per-id together, so 1 interleaved arena wins.

## score.cpp: 3 harness bugs, not engine bugs

| # | bug | cost | fix |
|---|---|---|---|
| 1 | producer pinned to last-online CPU (SMT sibling of a core eating ~40M interrupts/sec); consumer pinned to CPU 0 (default unbound-IRQ target) | both threads on the noisiest cores available | `cpu_topology.h`: rank physical cores by `/proc/interrupts` load, hand out quietest 2, 1 thread/core, never CPU 0's core |
| 2 | idle producer polls `sleep_for(100us)` | re-arms hrtimer ~10k/s on neighbor core, whole measured region | park on condition variable |
| 3 | 14 MB latency-sample vector faulted in during timed loop | 1 page fault = 1,081,840 ns outlier, ~810ns sd alone; took 1 run's score 56 -> 440, byte-identical matching code | pre-touch before timing starts |

111ns original mean batch latency breakdown: engine ~52%, `clock_gettime` (2 calls/batch) ~27%, SPSC drain ~21%. Engine was the largest line item even before any fix, not a rounding error next to harness noise.

`score` extras: p50/p90/p99/p99.9/p99.99 percentiles, 99.9%-trimmed score, `QC_TIMER=tsc` (rdtsc instead of clock_gettime, ~15ns/call less overhead, off by default so the official number stays comparable). `mlockall`/`SCHED_FIFO` attempted, degrade with a note if the environment refuses.

## PMR: checked, not needed

Hot path has 0 allocations already, fixed static arrays, sized once, never resized. Nothing left for PMR to remove. Confirmed unnecessary, not skipped on assumption.

## Bitset level scanning: checked, made things worse

Implemented for real: `uint64_t occ[1024]` per side, `__builtin_ctzll`/`clzll` jump-to-next-occupied instead of `++p`/`--p`. Differential-hash verified byte-identical, then A/B'd, 3 runs each:

| metric | plain walk | ctz jump | delta |
|---|---|---|---|
| ns/order | 3.1 | 4.3 | +38% |
| cycles/order | 16.2 | 22.6 | +40% |
| instructions/order | 34.4 | 46.6 | +35% |
| branch-misses/order | 0.23 | 0.41 | +80% |

Slower on every axis. Feed clusters 48 price levels in a narrow window; `askMin_`/`bidMax_` persist across calls at the tightest bound reached, so plain walk almost never crosses more than 0-1 empty levels. Bitset adds a word load + ctz/clz + branch to solve a problem (long empty-level runs) this feed does not have. Would win on a sparse book / wide price range. Not this feed.

## Sharding: engines scale, one producer does not

`shard.h`: N Shards, each a physical-core-pinned worker thread (same `cpu_topology.h` ranking) owning 1 command queue + 1 `OrderBook`/symbol routed to it. Queue: `spsc_queue.h` batch ring, 256-command producer batches, unbatched 1-message-at-a-time tried first, ~4x cost/order vs the engine itself, same per-message cross-core tax score.cpp's original harness paid.

`bench_sharded` measures 2 things separately:

| mode | what's timed | result |
|---|---|---|
| matching-only | queue preloaded before clock starts; pure `limit()`/`cancel()`, no enqueue cost | near-linear 1-4 shards, ~150-160 M/s/core (~2x/3x/4x aggregate at 2/3/4 shards). 5 shards inconsistent, `pick_cpus(5)` claims every non-CPU-0 core, nothing quiet left for producer/main thread |
| pipeline | 1 producer thread feeds all shards, realistic end-to-end | flat, ~110-170 M/s regardless of N, producer's own enqueue cost is the bottleneck once N>1 |

`shard.h`'s contract: exactly 1 producer thread, matching each queue's SPSC contract. Real pipeline scaling needs more producer threads (each owning a disjoint shard subset) or a real MPSC queue. Neither implemented.

2 bugs found building this:

| # | bug | symptom | fix |
|---|---|---|---|
| 1 | 1 shared `std::atomic` trade counter across shards in `execution()` | every shard's trades serialize on 1 cache line regardless of matching independence; matching-only table looked completely flat | per-shard single-writer counter, `shard.h`'s `t_currentShard` thread-local |
| 2 | `registerSymbol()` hash collision + matching-only bench's preload-before-start mode | 1 shard's queued volume overflows capacity before any consumer runs; `Shard::flush()`'s retry-until-space loop spins forever | `registerSymbolOnShard()`: explicit placement, sidesteps the hash |

## Is DPDK the fix for the pipeline ceiling? No.

Checked, not assumed. DPDK's win: kernel-bypass NIC RX, poll-mode driver, RSS fan-out to lcores. No RX path here to bypass, `score_feed.h` is a static in-memory array. Cannot move a number that has nothing to do with a NIC.

Diagnosis: pipeline table shows total orders growing linearly with shard count while wall time grows too, per-order producer cost roughly constant, not backpressure from matchers (each individually sustains 130-160 M/s while pipeline delivers only ~130-170 M/s combined). Points at fixed per-call cost in `ShardedExchange::submit()`, not thread count.

`submit()` was 3 separate `std::vector` subscripts (`symbolShard_[id]`, `symbolBook_[id]`, `localCounter_[id]`) + a `shards_[shardId] -> unique_ptr -> Shard` indirection/order, same vector-of-fields pattern the engine rewrite removed, reintroduced 1 layer up. Fix: collapsed into 1 `SymbolRoute{Shard*, bookId, localCounter}` struct/symbol, 1 lookup, 1 cache line, `Shard*` cached directly.

Also tested: per-destination feed order (whole feed to shard 0, then shard 1, ...) vs round-robin (1 order to each shard in turn, churning `localBatch_` working sets every order). Real but secondary: ~10-15%.

Neither changed the shape. Single-shard throughput moved up modestly (kept), aggregate-across-shard-counts stayed flat. Expected: 1 thread submitting for N destinations is inherently serial in N regardless of per-call cost. Cutting per-call cost helps the constant, not the O(N) growth. Only fix: more producer threads, each owning a disjoint shard subset. DPDK re-enters the picture only with a real wire feed, where ITCH/FIX decode cost per order dwarfs this section's few-ns enqueue overhead.

## What is left, expected-value order

1. sd is still the largest term in the official score. Machine state, not
   code: isolcpus + nohz_full + irqaffinity on measurement cores, plus
   RLIMIT_RTPRIO.
2. Timer overhead ~40% of mean batch latency. `QC_TIMER=tsc` lowers it,
   off by default to keep the official score comparable.
3. Shrink `t_order` 24 -> 16 bytes (`t_size` -> uint32_t, `t_side` ->
   uint8_t). Cuts cross-core SPSC traffic ~1/3.
4. More producer threads for the sharded pipeline, if multi-core
   throughput (not just multi-core matching) is needed, see DPDK
   section above.
5. Engine micro-work: smallest lever left on this feed. Cache misses
   already 0.02/order.
