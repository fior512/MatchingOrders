# Performance

Box for every number: AMD Ryzen 5 7600X (Zen 4), cpu governor `powersave`, single machine.
Every table names its protocol.

| protocol | definition |
|---|---|
| FULL | `scripts/run_challenge.py`: 10 perf runs + 1 audit run per scenario, median M msgs/s, seed 23, 1,996,097 messages per run |
| SCREEN | 3 `harness --mode perf` runs per cell, median, loop order scenario then run then variant, only VALID runs counted |
| TUNE | 2 `harness --mode perf` runs per cell, interleaved |
| MICRO | `top_search_bench 2 7`: cpu 2, 7 reps, 65536 queries per pass, 16 passes, key range 262144, skew alpha 2.23 |
| INSTR | `meb_adapter_root_range_stats.so` (`-DOB_TOP_STATS`), 1 process per scenario, bid and ask index counters summed |
| COMPARE | `compare_book` and `compare_e2e`, cpu 2, 3 runs, median of the 3 run medians |
| PROFILE | `perf record -F 4999 -g` on `harness --mode perf`, baseline engine |
| AB | `harness --mode perf`, 5 runs per cell, old and new `.so` alternating, median, raw min and max kept |

Scenarios: `static`, `normal`, `swing-25`, `swing-40`, `flash-crash`.
Worst is the lowest scenario median.

## Full challenge

Protocol FULL, one session, engines run back to back, 2026-12-11 20:56 to 21:14, governor `powersave`, idle box.
Engine = default `build/meb_adapter.so` at `5620ebd`, every scenario VALID with hash PASS and audit PASS for every engine.

| engine | static | normal | swing-25 | swing-40 | flash-crash | worst |
|---|---|---|---|---|---|---|
| this repo (`bitmap3`) | 31.70 +- 1.33 | 32.06 +- 0.98 | 31.05 +- 1.34 | 31.22 +- 0.51 | 30.54 +- 0.56 | 30.54 (flash-crash) |
| lcv3 | 19.96 +- 0.62 | 16.99 +- 0.13 | 16.85 +- 0.26 | 17.22 +- 0.66 | 17.49 +- 0.48 | 16.85 (swing-25) |
| llc993 | 19.51 +- 0.61 | 14.94 +- 1.40 | 14.24 +- 0.16 | 14.73 +- 0.09 | 15.48 +- 1.19 | 14.24 (swing-25) |
| cpp_orderbook | 14.07 +- 0.05 | 13.37 +- 0.12 | 13.34 +- 0.11 | 13.43 +- 0.18 | 13.68 +- 0.18 | 13.34 (swing-25) |
| cpptrader | 13.36 +- 0.59 | 12.26 +- 0.11 | 12.27 +- 0.06 | 13.73 +- 0.46 | 14.35 +- 0.47 | 12.26 (normal) |

Separate row, ASYMMETRIC (engine owned report ring, no comparator supplies a transport), `build/meb_adapter_transport.so`, same session:

| engine | static | normal | swing-25 | swing-40 | flash-crash | worst |
|---|---|---|---|---|---|---|
| this repo + custom transport | 55.36 +- 0.68 | 51.06 +- 0.76 | 49.06 +- 1.08 | 49.46 +- 1.41 | 47.42 +- 2.99 | 47.42 (flash-crash) |

Values are median +- sd over 10 runs.
Trades per scenario, identical for every engine: 827, 62474, 66908, 68803, 70178.
Raw: `step5_ours.txt`, `step5_lcv3.txt`, `step5_llc993.txt`, `step5_cpp_orderbook.txt`, `step5_cpptrader.txt`, `step5_ours_transport.txt`, `step5_header.txt` (scratchpad, not tracked).

Previous FULL session, this repo before the native move:

| engine | static | normal | swing-25 | swing-40 | flash-crash | worst |
|---|---|---|---|---|---|---|
| this repo (`bitmap3`) | 19.53 +- 0.10 | 17.30 +- 0.20 | 17.02 +- 0.07 | 17.07 +- 0.62 | 17.07 +- 0.18 | 17.02 (swing-25) |
| llc993 | 19.60 +- 0.19 | 14.98 +- 0.22 | 14.29 +- 0.99 | 14.77 +- 1.08 | 15.69 +- 0.37 | 14.29 (swing-25) |
| cpp_orderbook | 14.11 +- 0.07 | 13.38 +- 0.70 | 13.34 +- 0.07 | 13.45 +- 0.15 | 13.70 +- 0.71 | 13.34 (swing-25) |
| cpptrader | 13.35 +- 0.06 | 12.27 +- 0.11 | 12.34 +- 0.11 | 12.64 +- 0.41 | 13.04 +- 0.10 | 12.27 (normal) |

Earlier FULL session, engine before the LevelIndex refactor (flat tick walk), plus comparators:

| engine | static | normal | swing-25 | swing-40 | flash-crash | worst | verdict |
|---|---|---|---|---|---|---|---|
| this repo, flat tick walk | 19.94 | 8.98 | 1.46 | 0.85 | 0.50 | 0.50 | VALID |
| hroptatyr_clob | 5.59 | 6.00 | 5.81 | 6.04 | 6.26 | 5.59 | VALID |
| liquibook | 0.065 | 6.53 | 4.39 | 7.58 | 4.76 | 0.065 | VALID |
| quantcup upstream | 14.29 | 12.32 | 2.02 | 1.18 | 0.70 | n/a | INVALID on static, normal |
| geseq | 5.19 | 2.73 | 4.32 | 4.34 | 4.43 | n/a | INVALID on all 5 |

INVALID: audit probes took more than a quarter of the timed window (`docs/ANTI_CHEAT.md` of the benchmark).

## (a) Level index variants

Selected at compile time with `-DOB_LEVEL_INDEX=<variant>`, default `bitmap3` (`engine/order_book.h`).

### Mechanism

| item | implicit membership (`flat_scan`) | tracked membership (all others) |
|---|---|---|
| level record | `PlainLevel`, 8 bytes: head, tail | `CountedLevel`, 16 bytes: head, tail, live, pad |
| live count | none | orders with `size_ != 0` in the level |
| index content | upper bound `best_key` | exactly the levels with `live != 0` |
| `slot_[id]` | absent | `price` with ask bit 31, 4 bytes per order, finds the level on cancel |
| cancel | `size_[id] = 0`, entry stays linked | `size_[id] = 0`, `live` decrement, `Erase(key)` at 0 |
| `Next(levels, limit_key)` | walks `best_key` down tick by tick over levels with `head == 0` | equals `Max()` |
| `BestBid`, `BestAsk` | scan from `best_key` down with `levelHasLive` | `KeyOf(Max())` |

| item | detail |
|---|---|
| key flip | bid key = price, ask key = `kMaxPrice - price`, best level = largest key on both sides, key 0 = no level |
| index API | `Reset`, `Insert(key)`, `Erase(key)`, `Max()`, `Next<side>(levels, limit_key)` |
| crossing | `Execute<c_side>` loops while `Next >= limit_key` |
| instantiation | `BasicOrderBook<LevelIndex>` template, all variants compiled in `engine/order_book.cpp` |

### Structures

| variant | structure | Max | Next | Insert | Erase | `sizeof` book (bytes) | where it fits |
|---|---|---|---|---|---|---|---|
| `flat_scan` | one `best_key` upper bound | read `best_key` | tick walk over empty levels | `max(best_key, key)` | none | 52,194,324 | highest `static` among variants (19.72), lowest `swing` and `flash-crash` |
| `bitmap3` | 3 level bitmap of 64 bit words: `l2` 1 word, `l1` 64, `l0` 4096 | 3 dependent loads, 3 `lzcnt` | `Max` | 3 word ORs | clear `l0` bit, clear `l1` and `l2` bits when the word empties | 56,455,208 | highest worst in the SCREEN (16.79) |
| `sorted_vector` | ascending `uint32` keys, best at the end | `keys[count - 1]` | `Max` | gallop from the end, `memmove` | gallop from the end, `memmove` | 58,485,780 | worst 16.68 in the SCREEN |
| `root_range` | 2 level B+tree, blocks of 32 sorted keys, top array of block minimums searched with `TopSearch::linear` | last key of last block | `Max` | `FindTop`, rank in block, `memmove`, split when full | rank in block, `memmove`, merge with a neighbour when both hold at most 16 keys | 65,827,008 | static 17.78, worst 10.59 in the SCREEN |
| `rbtree` | `std::set<uint32_t>` | `rbegin` | `Max` | `insert` | `erase` | 56,388,728 plus heap nodes | worst 9.39 in the SCREEN |
| `root_eytzinger`, `root_eytzinger_prefetch`, `root_tern_global`, `root_tern_subtree`, `root_tern_global_branchy`, `root_stree16` | `root_range` with another `TopSearch` | as `root_range` | `Max` | as `root_range` | as `root_range` | `root_eytzinger` 67,138,112, `root_stree16` 65,866,432, others not measured | section (b) |

### Results: SCREEN

SCREEN, M msgs/s, `baseline` is the engine before the refactor, all runs VALID (non VALID runs: 0).

| variant | static | normal | swing-25 | swing-40 | flash-crash | worst |
|---|---|---|---|---|---|---|
| baseline | 19.98 | 11.60 | 1.81 | 1.05 | 0.63 | 0.63 |
| flat_scan | 19.72 | 14.81 | 3.95 | 2.51 | 1.55 | 1.55 |
| bitmap3 | 19.52 | 17.18 | 16.79 | 16.93 | 16.87 | 16.79 |
| sorted_vector | 19.70 | 16.96 | 16.68 | 16.78 | 16.81 | 16.68 |
| root_range | 17.78 | 14.93 | 14.60 | 14.23 | 10.59 | 10.59 |
| rbtree | 18.12 | 14.53 | 14.00 | 13.85 | 9.39 | 9.39 |

SCREEN per run values, run 1 / run 2 / run 3:

| variant (r1/r2/r3) | static | normal | swing-25 | swing-40 | flash-crash |
|---|---|---|---|---|---|
| baseline | 19.93/19.98/20.12 | 11.56/11.64/11.60 | 1.85/1.81/1.81 | 1.06/1.05/1.05 | 0.63/0.63/0.51 |
| flat_scan | 19.72/20.11/19.66 | 14.77/14.92/14.81 | 4.11/3.95/3.94 | 2.51/2.52/2.49 | 1.55/1.59/0.97 |
| bitmap3 | 19.52/19.53/19.49 | 17.28/17.05/17.18 | 16.62/16.79/16.91 | 16.93/16.99/16.85 | 16.87/18.09/11.56 |
| sorted_vector | 19.50/19.70/19.75 | 16.94/16.96/17.08 | 16.58/16.68/16.70 | 16.84/16.78/16.67 | 16.93/16.81/12.30 |
| root_range | 17.95/17.78/17.58 | 14.62/14.93/14.97 | 14.04/14.60/14.69 | 13.92/14.23/14.48 | 14.45/10.59/9.99 |
| rbtree | 18.12/18.10/18.14 | 14.58/13.24/14.53 | 13.91/14.12/14.00 | 13.85/13.62/13.92 | 13.80/9.29/9.39 |

`flash-crash` ran last in the SCREEN, every variant except `baseline` slowed in run 2 or 3:

| variant | run 1 | run 2 | run 3 |
|---|---|---|---|
| baseline | 0.63 | 0.63 | 0.51 |
| flat_scan | 1.55 | 1.59 | 0.97 |
| bitmap3 | 16.87 | 18.09 | 11.56 |
| sorted_vector | 16.93 | 16.81 | 12.30 |
| root_range | 14.45 | 10.59 | 9.99 |
| rbtree | 13.80 | 9.29 | 9.39 |

Re-run of the slowed variants after the SCREEN: `bitmap3` 12.2 to 12.5, `root_range` 10.1 to 10.5, `rbtree` 9.6 to 10.3, against 16.9, 14.4, 13.8 in run 1.

### Kept or not

| variant | kept | why |
|---|---|---|
| `flat_scan` | yes, default | exact reference for `level_index_test`, fastest on `static` |
| `bitmap3` | yes, selectable | highest worst in the SCREEN |
| `sorted_vector` | yes, selectable | within 0.11 of `bitmap3` worst in the SCREEN |
| `root_range` | yes, selectable | base of the 7 top search variants |
| `rbtree` | yes, selectable | `std::set` reference |

### Profile finding: tick walk

PROFILE, baseline engine, scenario `flash-crash`, harness run VALID at 0.63 M msgs/s.

| symbol | share of samples |
|---|---|
| `OB::OrderBook::limit` | 45.33% |
| harness `drainer_main` (consumer spin) | 43.91% |
| harness `dflt_drain` | 2.45% |
| `sha256_transform` | 1.98% |

| finding | value |
|---|---|
| samples in the two empty level walk loops (buy `13d6` to `14b8`, sell `1589` to `1668`) | 99.7% of `limit()` samples |
| loop stores | `movq $0,(%rax)`: head and tail zeroed in every empty level crossed |
| loop registers | `p` and the level pointer spilled to the stack, `incl 0x8(%rsp)` |
| action | `Next` replaced by an exact index (tracked variants) |

### root_range block size

TUNE, `root_range` (`TopSearch::linear`), M msgs/s, run 1 / run 2.

| block size | normal | swing-40 | flash-crash | kept |
|---|---|---|---|---|
| 16 | 16.21 / 15.18 | 14.53 / 14.59 | 14.75 / 14.75 | no |
| 32 | 15.16 / 15.06 | 14.43 / 14.52 | 14.36 / 14.64 | yes (`OB_ROOT_BLOCK_SIZE` 32) |
| 64 | 14.32 / 14.63 | 14.07 / 14.14 | 13.78 / 14.23 | no |
| 128 | 14.02 / 14.16 | 13.92 / 13.81 | 14.03 / 13.60 | no |

## (b) Top search variants for root_range

`root_range` keeps block minimums in a sorted array `top_min`.
`TopSearch` selects the structure that finds the last block with min <= key.
Contract: `Build(sorted, count)`, `Find(sorted, key)`, `SetMin(rank, key)`.
`OB_ROOT_BLOCK_SIZE` default 32, keys `uint32`, 16 lanes per `LeCount16` (one AVX-512 compare when available).

### Layouts

| variant | layout |
|---|---|
| `linear` | no structure, compare every padded lane of `top_min`, count keys <= key |
| `eytzinger` | implicit BST in BFS order, perfect tree padded with `TOP_EMPTY`, branchless descent, `rank_of_slot` and `slot_of_rank` tables |
| `eytzinger_prefetch` | `eytzinger` plus `__builtin_prefetch(keys + 16 * slot)` per level (first of the 16 slots 4 levels below) |
| `tern_global` | leaves of 16 keys, up to 4 ternary stages (2 pivots, 2 compares plus add) then binary levels, each stage and level its own BFS array, leaf = `LeCount16` on `sorted` |
| `tern_subtree` | ternary stages, then one blocked `[binary pivots, 16 key leaves]` per ternary child, leaf keys copied from `sorted` |
| `tern_global_branchy` | `tern_global` layout, node child pick by branches instead of compares plus add |
| `stree16` | 17 ary static B tree, node = 16 pivots = one vector, child = `LeCount16` of the node |

`Build` runs when `block_count` changes, `SetMin` when a block minimum changes.

### Instrumentation: block_count per scenario

INSTR, `root_range`, `-DOB_TOP_STATS`, `block_count` sampled at each `FindTop`.

| scenario | insert | erase | find | rebuild | set_min | split | merge | block_count avg | block_count max |
|---|---|---|---|---|---|---|---|---|---|
| static | 10735 | 10649 | 21333 | 53 | 759 | 2 | 0 | 1.50 | 2 |
| normal | 983798 | 983479 | 1967066 | 225 | 1103 | 14 | 0 | 6.79 | 11 |
| swing-25 | 1102913 | 1101536 | 2203622 | 893 | 1202 | 65 | 0 | 18.78 | 54 |
| swing-40 | 1123612 | 1122592 | 2244801 | 1454 | 1209 | 49 | 0 | 13.21 | 40 |
| flash-crash | 1131677 | 1131283 | 2260553 | 2425 | 1211 | 18 | 0 | 5.08 | 16 |

`block_count` histogram, buckets by bit width of `block_count`, value = `find` count:

| scenario | 1 | 2 to 3 | 4 to 7 | 8 to 15 | 16 to 31 | 32 to 63 |
|---|---|---|---|---|---|---|
| static | 10569 | 10764 | 0 | 0 | 0 | 0 |
| normal | 48373 | 173976 | 931235 | 813482 | 0 | 0 |
| swing-25 | 147029 | 231537 | 388678 | 537507 | 267513 | 631358 |
| swing-40 | 188749 | 334943 | 684299 | 279814 | 453173 | 303823 |
| flash-crash | 501285 | 675831 | 494931 | 584639 | 3867 | 0 |

`level_index_test` (release), largest `block_count` reached by the fuzz:

| seed | pattern | max keys | max `block_count` |
|---|---|---|---|
| 1 | 1 | 34584 | 1583 |
| 2 | 2 | 12976 | 601 |
| 3 | 0 | 75708 | 3606 |

### Microbench

MICRO, ns per query (throughput = independent queries, latency = dependent chain), column = number of keys N.

Throughput, uniform keys:

| variant \ N keys | 16 | 64 | 256 | 1024 | 4096 | 16384 | 65536 |
|---|---|---|---|---|---|---|---|
| linear | 1.16 | 2.52 | 7.46 | 26.68 | 107.46 | 420.97 | 1687.89 |
| eytzinger | 3.00 | 4.34 | 5.83 | 7.44 | 9.35 | 11.97 | 16.14 |
| eytzinger_prefetch | 3.45 | 5.10 | 6.90 | 9.19 | 11.28 | 13.71 | 16.31 |
| tern_global | 0.93 | 2.02 | 2.75 | 4.62 | 5.72 | 7.73 | 10.32 |
| tern_subtree | 1.49 | 2.60 | 3.59 | 5.27 | 6.25 | 8.19 | 10.17 |
| tern_global_branchy | 0.94 | 5.95 | 9.10 | 14.23 | 17.15 | 22.29 | 27.76 |
| stree16 | 0.74 | 1.64 | 1.63 | 2.61 | 2.61 | 4.24 | 4.51 |

Throughput, skewed keys:

| variant \ N keys | 16 | 64 | 256 | 1024 | 4096 | 16384 | 65536 |
|---|---|---|---|---|---|---|---|
| linear | 1.16 | 2.52 | 7.49 | 26.41 | 106.58 | 421.12 | 1688.19 |
| eytzinger | 2.98 | 4.34 | 5.83 | 7.45 | 9.29 | 11.43 | 13.67 |
| eytzinger_prefetch | 3.44 | 5.08 | 6.90 | 9.17 | 11.24 | 14.17 | 16.46 |
| tern_global | 0.94 | 2.06 | 2.83 | 4.63 | 5.73 | 7.42 | 9.52 |
| tern_subtree | 1.47 | 2.61 | 3.49 | 5.28 | 6.22 | 7.97 | 9.59 |
| tern_global_branchy | 0.94 | 2.02 | 2.72 | 3.59 | 4.03 | 4.90 | 5.88 |
| stree16 | 0.75 | 1.64 | 1.63 | 2.60 | 2.60 | 3.99 | 4.09 |

Latency, uniform keys:

| variant \ N keys | 16 | 64 | 256 | 1024 | 4096 | 16384 | 65536 |
|---|---|---|---|---|---|---|---|
| linear | 6.51 | 8.15 | 14.18 | 29.43 | 112.33 | 430.39 | 1708.34 |
| eytzinger | 9.92 | 13.22 | 16.54 | 19.84 | 23.84 | 32.01 | 42.31 |
| eytzinger_prefetch | 9.92 | 13.23 | 16.53 | 20.17 | 24.51 | 28.92 | 34.46 |
| tern_global | 3.67 | 7.16 | 9.19 | 13.04 | 15.08 | 19.95 | 24.92 |
| tern_subtree | 3.67 | 8.28 | 10.31 | 13.98 | 16.00 | 20.67 | 24.91 |
| tern_global_branchy | 3.77 | 9.30 | 12.19 | 16.92 | 19.95 | 26.05 | 31.99 |
| stree16 | 3.69 | 7.48 | 7.48 | 11.32 | 11.29 | 16.42 | 17.95 |

Latency, skewed keys:

| variant \ N keys | 16 | 64 | 256 | 1024 | 4096 | 16384 | 65536 |
|---|---|---|---|---|---|---|---|
| linear | 6.47 | 8.24 | 14.12 | 29.49 | 111.78 | 430.44 | 1710.15 |
| eytzinger | 9.92 | 13.22 | 16.53 | 19.85 | 23.16 | 26.58 | 30.18 |
| eytzinger_prefetch | 9.92 | 13.22 | 16.53 | 19.84 | 23.31 | 27.52 | 31.06 |
| tern_global | 3.67 | 7.16 | 9.18 | 13.04 | 15.07 | 18.74 | 22.47 |
| tern_subtree | 3.67 | 8.28 | 10.28 | 13.99 | 16.02 | 19.28 | 22.60 |
| tern_global_branchy | 3.77 | 5.45 | 7.23 | 7.80 | 8.10 | 8.83 | 9.63 |
| stree16 | 3.69 | 7.48 | 7.48 | 11.31 | 11.30 | 15.20 | 15.20 |

Rebuild (`Build`), ns:

| variant \ N keys | 16 | 64 | 256 | 1024 | 4096 | 16384 | 65536 |
|---|---|---|---|---|---|---|---|
| linear | 0.21 | 0.21 | 0.21 | 0.23 | 0.47 | 1.25 | 5.00 |
| eytzinger | 16.70 | 58.17 | 234.33 | 940.48 | 3917.38 | 16005.12 | 64443.00 |
| eytzinger_prefetch | 16.15 | 58.35 | 234.51 | 941.18 | 3914.88 | 15937.62 | 65145.50 |
| tern_global | 0.18 | 3.49 | 9.38 | 47.03 | 136.88 | 610.06 | 2737.50 |
| tern_subtree | 4.59 | 20.63 | 70.85 | 267.23 | 1062.05 | 4048.19 | 16112.50 |
| tern_global_branchy | 0.18 | 3.49 | 9.19 | 47.77 | 137.20 | 602.50 | 2722.50 |
| stree16 | 0.37 | 6.06 | 6.99 | 81.57 | 89.69 | 1514.38 | 1890.25 |

`SetMin`, ns:

| variant \ N keys | 16 | 64 | 256 | 1024 | 4096 | 16384 | 65536 |
|---|---|---|---|---|---|---|---|
| linear | 0.10 | 0.10 | 0.10 | 0.09 | 0.09 | 0.09 | 0.09 |
| eytzinger | 0.35 | 0.35 | 0.36 | 0.35 | 0.55 | 1.02 | 1.17 |
| eytzinger_prefetch | 0.36 | 0.37 | 0.37 | 0.39 | 0.56 | 1.02 | 1.19 |
| tern_global | 0.66 | 0.66 | 0.65 | 0.65 | 0.66 | 0.66 | 0.66 |
| tern_subtree | 0.86 | 0.81 | 0.86 | 0.87 | 0.95 | 1.03 | 1.10 |
| tern_global_branchy | 0.46 | 0.46 | 0.46 | 0.45 | 0.46 | 0.46 | 0.46 |
| stree16 | 0.63 | 0.69 | 0.65 | 0.72 | 0.72 | 0.78 | 0.71 |

### Results: SCREEN on the full engine

SCREEN, `harness --mode perf`, so2 binaries (all conformant), M msgs/s, median of 3, all runs VALID.
`bitmap3` is the reference row.

| variant | static | normal | swing-25 | swing-40 | flash-crash | worst |
|---|---|---|---|---|---|---|
| bitmap3 | 19.49 | 17.00 | 17.01 | 17.00 | 17.02 | 17.00 |
| root_range | 17.79 | 14.58 | 14.65 | 14.53 | 14.57 | 14.53 |
| root_eytzinger | 18.19 | 14.94 | 14.68 | 14.69 | 14.67 | 14.67 |
| root_eytzinger_prefetch | 18.15 | 15.13 | 14.58 | 14.53 | 14.62 | 14.53 |
| root_tern_global | 18.07 | 14.74 | 14.55 | 14.52 | 14.52 | 14.52 |
| root_tern_subtree | 18.10 | 14.83 | 14.60 | 14.43 | 14.47 | 14.43 |
| root_tern_global_branchy | 17.96 | 15.12 | 14.64 | 14.57 | 14.48 | 14.48 |
| root_stree16 | 18.17 | 14.99 | 14.59 | 14.69 | 14.74 | 14.59 |

Per run values, run 1 / run 2 / run 3:

| variant (r1/r2/r3) | static | normal | swing-25 | swing-40 | flash-crash |
|---|---|---|---|---|---|
| bitmap3 | 19.21/19.52/19.49 | 17.00/17.08/16.95 | 17.11/16.99/17.01 | 17.00/17.00/16.64 | 17.05/17.02/16.98 |
| root_range | 16.23/18.03/17.79 | 14.58/14.93/14.53 | 14.65/14.62/14.65 | 14.53/14.53/14.55 | 14.57/14.41/14.57 |
| root_eytzinger | 18.23/17.94/18.19 | 14.94/14.90/15.00 | 14.68/14.72/14.67 | 14.73/14.69/14.12 | 14.68/14.27/14.67 |
| root_eytzinger_prefetch | 18.01/18.15/18.31 | 15.14/15.13/14.81 | 14.58/14.70/14.56 | 14.53/14.47/14.62 | 14.62/14.65/14.51 |
| root_tern_global | 18.07/18.06/18.16 | 14.74/14.96/13.62 | 14.60/14.52/14.55 | 14.52/14.50/14.55 | 14.55/14.27/14.52 |
| root_tern_subtree | 18.10/18.11/18.10 | 14.83/14.31/14.95 | 14.60/14.58/14.61 | 14.39/14.59/14.43 | 14.55/14.47/14.42 |
| root_tern_global_branchy | 17.77/17.96/18.10 | 15.13/15.12/15.01 | 14.72/14.64/14.49 | 14.70/14.13/14.57 | 14.68/13.80/14.48 |
| root_stree16 | 18.32/17.91/18.17 | 13.88/14.99/15.05 | 14.48/14.62/14.59 | 14.69/14.74/14.26 | 14.76/14.68/14.74 |

### Kept or not

| variant | kept | result |
|---|---|---|
| `linear` (`root_range`) | yes | worst 14.53 |
| `eytzinger` | yes, selectable | worst 14.67 |
| `eytzinger_prefetch` | yes, selectable | worst 14.53 |
| `tern_global` | yes, selectable | worst 14.52 |
| `tern_subtree` | yes, selectable | worst 14.43 |
| `tern_global_branchy` | yes, selectable | worst 14.48 |
| `stree16` | yes, selectable | worst 14.59 |

All 7 `root_*` worst values lie between 14.43 and 14.67, `bitmap3` is 17.00.
`root_range` flash-crash is 14.57 here and 10.59 in the section (a) SCREEN, the two screens ran at different times.
Largest `block_count` in INSTR is 54 (`swing-25`), average 1.50 to 18.78.

## (c) Engine changes still in the code

| change | why | result | kept | where it fits |
|---|---|---|---|---|
| 7 `std::vector` order arena to fixed arrays (`size_`, `trader_`, `next_`) | compiler could not prove stores do not alias vector headers, base pointers reloaded in the match loop | not remeasured | yes | `engine/order_book.h` |
| price level `head` and `tail` merged into one 8 byte record | both written together per price, 8 consecutive levels share a cache line | not remeasured | yes | `PlainLevel`, `CountedLevel` |
| touched level array plus counter, `initialize()` resets touched levels only | skip bounds check on the resting path, skip zeroing the whole ladder | not remeasured | yes | `SideLadder::touched`, `resetLadder` |
| `t_size` to `uint32_t`, `t_side` to `uint8_t` | match the arena element types, fewer bytes per order | `t_order` 24 bytes to 16 bytes with the old u16 price, 20 bytes now (`sizeof`) | yes | `engine/types.h` |
| opt in `OrderBook::setSelfTradeCheck()`, `nullptr` default | unconditional check breaks same trader crosses in `harness/test.cpp` | hook unset in `compare/` and `meb/`, correctness in `self_trade_test` PASS | yes | `engine/order_book.h` |
| `t_price` u16 to u32, ladder 65536 to 262144 ticks, usable [1, 262142] | meb price grid starts at 33,504 ticks, case `wide_in_domain_price_ceiling` probes a price near the domain ceiling | conformance 34/34, `query_test` PASS, `compare_test` `wide_price` ok, level array 2 MB per side (`flat_scan`) | yes | `engine/constants.h` |
| fills at the resting (maker) price | benchmark prices every trade at the maker | conformance `taker_price_both_directions` PASS, `compare_test` `maker_price_buy` and `maker_price_sell` ok | yes | `Execute`, `executeTrade` |
| `BestBid`, `BestAsk`, `DepthAt` queries | benchmark state audit probes the book | audit 192/192, `query_test` PASS | yes | `engine/engine.h` |
| per level live count, index of live levels, `slot_[id]` | tick walk was 99.7% of `limit()` in the PROFILE | section (a) SCREEN | yes, for tracked variants | `BasicOrderBook<LevelIndex>` |
| book as `BasicOrderBook<LevelIndex>` template, variant per `.so` | one compile time variant per build, no runtime dispatch | 11 variants conformant | yes | `engine/order_book.h`, `meb/CMakeLists.txt` |
| `kMaxNumOrders` 2,000,000 per book, legacy path only after id recycling | gateway order count never resets and exhausted the previous 101000 in about 10 s at real load | about 197 s runway at that load, `sizeof` book 52 to 67 MB | yes | `engine/constants.h` |
| `kMaxLiveOrders` 65535, used by `compare/` only | exclude books whose live count exceeds the compare model | `compare_*` excludes such symbols | yes | `engine/constants.h` |
| native path: `order_flow.h`, `client_map.h`, `order_book_impl.h`, `Sink::Emit` reports | IOC, client id map, reports and rejects are engine work, adapter only forwards | section (g) | yes | `engine/` |
| `ClientMap` sized from `max_live_count` (default `kMaxLiveOrders`), `failLoud` on overflow, on a resting duplicate client id, on a full arena | the previous residual `cancel_ack` and entry overwrite hid a lost or orphaned order | AB neutral, `native_ops_test` `fail loud` cases PASS | yes | `engine/client_map.h`, `engine/order_book_impl.h` |

## (d) Head to head against liquibook

### Protocol

| item | detail |
|---|---|
| input | `testdata/itch_sample.bin`, first 50 MB of the 2019-08-30 NASDAQ ITCH 5.0 day, 4,370,635 messages, symbols ranked by event count, top N kept |
| books | quantcup (`OB::OrderBook`, default variant) and liquibook at `2427613b32f1667abae68a01df6af9ba8270f8e7`, behind one `Adapter` interface, same events in the same order |
| passes | interleaved, 3 warmup, then alternating until at least 10 passes and 2 s of timed work per book |
| statistic | median, p10, p90 over passes (154 to 155 passes `compare_book`, 35 `compare_e2e`) |
| untimed | book and fill sink reset before every pass, fill hash check after every timed pass |
| build | Release `-O3 -flto`, pinned with `sched_setaffinity`, cpu 2 |
| `compare_book` timed region | `apply(adapter, event)` over the 64 prebuilt streams, metric = pass ns / event count |
| `compare_e2e` timed region | decode, locate to book, ref to order map (same open addressing `RefMap` for both books), book call, metric = 4,370,635 / pass time |
| gate | per symbol rolling hash over each fill (price, qty), fill count, share count, identical for both books, mismatch exits 1 |

| ITCH message | event |
|---|---|
| A, F | add |
| D | cancel |
| X | full cancel of the order |
| U | cancel plus add on the same side |
| E, C on a resting order | taker: opposite side IOC order, size min(executed, remaining), price = resting price (E) or the C price |
| P and all other types | ignored |

Taker = add, then cancel of the unfilled remainder.

### Results: COMPARE, engine before the price widening

`compare_book`: book only, top 64 symbols, 2,802,777 events, median of 3 run medians.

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

p10 and p90 are from the run that holds the median.

| benchmark | events | taker events | fills | shares | gate hash |
|---|---|---|---|---|---|
| `compare_book` | 2,802,777 (1,402,398 add, 1,397,845 cancel) | 2534 (0.090%) | 2534 | 670456 | `0x9ba475243075e4a3` |
| `compare_e2e` | 1,247,393 (623,927 add, 622,376 cancel) | 1090 (0.087%) | 1090 | 231922 | `0x8e2f54fd0a325bb3` |

### After the price widening

| item | value |
|---|---|
| `compare_book` quantcup ns/event | 4.619, single value, no log file, run count and p10 and p90 not recorded |
| liquibook, `compare_e2e`, gate hashes | not recorded, gate hash differs from the table above |
| `compare_test` | 8 cases ok |

### Limits

| limit | detail |
|---|---|
| few trades | takers are 0.090% of `compare_book` events and 0.087% of `compare_e2e` events |
| mostly adds and cancels | sample is mostly pre market, results measure add and cancel more than matching |
| price range | table above: engine domain was [1, 65534]: 3 adds skipped in `compare_book`, 0 in `compare_e2e`, dependent events dropped |
| IOC | engine has no IOC, taker is add then cancel of the leftover, same for both books |
| X | full cancel, partial cancel not modeled |
| memory | `compare_e2e` runs 16 symbols, 52 MB per book (`flat_scan`) |
| one box | single CPU model, single core, single file |

## (e) Correctness gates

| gate | scope | result |
|---|---|---|
| `test` | QuantCup harness | 14/14, release and Debug ASan UBSan |
| `query_test` | maker price, wide prices, `BestBid`, `BestAsk`, `DepthAt` | PASS, release and Debug ASan UBSan |
| `self_trade_test` | opt in hook | PASS, release and Debug ASan UBSan |
| `compare_test` | 8 hand built cases | ok, release and Debug ASan UBSan |
| `level_index_test` | fuzz 6 seeds x 3 spreads, 300k ops, every variant vs `flat_scan`, plus `KeyIndex` vs `std::set` and `TopSearch` vs `upper_bound` | PASS, release and Debug ASan UBSan assert |
| `conformance_check.py` | 34 report cases, 33 state cases | all 11 variants CONFORMANT |
| harness `--mode audit` | `flash-crash`, 5 variants | VALID, 192/192 state checks per variant |

`level_index_test` planted bug check (separate build dir, reverted, files compared with the pre plant copies):

| planted bug | caught by | result |
|---|---|---|
| `EytzingerTop::Find` returns `PredIdx(rank_of_slot[slot] + (slot > 4))` | top stage, keyindex stage | `FAIL top eytzinger N=4 build Find(202002) ref=1 got=2`, 8 failures, exit 1 |
| `Stree16Top::Build` level loop `leaf_total *= 1` | watchdog | `no progress for 10s in stree16 seed=17 op=0`, exit 2 |
| `TernBinTop::ChooseSplit` missing `++tern_levels` | top stage | `FAIL top tern_global N=33 build Find(122936) ref=16 got=15`, also `tern_subtree`, `tern_global_branchy` |
| `RootRange::CloseTop` without `RebuildTop` | keyindex stage | `FAIL root_eytzinger keyindex op=127048 FindTop(234653) ref=693 got=694`, also `root_tern_global`, `root_stree16` |
| same bug, book streams only (`--book-only`) | none | release build segfaults in `Erase` `memmove` (`ASSUME` violated), no divergence line |

## (f) Where the gain comes from

Tables of this section were measured on the adapter before the native move (`3ac8d5e`): `order_slots` layer in the adapter, reports built by the adapter.
Section (g) has the engine after the move.

Protocol: proxy `.so` dlopens the engine and counts the matcher thread with `perf_event_open`, user mode, window = first `engine_on_*` call to `engine_flush`, audit probes excluded, median of 3, no multiplexing.
Zen 4 has no LLC events, cache columns use `ls_any_fills_from_sys`.
Null transport = harness `push` replaced by a counting no-op, runs INVALID, attribution only.
Raw: `perf_gain_analysis.txt` (scratchpad, not tracked).

### lcv3 on this box

| item | value |
|---|---|
| source | lc-lukaszczerwinski/public at `f956a09`, built with its meb `build.sh`, `-O3 -march=native`, no ARM stand-in needed |
| static | 18.5 M/s, VALID |
| normal | 17.2 to 17.3 M/s, VALID |
| swing-25 | 17.1 M/s, VALID |
| protocol | direct harness runs, not FULL |

lcv3 ties this repo on this box.
The published 9.25 is Graviton4.

### Counters per message, normal

| engine | M/s | cycles | instr | IPC | branches | br miss | L1D miss | L2 fill | L3 fill | DRAM fill | cycles, null transport |
|---|---|---|---|---|---|---|---|---|---|---|---|
| this repo | 17.26 | 224 | 136 | 0.61 | 23.9 | 0.24 | 5.2 | 2.0 | 1.38 | 0.41 | 72 |
| lcv3 | 17.18 | 279 | 292 | 1.05 | 69 | 1.43 | 6.7 | 2.4 | 2.45 | 0.30 | 131 |
| llc993 | 15.05 | 317 | 753 | 2.38 | 130 | 1.34 | 6.0 | 3.3 | 1.18 | 0.00 | 225 |
| cpp_orderbook | 13.29 | 359 | 427 | 1.19 | 92 | 1.06 | 6.4 | 2.8 | 1.68 | 0.35 | 180 |

This repo runs in 2 regimes: about 20.7 M/s (224 cycles per message) and about 17.2 M/s (about 270).
The table row is the fast regime.
Page faults in the window: 1308 for this repo, 36 to 354 for the others.

### Counters per message, swing-25

| engine | M/s | cycles | instr | IPC | br miss | L1D miss | cycles, null transport |
|---|---|---|---|---|---|---|---|
| this repo | 16.94 | 225 | 136 | 0.60 | 0.24 | 5.2 | 88 |
| lcv3 | 16.94 | 290 | 303 | 1.05 | 1.35 | 6.6 | 134 |
| llc993 | 14.16 | 336 | 846 | 2.52 | 1.39 | 5.5 | 246 |
| cpp_orderbook | 13.12 | 364 | 454 | 1.25 | 0.98 | 6.3 | 184 |

### Time split per message, normal (flat profile, `perf record -F 20000`, matcher thread)

| engine | engine + adapter ns | harness `dflt_push` ns | share of window in push |
|---|---|---|---|
| this repo | 13.8 | 44.5 | 76% |
| lcv3 | 17.6 | 40.3 | 70% |
| cpp_orderbook | 37.7 | 40.7 | 52% |
| llc993 | 42.9 plus libc alloc | 13.3 | 24% |

`dflt_push` stalls: 61% of its samples after the 16 B load of the caller built report, 14% after the consumer index load, 13% on the first 16 B store.
Zen 4 `stli_other` is about 17 per message higher with the real transport than with the null one, highest for this repo.

### Hot spots

| engine | hot spot | source |
|---|---|---|
| this repo | `engine_on_new_order` entry, PLT and call overhead | `meb/adapter.cpp:208` |
| this repo | `engine_on_cancel`, 31% on the adapter `order_slots[id]` load, random access in 32 MB | `meb/adapter.cpp:228` |
| this repo | `Execute`, loads of `size_[id]`, `next_[id]`, bitmap `l0` OR | `engine/order_book.cpp:138`, `engine/level_index.h:123` |
| lcv3 | treap find and erase, `IntrusiveTreapNode` pointer chase | lcv3 adapter, inlined |
| llc993 | `DirectOrderBook::insert_order`, `hashbrown` insert, `BTreeMap` insert and remove | `core/orderbook/direct.rs` |
| cpp_orderbook | `PriceLevel::append` rbtree search, `OrderBook::cancelOrder` | cpp_orderbook source |

### Data structures

| | this repo | lcv3 | llc993 | cpp_orderbook |
|---|---|---|---|---|
| price level lookup | flat `level[2^18]` plus 3 level bitmap | treap, 56 B level nodes | `BTreeMap<i64, usize>` | boost intrusive rbtree |
| order lookup on cancel | adapter `order_slots[id]` then engine `slot_` | adapter `g_slot_id[id]` | `AHashMap`, probed twice | chained Fibonacci hash |
| bytes per order | 16 engine + 16 adapter slot + 20 prebuilt | 40 + adapter vectors | 104 + about 16 hash | 64 + 24 hash node |
| allocation | static arrays, bump ids | fixed pool | growable slab | object pool |
| FIFO | singly linked `next_[]`, lazy cancel | intrusive list | doubly linked list | boost intrusive list |
| dependent loads, add | about 0 | treap walk | B tree walk + hash insert | rbtree walk + hash insert |
| dependent loads, cancel | about 3 | slot + treap erase | 2 hash probes + 104 B slab entry | bucket + node + order |

### Ablations of this repo (direct harness, interleaved, median of 5)

| variant | normal | swing-25 | verdict |
|---|---|---|---|
| shipped | 17.21 | 17.05 | VALID |
| prebuild off | 16.22 | 16.00 | VALID |
| LTO off | 16.69 | 16.25 | VALID |
| `-march=x86-64-v3` | 17.19 | 17.04 | VALID |
| generic x86-64 | 17.21 | 16.90 | VALID |
| `-fno-stack-protector -fcf-protection=none -fno-plt` | 17.52 | 17.17 | VALID |
| all build flag changes combined | 17.57 | 17.27 | VALID |
| `flat_scan` index | 14.83 | 3.93 | VALID |
| report built with 4 x 16 B stores | about 18.6 | not run | VALID |
| non trade acks skipped | 38.33 | 37.50 | INVALID, attribution only |

### Factors

| factor | measured effect |
|---|---|
| fewer instructions and branches per message | 136 instr vs 292 to 753, 0.24 br miss vs 1.0 to 1.4, engine + adapter 13.8 ns vs 17.6 to 42.9 |
| flat level array + `bitmap3` | swing-25 16.9 vs 3.9 M/s with `flat_scan` |
| untimed prebuild | about 6% |
| LTO | about 3% |
| harness report push | 76% of this repo's window, caps the lead over llc993 at 1.15x on normal |
| 4 x 16 B report stores | done, section (g) |
| build hardening flags off | mixed, not kept, section (g) |
| open: adapter `order_slots` layer | hottest load of the cancel path, duplicate of engine `slot_` |
| page faults | prefault tried, not kept, section (g) |

## (g) Native engine path

Commit `00e5d41` moves IOC, the client id map, report building, cancel and modify rejects from `meb/adapter.cpp` into `engine/`.
The adapter forwards `engine_on_*` to `OrderBook::NewOrder`, `Cancel`, `Modify` and copies each `OB::Report` into `me_report_t`.

Protocol AB, old = `3ac8d5e` adapter, new = `00e5d41`, M msgs/s:

| scenario | old | new | gain |
|---|---|---|---|
| normal | 17.17 | 23.78 | +38% |
| swing-25 | 16.82 | 22.16 | +32% |
| flash-crash | 16.85 | 22.31 | +32% |

Baseline of `00e5d41`, 1 run per scenario (`harness --mode perf`), governor `powersave`, idle box:

| scenario | M msgs/s | verdict |
|---|---|---|
| static | 25.44 | VALID |
| normal | 24.79 | VALID |
| swing-25 | 23.71 | VALID |
| swing-40 | 24.08 | VALID |
| flash-crash | 23.16 | VALID |

Raw: `step0_baseline.txt` (scratchpad, not tracked).
Max live resting orders per scenario (instrumented copy): static 41,788, normal 5,502, swing-25 2,577, swing-40 1,422, flash-crash 499, all under `kMaxLiveOrders` 65535.
Raw: `step1_maxlive.txt`.

`failLoud` change, protocol AB, old = `00e5d41`, new = `8149dd6`, M msgs/s median (min to max):

| scenario | old | new | verdict |
|---|---|---|---|
| static | 24.41 (23.00 to 24.58) | 24.43 (19.79 to 24.58) | VALID |
| normal | 23.51 (21.74 to 24.04) | 23.52 (22.98 to 23.88) | VALID |
| swing-25 | 23.02 (22.22 to 23.35) | 23.56 (22.17 to 23.69) | VALID |
| swing-40 | 22.34 (16.70 to 23.43) | 23.14 (23.07 to 23.57) | VALID |
| flash-crash | 23.05 (20.38 to 23.33) | 22.85 (22.55 to 23.56) | VALID |

Result: within run spread, no cost from the capacity checks.
Raw: `step1_ab.txt`.

Same session re-measure, protocol AB, old = `3ac8d5e` adapter built in a scratch dir with the `meb/CMakeLists.txt` flags, new = `8149dd6`, M msgs/s median (min to max):

| scenario | old | new | gain | verdict |
|---|---|---|---|---|
| static | 19.43 (19.40 to 19.61) | 23.81 (22.73 to 24.57) | +23% | VALID |
| normal | 17.21 (17.15 to 17.27) | 23.76 (23.51 to 24.07) | +38% | VALID |
| swing-25 | 16.99 (16.73 to 17.08) | 23.06 (22.79 to 23.46) | +36% | VALID |
| swing-40 | 17.00 (16.94 to 17.09) | 23.39 (23.08 to 23.62) | +38% | VALID |
| flash-crash | 16.95 (16.75 to 16.99) | 23.35 (22.81 to 23.56) | +38% | VALID |

Raw: `step3_ab.txt`.

Split of the gain into native features and `Emit` codegen:

| item | finding |
|---|---|
| old report build | `emitAck` and `execution()` already assign fields into a local `me_report_t` and push by reference, `objdump -d` of the old `.so`: the 2 `memcpy` calls are `std::vector` reallocation, none in the report path |
| `Emit` codegen split | 0 by construction, the old adapter has no memcpy report to replace, no separate build made |
| not separable | the gain is the move itself: no `order_slots` layer (32 MB random access on cancel), 1 callback per fill instead of 2 `execution()` calls, no taker and maker bookkeeping in the adapter, native IOC without `cancel(engine_id)` |
| per item split | not measured, needs per item reimplementation of the old adapter |

### Build of each engine in the harness

Read from `third_party/meb/additional_references/*/build.sh` and `nm -D` of the built `.so`.

| engine | build | LTO | `engine_prebuild` | `engine_on_batch` | `engine_get_transport` |
|---|---|---|---|---|---|
| this repo | `-std=c++17 -O3 -DNDEBUG -flto -march=native -fvisibility=hidden`, compiler default hardening | yes | yes | no | no (`meb_adapter_transport.so` only) |
| lcv3 | `g++ -std=c++20 -O3 -march=native -fPIC -shared` | no | yes | no | no |
| cpp_orderbook | `g++ -std=c++20 -O3 -march=native -fPIC -shared` | no | no | yes | no |
| cpptrader | `g++ -std=c++20 -O3 -march=native -fPIC -shared` | no | no | no | no |
| llc993 | `cargo build --release`, `-C target-cpu=native` | no | no | no | no |

Default hardening is the same for every C++ engine here: `g++` on this box defines `__SSP_STRONG__` and `__PIE__`.
Differences that favor this repo: LTO and `-DNDEBUG`.
Prebuild has no effect since the native move (row `engine_prebuild` not exported below).

### Optimization steps

Protocol AB, M msgs/s median, old = previous row state, every run VALID.

| what was tried | why | static | normal | swing-25 | swing-40 | flash-crash | kept | raw |
|---|---|---|---|---|---|---|---|---|
| `Emit` builds `me_report_t` as 4 x 16 B `_mm_storeu_si128` rows, old: zeroed local + field stores | transport copies the report with 16 B loads, narrow stores block store forwarding | 23.61 to 31.70 | 22.77 to 30.33 | 22.77 to 29.33 | 23.05 to 29.63 | 23.42 to 29.13 | yes | `step4a_ab.txt` |
| prefault: `madvise(MADV_POPULATE_WRITE)` on `size_`, `next_`, `slot_`, `client_id_`, both ladders at `engine_init`; window page faults 838 to 545 (`getrusage(RUSAGE_THREAD)`, remaining are harness queue pages and level index) | first touch faults of the arena inside the timed window | 31.54 to 32.40 | 30.61 to 30.58 | 29.53 to 29.64 | 29.58 to 29.77 | 29.10 to 29.25 | no, inside run spread except static (+2.7%, ranges touch) | `step4b_ab.txt`, `step4b_faults.txt` |
| id recycling: `prev_[]` doubly linked FIFO, eager unlink on cancel, LIFO free list of ids, live ids below `kMaxLiveOrders` instead of 1M bump ids | arena touched per message shrinks from about 20 MB of id space to the live set, no dead entries walked by the matcher | 31.48 to 33.11 | 30.25 to 31.68 | 29.33 to 30.97 | 29.37 to 31.08 | 29.23 to 30.24 | yes | `step4c_ab.txt` |
| flags `-fno-stack-protector -fcf-protection=none -fno-plt` on the default adapter, non headline variant (comparators keep the compiler defaults, so the default build stays) | removes default hardening | 32.88 to 33.70 | 30.64 to 32.77 | 31.14 to 31.07 | 31.00 to 31.94 | 30.33 to 29.31 | no, mixed sign, not a default | `step4d_ab.txt` |
| `engine_prebuild` not exported, `engine_on_*` marshal the `Order` inline (scratch build) | prebuild is optional in the API, only lcv3 of the comparators exports it | 32.78 to 32.40 | 32.22 to 32.29 | 32.83 to 32.40 | 30.59 to 30.36 | 31.08 to 31.97 | no change, default keeps prebuild | `step4f_ab.txt` |
| `meb_adapter_transport.so`: `engine_get_transport` returns an engine owned SPSC ring (64 B slots, head published every 16 reports), `RingSink` stores the 4 rows into the slot | harness queue push is the largest part of the window, ASYMMETRIC: no comparator supplies a transport | 33.38 to 52.98 | 32.01 to 51.78 | 31.12 to 48.67 | 31.17 to 48.04 | 30.93 to 47.98 | separate target only, never the default | `step4e_ab.txt` |

## Reproduce

| item | command or path |
|---|---|
| adapter per variant | `build/meb_adapter_<variant>.so`, built by `add_meb_adapter` in `meb/CMakeLists.txt` |
| root_range counters | `build/meb_adapter_root_range_stats.so` (`-DOB_TOP_STATS`) |
| comparators of the earlier FULL session | `bash additional_references/<name>_adapter/build.sh` for `hroptatyr_clob`, `geseq` in `third_party/meb` |
| ITCH sample | `curl -r 0-52428800 -o testdata/itch_sample.gz "https://emi.nasdaq.com/ITCH/Nasdaq%20ITCH/08302019.NASDAQ_ITCH50.gz" && zcat testdata/itch_sample.gz > testdata/itch_sample.bin` |
| liquibook for compare_* | `third_party/liquibook` if present, else `FetchContent` at `2427613b32f1667abae68a01df6af9ba8270f8e7` |
| COMPARE | `./build/compare_book testdata/itch_sample.bin 64 2`, `./build/compare_e2e testdata/itch_sample.bin 16 2` |
| MICRO | `./build/top_search_bench 2 7` |
| sanitizer build | `cmake -G Ninja -B build-asan -DCMAKE_BUILD_TYPE=Debug && ninja -C build-asan` |
