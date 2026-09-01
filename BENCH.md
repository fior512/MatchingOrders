# Benchmarks

Overview: [README.md](README.md). Full methodology, every experiment, results: [PERFORMANCE.md](PERFORMANCE.md).

Build: `make` (wraps `cmake -G Ninja -B build && ninja -C build`). Every binary lands in `build/`.

`-DBENCH_NETWORK=OFF` skips every target that opens a real socket (UDP/TCP/DPDK NIC). Useful on a bad link, or to sanity-check the non-network tier alone:

```
cmake -G Ninja -B build -DBENCH_NETWORK=OFF && ninja -C build
```

The generator must match what's already recorded in `build/CMakeCache.txt`. A bare `cmake -B build` (no `-G`) defaults to **Unix Makefiles** and writes a `Makefile`, not `build.ninja` — then `ninja -C build` fails with "No such file or directory". CMake refuses to switch generators in place, so if the dir was ever configured without `-G Ninja`, wipe it first:

```
rm -rf build && cmake -G Ninja -B build -DBENCH_NETWORK=OFF && ninja -C build
```

## Correctness

| target | source | run |
|---|---|---|
| `test` | `harness/test.cpp` | `./build/test` (14/14 expected) |
| `self_trade_test` | `harness/self_trade_test.cpp` | `./build/self_trade_test` (6/6 expected) |
| `gateway_smoketest` [net] | `gateway/gateway_smoketest.cpp` | run `gateway` first, then `./build/gateway_smoketest` (13/13 expected) |

## Matching engine

| target | source | measures | run |
|---|---|---|---|
| `score` | `harness/score.cpp` | official submission score | `./build/score` |
| `bench_engine` | `engine/bench.cpp` | matching only, no I/O | `./build/bench_engine` |
| `liquibook_compare` | `tools/liquibook_compare.cpp` | head-to-head matching, this repo vs liquibook, identical stream from the real ITCH file | ad hoc build, see PERFORMANCE.md "Comparators"; needs `third_party/liquibook`. `./build/liquibook_compare` |
| `latency_bench` | `engine/latency_bench.cpp` | per-call latency, add/cancel/match: single-call discrete tick distribution, timer overhead, and a batched per-order distribution (real spread, not timer-quantized). Results: [PERFORMANCE.md](PERFORMANCE.md#per-order-latency-distribution-measured-shape-confirmed-real-not-noise) | `./build/latency_bench` (`--svg` prints single-call bar geometry, `--dist-svg <path>` writes the batched distribution as 3 SVGs, one per phase) |
| `bench_sharded` | `sharding/bench.cpp` | multi-core scaling, producer/shard ratios | `./build/bench_sharded` |
| `bench_liquidity` | `sharding/liquidity_bench.cpp` | LPT vs hash symbol placement under skewed volume | `./build/bench_liquidity` |
| `bench_mpi` | `sharding/mpi_bench.cpp` | MPI vs shard.h shared-memory design, same box | `mpirun -np <workers+1> ./build/bench_mpi [replays]` |

## Ingestion (ITCH-modeled wire format)

| target | source | measures | run |
|---|---|---|---|
| `bench_ingest` | `ingest/decode_bench.cpp` | decode cost alone, no I/O | `./build/bench_ingest` |
| `bench_ingest_rx` [net] | `ingest/rx_bench.cpp` | RX + decode, real loopback UDP | `./build/bench_ingest_rx` |
| `bench_pipeline` [net] | `ingest/pipeline_bench.cpp` | RX + decode + live match, wired | `./build/bench_pipeline` |
| `bench_itch_real` | `ingest/real_bench.cpp` | decode a real NASDAQ ITCH file | needs `testdata/itch_sample.bin` (gitignored, see PERFORMANCE.md item 9). `./build/bench_itch_real` |
| `bench_parallel_decode` | `ingest/parallel_decode_bench.cpp` | Taskflow vs OpenMP vs raw std::thread, compute-bound decode | `./build/bench_parallel_decode` |
| n/a | `tools/itch_traffic_gen.cpp` | Taskflow vs raw std::thread traffic sender, needs root (`AF_PACKET`) | `sudo ./build/itch_traffic_gen --iface <nic> --dst-mac <mac> --duration 5 --engine taskflow\|raw` |

## DPDK

| target | source | measures | run |
|---|---|---|---|
| `bench_dpdk_ring` | `dpdk/ring.cpp` | DPDK's own software-path cost, no NIC, no network (`net_ring` vdev) | `./build/bench_dpdk_ring` (no sudo, no setup) |
| `bench_dpdk_rx` [net] | `dpdk/rx.cpp` | real NIC RX under DPDK | needs a NIC bound to `vfio-pci` + a 2nd machine sending traffic. See PERFORMANCE.md's DPDK section for the full unblock steps. `sudo ./build/bench_dpdk_rx -l 0-1 -n 4 -a <pci addr> --` |
| n/a | `itch_traffic_gen` | companion sender for `bench_dpdk_rx` | run from a **different** machine on the same L2 segment: `sudo ./itch_traffic_gen --iface <nic> --dst-mac <target NIC MAC> --duration 5` |

Both DPDK targets only build if `libdpdk` is found via `pkg-config`.

## Exchange process (standing, not a one-shot bench)

| target | source | run |
|---|---|---|
| `gateway` [net] | `gateway/gateway.cpp` | `./build/gateway` (TCP order-entry, 4 demo symbols) |
| `bench_gateway_load` [net] | `gateway/load_bench.cpp` | sustained-load client against a running `gateway`, throughput plus New Order to Ack latency percentiles |
| `io_bench_epoll` [net] | `gateway/io_bench_epoll.cpp` | minimal epoll order-entry server, no WAL/risk/matching, drive with `bench_gateway_load` |
| `io_bench_uring` [net] | `gateway/io_bench_uring.cpp` | same, io_uring instead of epoll, needs liburing (found via pkg-config) |
| `io_bench_uring_multishot` [net] | `gateway/io_bench_uring_multishot.cpp` | same, multishot accept/recv, measured slower, see PERFORMANCE.md |

## Durability

| target | source | measures | run |
|---|---|---|---|
| `bench_wal` | `wal/bench.cpp` | WAL throughput cost alone, sync vs no-sync, sweeps batch size | `./build/bench_wal` |

`[net]` = gated by `BENCH_NETWORK` (default `ON`).
