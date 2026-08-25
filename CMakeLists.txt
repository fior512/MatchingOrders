cmake_minimum_required (VERSION 3.10)
project (ORDERBOOK)

# Every module folder on 1 flat include path: keeps every #include "x.h"
# working unchanged regardless of which folder the includer lives in,
# since no 2 header basenames collide across folders (checked at the
# reorg that introduced this - see BENCH.md).
include_directories(
  include
  engine
  harness
  sharding
  ingest
  gateway
  wal
  dpdk
)

# BENCH_NETWORK=OFF builds only the benches that never touch a socket
# (matching-only, decode-only, in-process DPDK ring) - useful on a flaky
# link, or to sanity-check the non-network tier compiles/runs in
# isolation. Default ON: everything builds, same as before this option
# existed.
option(BENCH_NETWORK "Build benches/binaries that use real sockets (UDP/TCP/DPDK NIC)" ON)

# Initialize CXXFLAGS.
# bench.h uses `if constexpr`, so we need C++17.
# score.cpp uses std::thread for the SPSC feed producer.
if(NOT CMAKE_BUILD_TYPE)
  set(CMAKE_BUILD_TYPE Release)
endif()

set(CMAKE_CXX_FLAGS "-Wall -Wno-missing-braces -std=c++17 -pthread")
if(CMAKE_BUILD_TYPE STREQUAL "Debug")
  # Sanitizer build: -DCMAKE_BUILD_TYPE=Debug. No -flto here - ASan/UBSan
  # and LTO don't mix, and a real execution() (test's, unlike the
  # benches') needs to survive intact for the checks to mean anything.
  # This binary's shape differs from `score`'s (no LTO), so its numbers
  # never get compared to the benchmark ones, only used for correctness.
  set(CMAKE_CXX_FLAGS "${CMAKE_CXX_FLAGS} -fsanitize=address,undefined -fno-omit-frame-pointer -g -O1")
  set(CMAKE_EXE_LINKER_FLAGS "${CMAKE_EXE_LINKER_FLAGS} -fsanitize=address,undefined")
else()
  # -flto: cross-TU inlining (limit -> get() -> OrderBook::limit). Big win
  # in the benchmark: execution() is a no-op there, so LTO removes the
  # whole execution-report path. The test binary's real execution() is
  # preserved (called from a real callback, not provably dead).
  set(CMAKE_CXX_FLAGS "${CMAKE_CXX_FLAGS} -flto")
endif()

set(TEST_SRCS engine/order_book.cpp engine/engine.cpp harness/test.cpp)
# OrderBook::setSelfTradeCheck() correctness, exercised directly against
# OB::OrderBook (not routed through engine.h's required API - the hook
# isn't part of the QuantCup contract). See PERFORMANCE.md item 8.
set(SELF_TRADE_TEST_SRCS engine/order_book.cpp harness/self_trade_test.cpp)
set(SCORE_SRCS engine/order_book.cpp engine/engine.cpp harness/score.cpp)
# Engine-only harness: no SPSC, no per-batch timer. Iterate against this when
# optimizing the matching engine; `score` stays the submission number.
set(BENCH_SRCS engine/order_book.cpp engine/engine.cpp engine/bench.cpp)
set(LATENCY_BENCH_SRCS engine/order_book.cpp engine/latency_bench.cpp)
# Multi-core scaling harness: shard.h's ShardedExchange over N physical
# cores. order_book.cpp is all this needs from the engine, shard.h talks
# to OrderBook directly, not through engine.cpp's single global instance.
set(BENCH_SHARDED_SRCS engine/order_book.cpp sharding/bench.cpp)
# Weighted (LPT) vs hash symbol placement under skewed per-symbol volume.
# See shard.h's registerSymbolsWeighted() and PERFORMANCE.md.
set(BENCH_LIQUIDITY_SRCS engine/order_book.cpp sharding/liquidity_bench.cpp)
# MPI vs shard.h's shared-memory design, same box first (MPI's real fit is
# multi-machine, see PERFORMANCE.md's "Multi-VM sharding" TODO item).
find_package(MPI QUIET)
set(BENCH_MPI_SRCS engine/order_book.cpp sharding/mpi_bench.cpp)
# Decode-only harness: no engine, no queue. Answers whether wire-protocol
# decode cost dwarfs enqueue cost, before an ingestion module exists.
set(BENCH_INGEST_SRCS ingest/decode_bench.cpp)
# RX/syscall amortization harness: real loopback UDP, sweeps
# messages-per-datagram. Never touches score.cpp/test.cpp.
set(BENCH_INGEST_RX_SRCS ingest/rx_bench.cpp)
# End-to-end: real loopback UDP -> decode -> real matching engine, wired
# together. Never touches score.cpp/test.cpp.
set(BENCH_PIPELINE_SRCS engine/order_book.cpp ingest/pipeline_bench.cpp)
# Real-ITCH ground truth: decodes an actual NASDAQ ITCH 5.0 file
# (testdata/itch_sample.bin, not checked in), checks itch_wire.h's modeled
# narrower types against it. See item 9, PERFORMANCE.md.
set(BENCH_ITCH_REAL_SRCS ingest/real_bench.cpp)
# Standing exchange process, item 10: TCP order-entry gateway in front of
# the live matching engine, not a benchmark that runs once and exits.
set(GATEWAY_SRCS engine/order_book.cpp gateway/gateway.cpp)
set(GATEWAY_SMOKETEST_SRCS gateway/gateway_smoketest.cpp)
# Durability's own throughput cost, isolated from network/matching. See
# PERFORMANCE.md's WAL section.
set(BENCH_WAL_SRCS wal/bench.cpp)
# Sustained-load client for gateway.cpp: N real TCP connections, max rate,
# fixed duration - what gateway_smoketest.cpp (a fixed correctness
# sequence) can't measure. See PERFORMANCE.md's live-benchmark section.
set(BENCH_GATEWAY_LOAD_SRCS gateway/load_bench.cpp)
# Kernel-bypass RX, item 5: rte_eth_rx_burst against a real NIC bound to
# vfio-pci, same decode/measurement shape as bench_ingest_rx.cpp. Only
# built when libdpdk is available via pkg-config.
find_package(PkgConfig QUIET)
if(PkgConfig_FOUND)
  execute_process(COMMAND pkg-config --cflags libdpdk
                   OUTPUT_VARIABLE DPDK_CFLAGS OUTPUT_STRIP_TRAILING_WHITESPACE
                   ERROR_QUIET)
  execute_process(COMMAND pkg-config --libs libdpdk
                   OUTPUT_VARIABLE DPDK_LIBS OUTPUT_STRIP_TRAILING_WHITESPACE
                   ERROR_QUIET)
endif()
set(BENCH_DPDK_RX_SRCS dpdk/rx.cpp)
# DPDK software-path cost, no NIC/network: net_ring vdev, self-looping
# port, in-process only. Runs unprivileged, no hugepages/root needed.
# Not gated by BENCH_NETWORK: never touches a real socket or NIC.
set(BENCH_DPDK_RING_SRCS dpdk/ring.cpp)
# Traffic sender for bench_dpdk_rx (item 5's DPDK section). N worker
# threads, engine selectable (Taskflow executor or raw std::thread - see
# PERFORMANCE.md, they tie for this long-lived-thread workload), each own
# AF_PACKET socket, pinned to a distinct quiet core (cpu_topology.h).
# Needs root (raw sockets), gated with BENCH_NETWORK like the other
# real-socket binaries.
find_package(Taskflow QUIET)
find_package(OpenMP QUIET)
set(ITCH_TRAFFIC_GEN_SRCS tools/itch_traffic_gen.cpp)
# Same-workload comparator: raw std::thread vs OpenMP vs Taskflow on ITCH
# decode (compute-bound, not link-bound). See PERFORMANCE.md.
set(PARALLEL_DECODE_BENCH_SRCS ingest/parallel_decode_bench.cpp)
# epoll vs io_uring, same minimal order-entry protocol, no WAL/risk-checks/
# matching - isolates the network I/O layer's cost, not the real gateway
# (see gateway/io_bench_epoll.cpp's header comment). Driven by the
# existing bench_gateway_load client, unmodified.
find_package(PkgConfig QUIET)
if(PkgConfig_FOUND)
  pkg_check_modules(URING QUIET liburing)
endif()
set(IO_BENCH_EPOLL_SRCS gateway/io_bench_epoll.cpp)
set(IO_BENCH_URING_SRCS gateway/io_bench_uring.cpp)
# Multishot accept/recv: 1 armed op produces many completions, no rearm
# SQE per event. See gateway/io_bench_uring_multishot.cpp's header comment.
set(IO_BENCH_URING_MULTISHOT_SRCS gateway/io_bench_uring_multishot.cpp)

add_executable(test ${TEST_SRCS})
add_executable(self_trade_test ${SELF_TRADE_TEST_SRCS})
add_executable(score ${SCORE_SRCS})
add_executable(bench_engine ${BENCH_SRCS})
add_executable(latency_bench ${LATENCY_BENCH_SRCS})
add_executable(bench_sharded ${BENCH_SHARDED_SRCS})

if(MPI_FOUND)
  add_executable(bench_mpi ${BENCH_MPI_SRCS})
  target_link_libraries(bench_mpi PRIVATE MPI::MPI_CXX)
else()
  message(STATUS "MPI not found, skipping bench_mpi")
endif()
add_executable(bench_liquidity ${BENCH_LIQUIDITY_SRCS})
target_link_libraries(bench_liquidity pthread)
add_executable(bench_ingest ${BENCH_INGEST_SRCS})
add_executable(bench_itch_real ${BENCH_ITCH_REAL_SRCS})
target_link_libraries(bench_sharded pthread)

if(BENCH_NETWORK)
  add_executable(bench_ingest_rx ${BENCH_INGEST_RX_SRCS})
  add_executable(bench_pipeline ${BENCH_PIPELINE_SRCS})
  add_executable(gateway ${GATEWAY_SRCS})
  add_executable(gateway_smoketest ${GATEWAY_SMOKETEST_SRCS})
  add_executable(bench_gateway_load ${BENCH_GATEWAY_LOAD_SRCS})
  target_link_libraries(bench_gateway_load pthread)
  target_link_libraries(gateway pthread)
  target_link_libraries(bench_ingest_rx pthread)
  target_link_libraries(bench_pipeline pthread)

  if(Taskflow_FOUND)
    add_executable(itch_traffic_gen ${ITCH_TRAFFIC_GEN_SRCS})
    target_link_libraries(itch_traffic_gen PRIVATE Taskflow::Taskflow pthread)
    # Taskflow's installed headers use C++20 concepts/<iterator> facilities;
    # the rest of this repo stays on C++17 (bench.h's if constexpr is all it
    # needs) - override just for this 1 TU rather than raising the whole
    # project's standard for 1 tool binary. -std=c++20 placed after the
    # global -std=c++17 in CXXFLAGS wins (last flag on the command line).
    target_compile_options(itch_traffic_gen PRIVATE -std=c++20)
  else()
    message(STATUS "Taskflow not found via find_package, skipping itch_traffic_gen")
  endif()

  if(Taskflow_FOUND AND OpenMP_CXX_FOUND)
    add_executable(bench_parallel_decode ${PARALLEL_DECODE_BENCH_SRCS})
    target_link_libraries(bench_parallel_decode PRIVATE Taskflow::Taskflow OpenMP::OpenMP_CXX pthread)
    target_compile_options(bench_parallel_decode PRIVATE -std=c++20)
  else()
    message(STATUS "Taskflow and/or OpenMP not found, skipping bench_parallel_decode")
  endif()

  add_executable(io_bench_epoll ${IO_BENCH_EPOLL_SRCS})

  if(URING_FOUND)
    add_executable(io_bench_uring ${IO_BENCH_URING_SRCS})
    target_include_directories(io_bench_uring PRIVATE ${URING_INCLUDE_DIRS})
    target_link_libraries(io_bench_uring PRIVATE ${URING_LIBRARIES})

    add_executable(io_bench_uring_multishot ${IO_BENCH_URING_MULTISHOT_SRCS})
    target_include_directories(io_bench_uring_multishot PRIVATE ${URING_INCLUDE_DIRS})
    target_link_libraries(io_bench_uring_multishot PRIVATE ${URING_LIBRARIES})
  else()
    message(STATUS "liburing not found via pkg-config, skipping io_bench_uring and io_bench_uring_multishot")
  endif()
else()
  message(STATUS "BENCH_NETWORK=OFF: skipping bench_ingest_rx, bench_pipeline, gateway, gateway_smoketest, bench_gateway_load, itch_traffic_gen")
endif()

# WAL benches from disk, not network - not gated by BENCH_NETWORK.
add_executable(bench_wal ${BENCH_WAL_SRCS})

if(DPDK_LIBS)
  separate_arguments(DPDK_CFLAGS_LIST UNIX_COMMAND "${DPDK_CFLAGS}")
  separate_arguments(DPDK_LIBS_LIST UNIX_COMMAND "${DPDK_LIBS}")

  add_executable(bench_dpdk_ring ${BENCH_DPDK_RING_SRCS})
  target_compile_options(bench_dpdk_ring PRIVATE ${DPDK_CFLAGS_LIST})
  target_link_libraries(bench_dpdk_ring PRIVATE ${DPDK_LIBS_LIST} pthread)

  if(BENCH_NETWORK)
    add_executable(bench_dpdk_rx ${BENCH_DPDK_RX_SRCS})
    target_compile_options(bench_dpdk_rx PRIVATE ${DPDK_CFLAGS_LIST})
    # target_link_libraries (unlike LINK_FLAGS) places these after the
    # object file on the link line - required here since they're .so
    # symbols the linker must resolve against, not flags.
    target_link_libraries(bench_dpdk_rx PRIVATE ${DPDK_LIBS_LIST})
  endif()
else()
  message(STATUS "libdpdk not found via pkg-config, skipping bench_dpdk_rx and bench_dpdk_ring")
endif()
