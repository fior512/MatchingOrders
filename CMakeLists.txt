cmake_minimum_required (VERSION 3.10)
project (ORDERBOOK)

include_directories(include)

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

set(TEST_SRCS order_book.cpp engine.cpp test.cpp)
set(SCORE_SRCS order_book.cpp engine.cpp score.cpp)
# Engine-only harness: no SPSC, no per-batch timer. Iterate against this when
# optimizing the matching engine; `score` stays the submission number.
set(BENCH_SRCS order_book.cpp engine.cpp bench_engine.cpp)
# Multi-core scaling harness: shard.h's ShardedExchange over N physical
# cores. order_book.cpp is all this needs from the engine, shard.h talks
# to OrderBook directly, not through engine.cpp's single global instance.
set(BENCH_SHARDED_SRCS order_book.cpp bench_sharded.cpp)
# Decode-only harness: no engine, no queue. Answers whether wire-protocol
# decode cost dwarfs enqueue cost, before an ingestion module exists.
set(BENCH_INGEST_SRCS bench_ingest.cpp)
# RX/syscall amortization harness: real loopback UDP, sweeps
# messages-per-datagram. Never touches score.cpp/test.cpp.
set(BENCH_INGEST_RX_SRCS bench_ingest_rx.cpp)
# End-to-end: real loopback UDP -> decode -> real matching engine, wired
# together. Never touches score.cpp/test.cpp.
set(BENCH_PIPELINE_SRCS order_book.cpp bench_pipeline.cpp)
# Real-ITCH ground truth: decodes an actual NASDAQ ITCH 5.0 file
# (testdata/itch_sample.bin, not checked in), checks itch_wire.h's modeled
# narrower types against it. See item 9, PERFORMANCE.md.
set(BENCH_ITCH_REAL_SRCS bench_itch_real.cpp)
# Standing exchange process, item 10: TCP order-entry gateway in front of
# the live matching engine, not a benchmark that runs once and exits.
set(GATEWAY_SRCS order_book.cpp gateway.cpp)
set(GATEWAY_SMOKETEST_SRCS gateway_smoketest.cpp)
# Durability's own throughput cost, isolated from network/matching. See
# PERFORMANCE.md's WAL section.
set(BENCH_WAL_SRCS bench_wal.cpp)
# Sustained-load client for gateway.cpp: N real TCP connections, max rate,
# fixed duration - what gateway_smoketest.cpp (a fixed correctness
# sequence) can't measure. See PERFORMANCE.md's live-benchmark section.
set(BENCH_GATEWAY_LOAD_SRCS bench_gateway_load.cpp)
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
set(BENCH_DPDK_RX_SRCS bench_dpdk_rx.cpp)
# DPDK software-path cost, no NIC/network: net_ring vdev, self-looping
# port, in-process only. Runs unprivileged, no hugepages/root needed.
set(BENCH_DPDK_RING_SRCS bench_dpdk_ring.cpp)

add_executable(test ${TEST_SRCS})
add_executable(score ${SCORE_SRCS})
add_executable(bench_engine ${BENCH_SRCS})
add_executable(bench_sharded ${BENCH_SHARDED_SRCS})
add_executable(bench_ingest ${BENCH_INGEST_SRCS})
add_executable(bench_ingest_rx ${BENCH_INGEST_RX_SRCS})
add_executable(bench_pipeline ${BENCH_PIPELINE_SRCS})
add_executable(bench_itch_real ${BENCH_ITCH_REAL_SRCS})
add_executable(gateway ${GATEWAY_SRCS})
add_executable(gateway_smoketest ${GATEWAY_SMOKETEST_SRCS})
add_executable(bench_wal ${BENCH_WAL_SRCS})
add_executable(bench_gateway_load ${BENCH_GATEWAY_LOAD_SRCS})
target_link_libraries(bench_gateway_load pthread)
target_link_libraries(gateway pthread)
target_link_libraries(bench_sharded pthread)
target_link_libraries(bench_ingest_rx pthread)
target_link_libraries(bench_pipeline pthread)

if(DPDK_LIBS)
  add_executable(bench_dpdk_rx ${BENCH_DPDK_RX_SRCS})
  separate_arguments(DPDK_CFLAGS_LIST UNIX_COMMAND "${DPDK_CFLAGS}")
  separate_arguments(DPDK_LIBS_LIST UNIX_COMMAND "${DPDK_LIBS}")
  target_compile_options(bench_dpdk_rx PRIVATE ${DPDK_CFLAGS_LIST})
  # target_link_libraries (unlike LINK_FLAGS) places these after the
  # object file on the link line - required here since they're .so
  # symbols the linker must resolve against, not flags.
  target_link_libraries(bench_dpdk_rx PRIVATE ${DPDK_LIBS_LIST})

  add_executable(bench_dpdk_ring ${BENCH_DPDK_RING_SRCS})
  target_compile_options(bench_dpdk_ring PRIVATE ${DPDK_CFLAGS_LIST})
  target_link_libraries(bench_dpdk_ring PRIVATE ${DPDK_LIBS_LIST} pthread)
else()
  message(STATUS "libdpdk not found via pkg-config, skipping bench_dpdk_rx and bench_dpdk_ring")
endif()
