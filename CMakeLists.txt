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
)

# BENCH_NETWORK=OFF skips the benches that open real sockets.
# Useful on a flaky link or to compile the socket-free tier alone.
option(BENCH_NETWORK "Build benches/binaries that use real sockets (UDP/TCP)" ON)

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
set(QUERY_TEST_SRCS engine/order_book.cpp harness/query_test.cpp)
# Differential fuzz of every LevelIndex variant against flat_scan.
set(LEVEL_INDEX_TEST_SRCS engine/order_book.cpp harness/level_index_test.cpp)
set(SCORE_SRCS engine/order_book.cpp engine/engine.cpp harness/score.cpp)
# Engine-only harness: no SPSC, no per-batch timer. Iterate against this when
# optimizing the matching engine; `score` stays the submission number.
set(BENCH_SRCS engine/order_book.cpp engine/engine.cpp engine/bench.cpp)
# Multi-core scaling harness: shard.h's ShardedExchange over N physical
# cores. order_book.cpp is all this needs from the engine, shard.h talks
# to OrderBook directly, not through engine.cpp's single global instance.
set(BENCH_SHARDED_SRCS engine/order_book.cpp sharding/bench.cpp)
# Weighted (LPT) vs hash symbol placement under skewed per-symbol volume.
# See shard.h's registerSymbolsWeighted() and PERFORMANCE.md.
set(BENCH_LIQUIDITY_SRCS engine/order_book.cpp sharding/liquidity_bench.cpp)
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

add_executable(test ${TEST_SRCS})
add_executable(self_trade_test ${SELF_TRADE_TEST_SRCS})
add_executable(query_test ${QUERY_TEST_SRCS})
add_executable(level_index_test ${LEVEL_INDEX_TEST_SRCS})
# top_search.h uses AVX-512 when present: test the code the meb adapters compile
target_compile_options(level_index_test PRIVATE -march=native)
target_compile_options(query_test PRIVATE -march=native)
add_executable(top_search_bench harness/top_search_bench.cpp)
target_compile_options(top_search_bench PRIVATE -march=native)
add_executable(score ${SCORE_SRCS})
add_executable(bench_engine ${BENCH_SRCS})
add_executable(bench_sharded ${BENCH_SHARDED_SRCS})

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
else()
  message(STATUS "BENCH_NETWORK=OFF: skipping bench_ingest_rx, bench_pipeline, gateway, gateway_smoketest, bench_gateway_load")
endif()

# WAL benches from disk, not network - not gated by BENCH_NETWORK.
add_executable(bench_wal ${BENCH_WAL_SRCS})

add_subdirectory(compare)

add_subdirectory(meb)
