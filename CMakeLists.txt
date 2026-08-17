cmake_minimum_required (VERSION 2.6) 
project (ORDERBOOK)

find_package(Boost 1.54 COMPONENTS REQUIRED)
include_directories(include ${Boost_INCLUDE_DIR})

# Initialize CXXFLAGS.
# bench.h uses `if constexpr`, so we need C++17.
# score.cpp uses std::thread for the SPSC feed producer.
# -flto: cross-TU inlining (limit -> get() -> OrderBook::limit). Big win in
# the benchmark: execution() is a no-op there, so LTO removes the whole
# execution-report path. The test binary's real execution() is preserved.
set(CMAKE_CXX_FLAGS "-Wall -Wno-missing-braces -std=c++17 -pthread -flto")
set(CMAKE_BUILD_TYPE Release)

set(TEST_SRCS order_book.cpp engine.cpp test.cpp)
set(SCORE_SRCS order_book.cpp engine.cpp score.cpp)
# Engine-only harness: no SPSC, no per-batch timer. Iterate against this when
# optimizing the matching engine; `score` stays the submission number.
set(BENCH_SRCS order_book.cpp engine.cpp bench_engine.cpp)
# Multi-core scaling harness: shard.h's ShardedExchange over N physical
# cores. order_book.cpp is all this needs from the engine -- shard.h talks
# to OrderBook directly, not through engine.cpp's single global instance.
set(BENCH_SHARDED_SRCS order_book.cpp bench_sharded.cpp)

add_executable(test ${TEST_SRCS})
add_executable(score ${SCORE_SRCS})
add_executable(bench_engine ${BENCH_SRCS})
add_executable(bench_sharded ${BENCH_SHARDED_SRCS})
target_link_libraries(bench_sharded pthread)
