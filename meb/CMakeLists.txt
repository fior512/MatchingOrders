# Shared-lib adapter for third_party/meb (matching-engine-benchmark harness).
set(MEB_API_DIR ${CMAKE_SOURCE_DIR}/third_party/meb/api)

if(NOT EXISTS ${MEB_API_DIR}/matching_engine_api.h)
  message(STATUS "meb_adapter skipped: third_party/meb not cloned")
  return()
endif()

# Default build keeps OrderBook's default LevelIndex. One .so per variant:
# meb_adapter_<variant>.so, chosen by -DOB_LEVEL_INDEX (engine/order_book.h).
set(MEB_LEVEL_INDEX_VARIANTS
  flat_scan bitmap3 sorted_vector root_range rbtree
  root_eytzinger root_eytzinger_prefetch root_tern_global root_tern_subtree
  root_tern_global_branchy root_stree16)

function(add_meb_adapter target level_index)
  add_library(${target} SHARED adapter.cpp)
  target_include_directories(${target} PRIVATE ${MEB_API_DIR})
  target_compile_options(${target} PRIVATE -fPIC -O3 -march=native -fvisibility=hidden)
  if(level_index)
    target_compile_definitions(${target} PRIVATE OB_LEVEL_INDEX=${level_index})
  endif()
  set_target_properties(${target} PROPERTIES
    PREFIX ""
    LIBRARY_OUTPUT_DIRECTORY ${CMAKE_BINARY_DIR})
endfunction()

add_meb_adapter(meb_adapter "")
foreach(variant ${MEB_LEVEL_INDEX_VARIANTS})
  add_meb_adapter(meb_adapter_${variant} ${variant})
endforeach()

# engine owned report ring (engine_get_transport), not comparable to the default adapter
add_meb_adapter(meb_adapter_transport "")
target_compile_definitions(meb_adapter_transport PRIVATE OB_CUSTOM_TRANSPORT)

# counters for block_count / call counts, never part of a timed build
add_meb_adapter(meb_adapter_root_range_stats root_range)
target_compile_definitions(meb_adapter_root_range_stats PRIVATE OB_TOP_STATS)
