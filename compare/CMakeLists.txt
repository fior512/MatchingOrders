# Head-to-head: this repo's OB::OrderBook vs liquibook, same decoder, same
# input bytes, same timing loop. liquibook is header-only plus simple_order.cpp.
set(LIQUIBOOK_COMMIT 2427613b32f1667abae68a01df6af9ba8270f8e7)
set(LIQUIBOOK_LOCAL ${CMAKE_SOURCE_DIR}/third_party/liquibook)

if(EXISTS ${LIQUIBOOK_LOCAL}/src/book/order_book.h)
  set(LIQUIBOOK_DIR ${LIQUIBOOK_LOCAL})
else()
  include(FetchContent)
  FetchContent_Declare(liquibook
    GIT_REPOSITORY https://github.com/enewhuis/liquibook
    GIT_TAG ${LIQUIBOOK_COMMIT}
    SOURCE_SUBDIR no_cmake_here)
  FetchContent_MakeAvailable(liquibook)
  set(LIQUIBOOK_DIR ${liquibook_SOURCE_DIR})
endif()

set(COMPARE_COMMON_SRCS
  ${CMAKE_SOURCE_DIR}/engine/order_book.cpp
  ${LIQUIBOOK_DIR}/src/simple/simple_order.cpp)

foreach(target compare_book compare_e2e compare_test)
  if(target STREQUAL compare_book)
    set(target_srcs book.cpp stream.cpp)
  elseif(target STREQUAL compare_e2e)
    set(target_srcs e2e.cpp stream.cpp)
  else()
    set(target_srcs book_kind_test.cpp)
  endif()
  add_executable(${target} ${target_srcs} ${COMPARE_COMMON_SRCS})
  target_include_directories(${target} PRIVATE ${CMAKE_CURRENT_SOURCE_DIR})
  target_include_directories(${target} SYSTEM PRIVATE ${LIQUIBOOK_DIR}/src)
  target_compile_options(${target} PRIVATE -Wextra -Wshadow)
  set_target_properties(${target} PROPERTIES RUNTIME_OUTPUT_DIRECTORY ${CMAKE_BINARY_DIR})
endforeach()
