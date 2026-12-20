cmake_minimum_required(VERSION 3.16)
project(lightning_kv LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

# 默认使用 Debug 模式（带 ASan + UBSan）
if(NOT CMAKE_BUILD_TYPE)
  set(CMAKE_BUILD_TYPE Debug CACHE STRING "Build type (Debug, TSan, Release)" FORCE)
endif()
message(STATUS "Build type: ${CMAKE_BUILD_TYPE}")

# 核心静态库：后续单元测试、服务端、压测器都直接链接它，不用重复编译源码
add_library(lightning_core STATIC
  src/kv_store.cpp
  src/zset.cpp
  src/buffer.cpp
  src/resp.cpp
  src/dispatcher.cpp
  src/reactor_server.cpp
  src/worker_loop.cpp
  src/wal.cpp
  src/sharded_store.cpp
)
target_include_directories(lightning_core PUBLIC include)

set(COMMON_WARNINGS -Wall -Wextra -Werror)

if(CMAKE_BUILD_TYPE STREQUAL "Debug")
  target_compile_options(lightning_core PUBLIC ${COMMON_WARNINGS} -O0 -g -pthread -fsanitize=address,undefined)
  target_link_options(lightning_core PUBLIC -pthread -fsanitize=address,undefined)
elseif(CMAKE_BUILD_TYPE STREQUAL "TSan")
  target_compile_options(lightning_core PUBLIC ${COMMON_WARNINGS} -O1 -g -pthread -fsanitize=thread)
  target_link_options(lightning_core PUBLIC -pthread -fsanitize=thread)
elseif(CMAKE_BUILD_TYPE STREQUAL "Release")
  target_compile_options(lightning_core PUBLIC ${COMMON_WARNINGS} -O3 -DNDEBUG -pthread)
  target_link_options(lightning_core PUBLIC -pthread)
else()
  message(FATAL_ERROR "Unsupported CMAKE_BUILD_TYPE: ${CMAKE_BUILD_TYPE}. Use Debug, TSan, or Release.")
endif()

enable_testing()

add_executable(test_kv_store tests/test_kv_store.cpp)
target_link_libraries(test_kv_store PRIVATE lightning_core)
add_test(NAME test_kv_store COMMAND test_kv_store)

add_executable(test_zset tests/test_zset.cpp)
target_link_libraries(test_zset PRIVATE lightning_core)
add_test(NAME test_zset COMMAND test_zset)

add_executable(test_stage2a tests/test_stage2a.cpp)
target_link_libraries(test_stage2a PRIVATE lightning_core)
add_test(NAME test_stage2a COMMAND test_stage2a)

add_executable(test_stage2b tests/test_stage2b.cpp)
target_link_libraries(test_stage2b PRIVATE lightning_core)
add_test(NAME test_stage2b COMMAND test_stage2b)

add_executable(test_dispatcher tests/test_dispatcher.cpp)
target_link_libraries(test_dispatcher PRIVATE lightning_core)
add_test(NAME test_dispatcher COMMAND test_dispatcher)

add_executable(test_wal tests/test_wal.cpp)
target_link_libraries(test_wal PRIVATE lightning_core)
add_test(NAME test_wal COMMAND test_wal)

add_executable(test_object_pool tests/test_object_pool.cpp)
target_link_libraries(test_object_pool PRIVATE lightning_core)
add_test(NAME test_object_pool COMMAND test_object_pool)

add_executable(test_sharded_store tests/test_sharded_store.cpp)
target_link_libraries(test_sharded_store PRIVATE lightning_core)
add_test(NAME test_sharded_store COMMAND test_sharded_store)

add_executable(test_multi_reactor tests/test_multi_reactor.cpp)
target_link_libraries(test_multi_reactor PRIVATE lightning_core)
add_test(NAME test_multi_reactor COMMAND test_multi_reactor)

add_executable(lightning_server src/main.cpp)
target_link_libraries(lightning_server PRIVATE lightning_core)

add_executable(kv_bench tools/kv_bench.cpp)
target_link_libraries(kv_bench PRIVATE lightning_core)
