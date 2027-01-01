cmake_minimum_required(VERSION 3.16)
project(quant_ring_buffer VERSION 1.0.0 LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

if(NOT CMAKE_BUILD_TYPE AND NOT CMAKE_CONFIGURATION_TYPES)
    set(CMAKE_BUILD_TYPE Release CACHE STRING "Build type" FORCE)
endif()

option(QUANT_RING_BUILD_BENCH "Build microbenchmarks" ON)

find_package(Threads REQUIRED)

add_library(ring_buffer STATIC
    src/shm_manager.cpp
)
target_include_directories(ring_buffer PUBLIC
    $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/include>
    $<INSTALL_INTERFACE:include>
)
target_compile_features(ring_buffer PUBLIC cxx_std_20)
target_link_libraries(ring_buffer PUBLIC Threads::Threads)
if(UNIX)
    target_link_libraries(ring_buffer PUBLIC rt)
endif()

if(CMAKE_CXX_COMPILER_ID MATCHES "GNU|Clang")
    target_compile_options(ring_buffer PRIVATE -Wall -Wextra -Wpedantic)
endif()

add_executable(ring_buffer_tests test/ring_buffer_test.cpp)
target_link_libraries(ring_buffer_tests PRIVATE ring_buffer Threads::Threads)

add_executable(cache_friendly_tests test/cache_friendly_test.cpp)
target_link_libraries(cache_friendly_tests PRIVATE ring_buffer Threads::Threads)

add_executable(shm_manager_tests test/shm_manager_test.cpp)
target_link_libraries(shm_manager_tests PRIVATE ring_buffer Threads::Threads)

if(QUANT_RING_BUILD_BENCH)
    add_executable(ring_bench bench/ring_bench.cpp)
    target_link_libraries(ring_bench PRIVATE ring_buffer Threads::Threads)
endif()

enable_testing()
add_test(NAME ring_buffer_tests COMMAND ring_buffer_tests)
add_test(NAME cache_friendly_tests COMMAND cache_friendly_tests)
add_test(NAME shm_manager_tests COMMAND shm_manager_tests)

install(TARGETS ring_buffer
    ARCHIVE DESTINATION lib
    LIBRARY DESTINATION lib
)
install(DIRECTORY include/ DESTINATION include)
