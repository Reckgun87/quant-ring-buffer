cmake_minimum_required(VERSION 3.20)
project(quant_ring_buffer VERSION 1.0.0 LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

if(NOT CMAKE_BUILD_TYPE)
    set(CMAKE_BUILD_TYPE Release)
endif()

if(CMAKE_CXX_COMPILER_ID MATCHES "GNU|Clang")
    set(CMAKE_CXX_FLAGS "${CMAKE_CXX_FLAGS} -O3 -march=native -mtune=native -flto -pthread")
    set(CMAKE_CXX_FLAGS_RELEASE "${CMAKE_CXX_FLAGS_RELEASE} -DNDEBUG")
elseif(MSVC)
    set(CMAKE_CXX_FLAGS "${CMAKE_CXX_FLAGS} /O2 /arch:AVX2 /GL /MT")
endif()

find_package(benchmark REQUIRED)
find_package(Threads REQUIRED)

add_library(ring_buffer STATIC
    src/spmc_ring_buffer.cpp
    src/shm_manager.cpp
    src/cache_friendly.cpp
)

target_include_directories(ring_buffer PUBLIC
    $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/include>
    $<INSTALL_INTERFACE:include>
)

target_link_libraries(ring_buffer PUBLIC Threads::Threads rt)

add_executable(ring_benchmark
    bench/ring_benchmark.cpp
)

target_link_libraries(ring_benchmark ring_buffer benchmark::benchmark_main Threads::Threads rt)

add_executable(ring_tests
    test/spmc_ring_buffer_test.cpp
    test/shm_manager_test.cpp
    test/cache_friendly_test.cpp
)

target_link_libraries(ring_tests ring_buffer Threads::Threads rt)

install(TARGETS ring_buffer
    ARCHIVE DESTINATION lib
    LIBRARY DESTINATION lib
)
install(DIRECTORY include/ DESTINATION include)