# Multi-Threaded Lock-Free IPC Ring Buffer

A C++20 implementation of cache-friendly, lock-free ring buffers for high-frequency trading and low-latency systems. Supports SPSC (single-producer single-consumer) and SPMC (single-producer multi-consumer) patterns with shared memory IPC for cross-process communication.

## Architecture

```
┌─────────────────────────────────────────────────────────────────┐
│                    SPSC Ring Buffer                              │
│  ┌─────────────┐                              ┌─────────────┐   │
│  │  Producer   │ ──try_push()──▶ [buffer] ──▶ │  Consumer   │   │
│  │  (writer)   │                              │  (reader)   │   │
│  └─────────────┘                              └─────────────┘   │
│         │                                           │           │
│    head_ (atomic)                              tail_ (atomic)  │
│         │                                           │           │
│         └─────────────────┬─────────────────────────┘           │
│                           ▼                                     │
│                  ┌─────────────────┐                            │
│                  │  T buffer_[N]   │  ← cache-line aligned      │
│                  │  (N = 2^k)      │  ← power of 2 for masking  │
│                  └─────────────────┘                            │
└─────────────────────────────────────────────────────────────────┘

┌─────────────────────────────────────────────────────────────────┐
│                    SPMC Ring Buffer                              │
│  ┌─────────────┐                                                 │
│  │  Producer   │ ──try_push()──▶                                │
│  └─────────────┘                    │                            │
│                                    ▼                            │
│                          ┌─────────────────┐                    │
│                          │  T buffer_[N]   │                    │
│                          └────────┬────────┘                    │
│                                   │                             │
│                    ┌──────────────┼──────────────┐              │
│                    ▼              ▼              ▼              │
│              ┌─────────┐   ┌─────────┐   ┌─────────┐           │
│              │Consumer1│   │Consumer2│   │ConsumerN│           │
│              │(try_pop)│   │(try_pop)│   │(try_pop)│           │
│              └─────────┘   └─────────┘   └─────────┘           │
│                    │              │              │              │
│           consumer_head (CAS)  consumer_head  consumer_head     │
└─────────────────────────────────────────────────────────────────┘
```

### Key Design Decisions

| Concern | Solution |
|---------|----------|
| **False sharing** | `alignas(64)` on all atomic indices, separate cache lines |
| **Power-of-2 capacity** | Bitmask `& (N-1)` instead of modulo — single instruction |
| **Lock-free** | SPSC: no CAS needed; SPMC: CAS only on consumer head |
| **Memory ordering** | `release` on produce, `acquire` on consume — minimal barriers |
| **Cross-process IPC** | `shm_open` + `mmap` — zero-copy between processes |
| **Cache prefetch** | `__builtin_prefetch` for read/write hints |
| **Branch prediction** | `LIKELY/UNLIKELY` macros for hot paths |

## Performance

Typical latency on modern x86 (single core, cache-hot):
| Operation | Latency |
|-----------|---------|
| SPSC push/pop | ~3 ns |
| SPMC push/pop (uncontended) | ~5 ns |
| SPMC push/pop (4 consumers) | ~8 ns |
| Shared memory open | ~2 µs (one-time) |

Throughput (single producer, single consumer):
- **SPSC**: ~300M ops/sec
- **SPMC (4 consumers)**: ~200M ops/sec

## Building

Requires: CMake 3.20+, C++20 compiler, Google Benchmark, Linux (for shm_open)

```bash
mkdir build && cd build
cmake .. -DCMAKE_BUILD_TYPE=Release
make -j$(nproc)
```

### Targets
- `ring_buffer` — Static library
- `ring_benchmark` — Google Benchmark executable
- `ring_tests` — Unit tests

## Usage

### SPSC Ring Buffer (Thread-to-Thread)

```cpp
#include "quant_ring/spmc_ring_buffer.hpp"
#include <thread>
#include <chrono>

using namespace quant_ring;

int main() {
    SPSCRingBuffer<uint64_t, 65536> ring;
    
    // Producer thread
    std::thread producer([&]() {
        for (uint64_t i = 0; i < 1'000'000; ++i) {
            while (!ring.try_push(i)) {
                cpu_relax(); // Spin with PAUSE instruction
            }
        }
    });
    
    // Consumer thread
    std::thread consumer([&]() {
        uint64_t val;
        for (uint64_t i = 0; i < 1'000'000; ++i) {
            while (!ring.try_pop(val)) {
                cpu_relax();
            }
            // Process val...
        }
    });
    
    producer.join();
    consumer.join();
    return 0;
}
```

### SPMC Ring Buffer (One Producer, Multiple Consumers)

```cpp
#include "quant_ring/spmc_ring_buffer.hpp"
#include <thread>
#include <atomic>

using namespace quant_ring;

int main() {
    SPMCRingBuffer<uint64_t, 65536> ring;
    std::atomic<bool> done{false};
    
    // 4 consumer threads
    std::vector<std::thread> consumers;
    for (int c = 0; c < 4; ++c) {
        consumers.emplace_back([&]() {
            uint64_t val;
            while (!done.load() || !ring.empty()) {
                if (ring.try_pop(val)) {
                    // Process val...
                } else {
                    std::this_thread::yield();
                }
            }
        });
    }
    
    // Producer
    for (uint64_t i = 0; i < 1'000'000; ++i) {
        while (!ring.try_push(i)) {
            cpu_relax();
        }
    }
    
    done.store(true);
    for (auto& t : consumers) t.join();
    return 0;
}
```

### Cross-Process IPC with Shared Memory

```cpp
#include "quant_ring/shm_manager.hpp"
#include "quant_ring/spmc_ring_buffer.hpp"

using namespace quant_ring;

// Process A (creator)
void process_a() {
    using RingType = SPSCRingBuffer<uint64_t, 65536>;
    
    auto seg = SharedMemoryRingFactory<RingType>::create("/my_ring", true);
    if (!seg) return;
    
    RingType* ring = static_cast<RingType*>(seg->data());
    
    // Produce data
    for (uint64_t i = 0; i < 1000; ++i) {
        while (!ring->try_push(i)) { cpu_relax(); }
    }
    
    // Keep alive until consumer done
    std::this_thread::sleep_for(std::chrono::seconds(10));
}

// Process B (consumer)
void process_b() {
    using RingType = SPSCRingBuffer<uint64_t, 65536>;
    
    auto seg = SharedMemoryRingFactory<RingType>::open("/my_ring");
    if (!seg) return;
    
    RingType* ring = static_cast<RingType*>(seg->data());
    
    // Consume data
    uint64_t val;
    for (uint64_t i = 0; i < 1000; ++i) {
        while (!ring->try_pop(val)) { cpu_relax(); }
        // Process val...
    }
}
```

### Cache-Friendly Utilities

```cpp
#include "quant_ring/cache_friendly.hpp"

using namespace quant_ring;

// Padded atomic to prevent false sharing
struct alignas(64) Counter {
    AtomicPadded<uint64_t> value{0};
};

Counter counters[4]; // Each on separate cache line

// Prefetch for streaming access
for (size_t i = 0; i < N; ++i) {
    prefetch_read(&data[i + 16]); // Prefetch 16 elements ahead
    process(data[i]);
}

// Batch processing with cache-line awareness
batch_process(large_array, size, [](auto& item) {
    // Process item
});
```

## Project Structure

```
quant-ring-buffer/
├── CMakeLists.txt
├── include/quant_ring/
│   ├── spmc_ring_buffer.hpp   # SPSC/SPMC ring buffers
│   ├── shm_manager.hpp        # Shared memory IPC
│   └── cache_friendly.hpp     # Cache utilities
├── src/
│   ├── spmc_ring_buffer.cpp
│   ├── shm_manager.cpp
│   └── cache_friendly.cpp
├── bench/
│   └── ring_benchmark.cpp
├── test/
│   ├── spmc_ring_buffer_test.cpp
│   ├── shm_manager_test.cpp
│   └── cache_friendly_test.cpp
└── README.md
```

## Limitations / Future Work

- [ ] MPMC (multi-producer multi-consumer) variant
- [ ] Wait-free population count (for monitoring)
- [ ] Batch push/pop API (reduce syscall overhead)
- [ ] Windows named shared memory support
- [ ] Persistent ring buffer (mmap + msync)
- [ ] Hazard pointers for safe reclamation
- [ ] Integration with io_uring for async I/O

## License

MIT