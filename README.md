# Lock-free SPSC / MPMC ring buffers (C++20)

Bounded, fixed-capacity queues for passing fixed-size messages between threads
or processes with no locks and no heap allocation on the hot path.

- `SPSCRingBuffer<T, N>` — single producer, single consumer. Two atomic
  counters, one cache line each, no CAS.
- `MPMCRingBuffer<T, N>` — multi producer, multi consumer (Vyukov bounded
  queue). One CAS per enqueue/dequeue plus per-cell sequence numbers.

Both require a trivially copyable payload and a power-of-two capacity `N`.
All `N` slots are usable.

## Files

```
include/quant_ring/
  ring_buffer.hpp      # SPSCRingBuffer, MPMCRingBuffer
  shm_manager.hpp      # POSIX shared memory / mmap helpers (Linux)
  cache_friendly.hpp   # Padded, AtomicPadded, SpinWait, prefetch, AlignedAllocator
src/shm_manager.cpp
test/                  # ring_buffer, cache_friendly, shm_manager tests
bench/ring_bench.cpp   # dependency-free latency / throughput benchmark
```

## SPSC design

Indices are free-running `uint64_t` counters that wrap at 2^64, not at `N`;
the power-of-two mask is only applied when indexing the storage array. This
gives exact `empty` / `full` predicates (`head == tail` / `head - tail == N`)
without wasting a slot.

```
producer: load tail (acquire) -> write slot -> store head (release)
consumer: load head (acquire) -> read slot  -> store tail (release)
```

`head_` and `tail_` are on separate cache lines so the two threads do not
invalidate each other's line. The producer never writes `tail_` and the
consumer never writes `head_`, so no compare-exchange is needed.

## MPMC design

The MPMC queue uses a per-cell sequence number (Vyukov, 2010). A producer
claims position `pos` by CAS-ing the shared `enqueue_pos_`, writes the cell,
then publishes it with `seq.store(pos + 1, release)`. A consumer claims `pos`
the same way via `dequeue_pos_`, reads the cell, then frees it with
`seq.store(pos + N, release)`. Full and empty are detected by the sign of
`seq - pos`. This is linearizable but noticeably slower than SPSC (CAS plus
a cache miss per cell), so it exists for fan-in/fan-out queues, not the
single-producer hot path.

## Correctness notes

- Memory ordering is acquire on every index read that pairs with a release
  store; `relaxed` is used only for indices written by the current thread.
- A slot is written before its publish-store and read after its
  acquire-load, so payloads are published without tearing.
- `size()`, `empty()`, `full()` are advisory snapshots under concurrency;
  they are exact when the buffer is quiescent.
- `clear()` is only valid when no thread is using the buffer.
- Tests are built with always-on `CHECK` macros (not `assert`, which is
  compiled out under `NDEBUG` / Release). CI runs them under ASan+UBSan and
  TSan, including 4-producer/4-consumer stress with duplicate and loss
  detection.

## Building and testing

Requires CMake >= 3.16 and a C++20 compiler. No external libraries.

```bash
cmake -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build -j
./build/ring_buffer_tests
./build/cache_friendly_tests
./build/shm_manager_tests     # Linux: POSIX shm
./build/ring_bench
```

## Measured results

Run via `./build/ring_bench`. Numbers below are from one run on WSL2 (Ubuntu
24.04, g++ 13.3, `-O3`), Intel CPU with 8 cores / 16 threads visible to the
VM, threads **not** pinned and CPU frequency scaling left at the default.
Treat them as a sanity check on the design, not a hardware record — pin the
threads with `taskset` and disable turbo/scale the governor for stable
latency numbers.

```
SPSC single-thread push+pop : mean 1.39 ns/op-pair, batch p50 0.98, p99 2.53
SPSC 1P/1C                  : 15.16 M msg/s
MPMC 1P/1C                  : 10.94 M msg/s
MPMC 1P/4C                  :  6.59 M msg/s
MPMC 4P/4C                  :  6.29 M msg/s
```

The single-thread number measures a push immediately followed by a pop on the
same core (data stays in L1); the two-thread numbers measure handoff through
the shared cache line and are dominated by cache-coherence latency.

## Shared memory (Linux)

`shm_manager.hpp` wraps `shm_open` + `mmap` (`SharedMemory`) and file-backed
mappings (`MappedFile`), with `SharedMemoryRingFactory` to placement-construct
a ring buffer in a shared segment. `SharedMemory` supports move; `MappedFile`
uses `MAP_SHARED`, so writes are visible across processes and persisted with
`sync()`.

## Not included

- No blocking / timed waits (`try_push` / `try_pop` only).
- No monitor/wait-free variants, no hazard-pointer reclamation (payloads must
  be trivially copyable).
- No networking or io_uring integration.
