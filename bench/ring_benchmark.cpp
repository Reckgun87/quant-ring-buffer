#include <benchmark/benchmark.h>
#include "quant_ring/spmc_ring_buffer.hpp"
#include "quant_ring/cache_friendly.hpp"
#include <atomic>
#include <thread>
#include <vector>
#include <chrono>

using namespace quant_ring;

static void BM_SPSCRingBuffer_PushPop(benchmark::State& state) {
    SPSCRingBuffer<uint64_t, 65536> ring;
    uint64_t val = 0;
    
    for (auto _ : state) {
        while (!ring.try_push(val)) { /* spin */ }
        uint64_t out;
        while (!ring.try_pop(out)) { /* spin */ }
        ++val;
    }
    state.SetItemsProcessed(state.iterations() * 2);
}
BENCHMARK(BM_SPSCRingBuffer_PushPop)->UseRealTime()->Unit(benchmark::kNanosecond);

static void BM_SPSCRingBuffer_Batch(benchmark::State& state) {
    SPSCRingBuffer<uint64_t, 65536> ring;
    uint64_t val = 0;
    constexpr size_t BATCH = 64;
    
    for (auto _ : state) {
        for (size_t i = 0; i < BATCH; ++i) {
            while (!ring.try_push(val++)) { /* spin */ }
        }
        for (size_t i = 0; i < BATCH; ++i) {
            uint64_t out;
            while (!ring.try_pop(out)) { /* spin */ }
        }
    }
    state.SetItemsProcessed(state.iterations() * BATCH * 2);
}
BENCHMARK(BM_SPSCRingBuffer_Batch)->UseRealTime()->Unit(benchmark::kNanosecond);

static void BM_SPMCSPSCRingBuffer_SingleProducerMultiConsumer(benchmark::State& state) {
    SPMCRingBuffer<uint64_t, 65536> ring;
    std::atomic<bool> done{false};
    std::atomic<uint64_t> produced{0};
    std::atomic<uint64_t> consumed{0};
    const int num_consumers = state.range(0);
    
    std::vector<std::thread> consumers;
    for (int c = 0; c < num_consumers; ++c) {
        consumers.emplace_back([&]() {
            uint64_t val;
            while (!done.load(std::memory_order_acquire) || !ring.empty()) {
                if (ring.try_pop(val)) {
                    consumed.fetch_add(1, std::memory_order_relaxed);
                } else {
                    std::this_thread::yield();
                }
            }
        });
    }
    
    for (auto _ : state) {
        uint64_t v = produced.fetch_add(1, std::memory_order_relaxed);
        while (!ring.try_push(v)) { /* spin */ }
    }
    
    done.store(true, std::memory_order_release);
    for (auto& t : consumers) t.join();
    
    state.SetItemsProcessed(state.iterations());
    state.counters["consumed"] = consumed.load();
}
BENCHMARK(BM_SPMCSPSCRingBuffer_SingleProducerMultiConsumer)
    ->Arg(1)->Arg(2)->Arg(4)->Arg(8)
    ->UseRealTime()->Unit(benchmark::kNanosecond);

static void BM_AtomicPadded_Contention(benchmark::State& state) {
    AtomicPadded<uint64_t> counter{0};
    const int num_threads = state.range(0);
    
    std::vector<std::thread> threads;
    for (int t = 0; t < num_threads; ++t) {
        threads.emplace_back([&]() {
            for (size_t i = 0; i < 100000; ++i) {
                counter.fetch_add(1, std::memory_order_relaxed);
            }
        });
    }
    
    for (auto _ : state) {
        // Just measure the thread creation/join overhead
    }
    
    for (auto& t : threads) t.join();
    state.SetItemsProcessed(state.iterations() * 100000 * num_threads);
}
BENCHMARK(BM_AtomicPadded_Contention)->Arg(1)->Arg(2)->Arg(4)->Arg(8)->UseRealTime();

static void BM_PaddedStruct_Access(benchmark::State& state) {
    struct Data { Padded<uint64_t> a, b, c, d; };
    Data data{};
    
    for (auto _ : state) {
        data.a = 1;
        data.b = 2;
        data.c = 3;
        data.d = 4;
        benchmark::DoNotOptimize(data.a);
        benchmark::DoNotOptimize(data.b);
        benchmark::DoNotOptimize(data.c);
        benchmark::DoNotOptimize(data.d);
    }
    state.SetItemsProcessed(state.iterations() * 4);
}
BENCHMARK(BM_PaddedStruct_Access)->UseRealTime()->Unit(benchmark::kNanosecond);

static void BM_PrefetchEffect(benchmark::State& state) {
    constexpr size_t N = 10000;
    std::vector<uint64_t> data(N);
    
    for (auto _ : state) {
        uint64_t sum = 0;
        for (size_t i = 0; i < N; ++i) {
            prefetch_read(&data[(i + 16) % N]);
            sum += data[i];
        }
        benchmark::DoNotOptimize(sum);
    }
    state.SetItemsProcessed(state.iterations() * N);
}
BENCHMARK(BM_PrefetchEffect)->UseRealTime()->Unit(benchmark::kNanosecond);

static void BM_BatchProcess(benchmark::State& state) {
    constexpr size_t N = 100000;
    std::vector<uint64_t> data(N);
    for (size_t i = 0; i < N; ++i) data[i] = i;
    
    for (auto _ : state) {
        uint64_t sum = 0;
        batch_process(data.data(), N, [&](uint64_t& v) {
            sum += v;
        });
        benchmark::DoNotOptimize(sum);
    }
    state.SetItemsProcessed(state.iterations() * N);
}
BENCHMARK(BM_BatchProcess)->UseRealTime()->Unit(benchmark::kNanosecond);

BENCHMARK_MAIN();