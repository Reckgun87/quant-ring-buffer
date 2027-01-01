// Dependency-free microbenchmark for SPSC / MPMC ring buffers.
// Reports median and p99 latency for single-threaded push+pop, and throughput
// for two-thread SPSC and multi-thread MPMC configurations.
//
// Build with -O3 (Release) and run on an otherwise idle machine. Results are
// sensitive to CPU model, frequency scaling and whether the threads are pinned.

#include "quant_ring/ring_buffer.hpp"

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <thread>
#include <vector>

using namespace quant_ring;
using Clock = std::chrono::steady_clock;

namespace {

double ns_per_op(std::chrono::nanoseconds d, std::uint64_t ops) {
    return static_cast<double>(d.count()) / static_cast<double>(ops);
}

void bench_spsc_single_thread() {
    constexpr std::uint64_t kWarmup = 1'000'000;
    constexpr std::uint64_t kBatch = 1024;
    constexpr std::uint64_t kBatches = 20'000;  // ~20.5M push+pop pairs

    SPSCRingBuffer<std::uint64_t, 1024> ring;
    std::uint64_t value = 0;

    for (std::uint64_t i = 0; i < kWarmup; ++i) {
        ring.try_push(i);
        ring.try_pop(value);
    }

    // Batch timing amortises clock_gettime overhead; the batch is large enough
    // that per-op cost is dominated by the buffer operations.
    std::vector<double> per_op;
    per_op.reserve(kBatches);
    for (std::uint64_t b = 0; b < kBatches; ++b) {
        const auto t0 = Clock::now();
        for (std::uint64_t j = 0; j < kBatch; ++j) {
            ring.try_push(b * kBatch + j);
            ring.try_pop(value);
        }
        const auto t1 = Clock::now();
        per_op.push_back(ns_per_op(t1 - t0, kBatch));
    }

    std::sort(per_op.begin(), per_op.end());
    double mean = 0.0;
    for (double v : per_op) mean += v;
    mean /= static_cast<double>(per_op.size());

    std::printf("SPSC single-thread push+pop : mean %.2f ns/op-pair, "
                "batch p50 %.2f ns/op-pair, p99 %.2f ns/op-pair\n",
                mean, per_op[per_op.size() / 2], per_op[(per_op.size() * 99) / 100]);
    (void)value;
}

template <typename Ring>
double bench_throughput(std::size_t producers, std::size_t consumers,
                        std::uint64_t total_items, const char* label) {
    Ring ring;
    std::atomic<std::uint64_t> consumed{0};
    const std::uint64_t per_producer = total_items / producers;

    auto start = Clock::now();

    std::vector<std::thread> producer_threads;
    for (std::size_t p = 0; p < producers; ++p) {
        producer_threads.emplace_back([&, p] {
            for (std::uint64_t i = 0; i < per_producer; ++i) {
                const std::uint64_t value = p * per_producer + i;
                while (!ring.try_push(value)) {
                }
            }
        });
    }

    std::vector<std::thread> consumer_threads;
    for (std::size_t c = 0; c < consumers; ++c) {
        consumer_threads.emplace_back([&] {
            std::uint64_t value = 0;
            while (consumed.load(std::memory_order_relaxed) < per_producer * producers) {
                if (ring.try_pop(value)) {
                    consumed.fetch_add(1, std::memory_order_relaxed);
                }
            }
        });
    }

    for (auto& t : producer_threads) t.join();
    for (auto& t : consumer_threads) t.join();

    auto end = Clock::now();
    const double seconds = std::chrono::duration<double>(end - start).count();
    const double mops = static_cast<double>(per_producer * producers) / seconds / 1e6;
    std::printf("%-28s: %8.2f M msg/s  (%zuP/%zuC, %llu items)\n", label, mops,
                producers, consumers,
                static_cast<unsigned long long>(per_producer * producers));
    return mops;
}

}  // namespace

int main() {
    std::printf("quant-ring-buffer microbenchmark (hardware_concurrency=%u)\n\n",
                std::thread::hardware_concurrency());

    bench_spsc_single_thread();
    std::printf("\n");

    bench_throughput<SPSCRingBuffer<std::uint64_t, 65536>>(1, 1, 20'000'000, "SPSC 1P/1C");
    bench_throughput<MPMCRingBuffer<std::uint64_t, 65536>>(1, 1, 20'000'000, "MPMC 1P/1C");
    bench_throughput<MPMCRingBuffer<std::uint64_t, 65536>>(1, 4, 20'000'000, "MPMC 1P/4C");
    bench_throughput<MPMCRingBuffer<std::uint64_t, 65536>>(4, 4, 20'000'000, "MPMC 4P/4C");
    return 0;
}
