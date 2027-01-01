#include "quant_ring/cache_friendly.hpp"

#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <thread>
#include <vector>

using namespace quant_ring;

#define CHECK(cond)                                                              \
    do {                                                                         \
        if (!(cond)) {                                                           \
            std::fprintf(stderr, "CHECK FAILED %s:%d: %s\n", __FILE__, __LINE__, \
                         #cond);                                                 \
            std::abort();                                                        \
        }                                                                        \
    } while (0)

namespace {

void test_padded_struct() {
    std::printf("test_padded_struct... ");
    Padded<int> p1(42);
    Padded<int> p2 = p1;
    CHECK(p2.value == 42);

    Padded<int> p3(std::move(p1));
    CHECK(p3.value == 42);

    p3 = 100;
    CHECK(p3.value == 100);
    CHECK(reinterpret_cast<std::uintptr_t>(&p3.value) % CACHE_LINE_SIZE == 0);

    std::printf("PASS\n");
}

void test_atomic_padded() {
    std::printf("test_atomic_padded... ");
    AtomicPadded<std::uint64_t> counter(0);
    CHECK(counter.load() == 0);

    counter.store(42);
    CHECK(counter.load() == 42);

    std::uint64_t expected = 42;
    CHECK(counter.compare_exchange_strong(expected, 100));
    CHECK(counter.load() == 100);

    expected = 42;
    CHECK(!counter.compare_exchange_strong(expected, 200));
    CHECK(counter.load() == 100);
    CHECK(expected == 100);
    CHECK(reinterpret_cast<std::uintptr_t>(&counter.value) % CACHE_LINE_SIZE == 0);

    std::printf("PASS\n");
}

void test_atomic_padded_concurrent() {
    std::printf("test_atomic_padded_concurrent... ");
    AtomicPadded<std::uint64_t> counter(0);
    constexpr int kThreads = 4;
    constexpr int kIterations = 100'000;

    std::vector<std::thread> threads;
    for (int t = 0; t < kThreads; ++t) {
        threads.emplace_back([&] {
            for (int i = 0; i < kIterations; ++i) {
                counter.fetch_add(1, std::memory_order_relaxed);
            }
        });
    }
    for (auto& t : threads) t.join();

    CHECK(counter.load() == kThreads * kIterations);
    std::printf("PASS\n");
}

void test_spin_wait() {
    std::printf("test_spin_wait... ");
    SpinWait sw;
    const auto start = std::chrono::steady_clock::now();
    for (int i = 0; i < 1000; ++i) {
        sw.spin();
    }
    const auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::steady_clock::now() - start);
    CHECK(elapsed.count() < 5000);
    sw.reset();
    std::printf("PASS\n");
}

void test_batch_process() {
    std::printf("test_batch_process... ");
    std::vector<std::uint64_t> data(1000);
    for (std::size_t i = 0; i < data.size(); ++i) data[i] = i;

    std::uint64_t sum = 0;
    batch_process(data.data(), data.size(), [&](std::uint64_t& v) { sum += v; });
    CHECK(sum == 1000ULL * 999ULL / 2);

    // Non-multiple-of-chunk size to exercise the tail path.
    std::uint64_t tail_sum = 0;
    batch_process(data.data(), 13, [&](std::uint64_t& v) { tail_sum += v; });
    CHECK(tail_sum == 78);

    std::printf("PASS\n");
}

void test_memory_view() {
    std::printf("test_memory_view... ");
    std::vector<int> data = {1, 2, 3, 4, 5, 6, 7, 8, 9, 10};
    MemoryView<int> view(data.data(), data.size());

    CHECK(view.size() == 10);
    CHECK(!view.empty());
    CHECK(view[0] == 1 && view[9] == 10);

    auto sub = view.subview(2, 3);
    CHECK(sub.size() == 3);
    CHECK(sub[0] == 3 && sub[2] == 5);

    auto sub2 = view.subview(8, 10);
    CHECK(sub2.size() == 2);
    CHECK(sub2[0] == 9 && sub2[1] == 10);

    auto empty = view.subview(10, 5);
    CHECK(empty.empty());

    std::printf("PASS\n");
}

void test_aligned_allocator() {
    std::printf("test_aligned_allocator... ");
    std::vector<int, AlignedAllocator<int>> vec;
    vec.reserve(100);
    for (int i = 0; i < 100; ++i) vec.push_back(i);

    CHECK(reinterpret_cast<std::uintptr_t>(vec.data()) % CACHE_LINE_SIZE == 0);
    for (int i = 0; i < 100; ++i) CHECK(vec[i] == i);

    std::printf("PASS\n");
}

void test_assume_aligned() {
    std::printf("test_assume_aligned... ");
    alignas(CACHE_LINE_SIZE) int data[10];
    for (int i = 0; i < 10; ++i) data[i] = i;
    int* aligned = assume_aligned(data);
    CHECK(aligned == data);
    int sum = 0;
    for (int i = 0; i < 10; ++i) sum += aligned[i];
    CHECK(sum == 45);
    std::printf("PASS\n");
}

}  // namespace

int main() {
    std::printf("Running cache-friendly utility tests\n");
    std::printf("====================================\n");

    test_padded_struct();
    test_atomic_padded();
    test_atomic_padded_concurrent();
    test_spin_wait();
    test_batch_process();
    test_memory_view();
    test_aligned_allocator();
    test_assume_aligned();

    std::printf("\nAll tests passed!\n");
    return 0;
}
