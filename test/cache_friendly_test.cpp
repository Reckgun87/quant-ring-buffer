#include "quant_ring/cache_friendly.hpp"
#include <cassert>
#include <iostream>
#include <atomic>
#include <thread>
#include <vector>

using namespace quant_ring;

void test_padded_struct() {
    std::cout << "test_padded_struct... ";
    
    Padded<int> p1(42);
    Padded<int> p2 = p1;
    assert(p2.value == 42);
    
    Padded<int> p3(std::move(p1));
    assert(p3.value == 42);
    
    p3 = 100;
    assert(p3.value == 100);
    
    // Check alignment
    assert(reinterpret_cast<uintptr_t>(&p3.value) % CACHE_LINE_SIZE == 0);
    
    std::cout << "PASS\n";
}

void test_atomic_padded() {
    std::cout << "test_atomic_padded... ";
    
    AtomicPadded<uint64_t> counter(0);
    assert(counter.load() == 0);
    
    counter.store(42);
    assert(counter.load() == 42);
    
    uint64_t expected = 42;
    assert(counter.compare_exchange_strong(expected, 100));
    assert(counter.load() == 100);
    
    // Failed CAS
    expected = 42;
    assert(!counter.compare_exchange_strong(expected, 200));
    assert(counter.load() == 100);
    assert(expected == 100);
    
    // Check alignment
    assert(reinterpret_cast<uintptr_t>(&counter.value) % CACHE_LINE_SIZE == 0);
    
    std::cout << "PASS\n";
}

void test_atomic_padded_concurrent() {
    std::cout << "test_atomic_padded_concurrent... ";
    
    AtomicPadded<uint64_t> counter(0);
    const int THREADS = 4;
    const int ITERATIONS = 100000;
    
    std::vector<std::thread> threads;
    for (int t = 0; t < THREADS; ++t) {
        threads.emplace_back([&]() {
            for (int i = 0; i < ITERATIONS; ++i) {
                counter.fetch_add(1, std::memory_order_relaxed);
            }
        });
    }
    
    for (auto& t : threads) t.join();
    
    assert(counter.load() == THREADS * ITERATIONS);
    
    std::cout << "PASS\n";
}

void test_spin_wait() {
    std::cout << "test_spin_wait... ";
    
    SpinWait sw;
    auto start = std::chrono::steady_clock::now();
    
    for (int i = 0; i < 1000; ++i) {
        sw.spin();
    }
    
    auto end = std::chrono::steady_clock::now();
    auto elapsed = std::chrono::duration_cast<std::chrono::microseconds>(end - start);
    
    // Should complete quickly
    assert(elapsed.count() < 10000); // 10ms max
    
    sw.reset();
    assert(true); // Just verify no crash
    
    std::cout << "PASS\n";
}

void test_prefetch() {
    std::cout << "test_prefetch... ";
    
    std::vector<int> data(1000, 42);
    
    // These should not crash
    prefetch_read(data.data());
    prefetch_write(data.data());
    prefetch_read(data.data() + 64, 1);
    
    // Verify data still intact
    assert(data[0] == 42);
    assert(data[999] == 42);
    
    std::cout << "PASS\n";
}

void test_batch_process() {
    std::cout << "test_batch_process... ";
    
    std::vector<uint64_t> data(1000);
    for (size_t i = 0; i < data.size(); ++i) data[i] = i;
    
    uint64_t sum = 0;
    batch_process(data.data(), data.size(), [&](uint64_t& v) {
        sum += v;
    });
    
    uint64_t expected = 0;
    for (size_t i = 0; i < data.size(); ++i) expected += i;
    assert(sum == expected);
    
    std::cout << "PASS\n";
}

void test_memory_view() {
    std::cout << "test_memory_view... ";
    
    std::vector<int> data = {1, 2, 3, 4, 5, 6, 7, 8, 9, 10};
    MemoryView<int> view(data.data(), data.size());
    
    assert(view.size() == 10);
    assert(!view.empty());
    assert(view[0] == 1);
    assert(view[9] == 10);
    
    auto sub = view.subview(2, 3);
    assert(sub.size() == 3);
    assert(sub[0] == 3);
    assert(sub[1] == 4);
    assert(sub[2] == 5);
    
    // Subview larger than remaining
    auto sub2 = view.subview(8, 10);
    assert(sub2.size() == 2);
    assert(sub2[0] == 9);
    assert(sub2[1] == 10);
    
    std::cout << "PASS\n";
}

void test_aligned_allocator() {
    std::cout << "test_aligned_allocator... ";
    
    std::vector<int, AlignedAllocator<int>> vec;
    vec.reserve(100);
    
    for (int i = 0; i < 100; ++i) {
        vec.push_back(i);
    }
    
    // Check alignment of first element
    assert(reinterpret_cast<uintptr_t>(vec.data()) % CACHE_LINE_SIZE == 0);
    
    // Verify data
    for (int i = 0; i < 100; ++i) {
        assert(vec[i] == i);
    }
    
    std::cout << "PASS\n";
}

void test_assume_aligned() {
    std::cout << "test_assume_aligned... ";
    
    alignas(CACHE_LINE_SIZE) int data[10];
    for (int i = 0; i < 10; ++i) data[i] = i;
    
    int* aligned = assume_aligned(data);
    assert(aligned == data);
    
    // Use in computation
    int sum = 0;
    for (int i = 0; i < 10; ++i) sum += aligned[i];
    assert(sum == 45);
    
    std::cout << "PASS\n";
}

int main() {
    std::cout << "Running Cache-Friendly Tests\n";
    std::cout << "============================\n";
    
    test_padded_struct();
    test_atomic_padded();
    test_atomic_padded_concurrent();
    test_spin_wait();
    test_prefetch();
    test_batch_process();
    test_memory_view();
    test_aligned_allocator();
    test_assume_aligned();
    
    std::cout << "\nAll tests passed!\n";
    return 0;
}