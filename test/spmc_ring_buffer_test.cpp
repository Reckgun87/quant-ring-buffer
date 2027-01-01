#include "quant_ring/spmc_ring_buffer.hpp"
#include <cassert>
#include <iostream>
#include <thread>
#include <atomic>
#include <vector>

using namespace quant_ring;

void test_spsc_basic() {
    std::cout << "test_spsc_basic... ";
    SPSCRingBuffer<int, 16> ring;
    
    assert(ring.empty());
    assert(!ring.full());
    assert(ring.size() == 0);
    assert(ring.capacity() == 16);
    
    // Push single
    assert(ring.try_push(42));
    assert(ring.size() == 1);
    assert(!ring.empty());
    
    // Pop single
    int val = 0;
    assert(ring.try_pop(val));
    assert(val == 42);
    assert(ring.empty());
    assert(ring.size() == 0);
    
    std::cout << "PASS\n";
}

void test_spsc_wraparound() {
    std::cout << "test_spsc_wraparound... ";
    SPSCRingBuffer<int, 8> ring;
    
    // Fill to capacity - 1 (one slot reserved for full detection)
    for (int i = 0; i < 7; ++i) {
        assert(ring.try_push(i));
    }
    assert(ring.size() == 7);
    assert(!ring.full()); // 8 capacity, 1 reserved = 7 max
    
    // Next push should fail (full)
    assert(!ring.try_push(99));
    assert(ring.full());
    
    // Pop all
    for (int i = 0; i < 7; ++i) {
        int val = -1;
        assert(ring.try_pop(val));
        assert(val == i);
    }
    assert(ring.empty());
    
    // Push again after wrap
    for (int i = 0; i < 7; ++i) {
        assert(ring.try_push(i + 100));
    }
    assert(ring.size() == 7);
    
    std::cout << "PASS\n";
}

void test_spsc_move_semantics() {
    std::cout << "test_spsc_move_semantics... ";
    SPSCRingBuffer<std::vector<int>, 16> ring;
    
    std::vector<int> data = {1, 2, 3, 4, 5};
    assert(ring.try_push(std::move(data)));
    assert(data.empty()); // Moved from
    
    std::vector<int> out;
    assert(ring.try_pop(out));
    assert(out == std::vector<int>({1, 2, 3, 4, 5}));
    
    std::cout << "PASS\n";
}

void test_spsc_peek() {
    std::cout << "test_spsc_peek... ";
    SPSCRingBuffer<int, 16> ring;
    
    ring.try_push(10);
    ring.try_push(20);
    
    int val = 0;
    assert(ring.try_peek(val));
    assert(val == 10);
    assert(ring.size() == 2); // Still there
    
    assert(ring.try_pop(val));
    assert(val == 10);
    assert(ring.size() == 1);
    
    assert(ring.try_peek(val));
    assert(val == 20);
    
    std::cout << "PASS\n";
}

void test_spsc_clear() {
    std::cout << "test_spsc_clear... ";
    SPSCRingBuffer<int, 16> ring;
    
    for (int i = 0; i < 10; ++i) ring.try_push(i);
    assert(ring.size() == 10);
    
    ring.clear();
    assert(ring.empty());
    assert(ring.size() == 0);
    
    // Should be able to push again
    assert(ring.try_push(99));
    assert(ring.size() == 1);
    
    std::cout << "PASS\n";
}

void test_spmc_basic() {
    std::cout << "test_spmc_basic... ";
    SPMCRingBuffer<int, 16> ring;
    
    assert(ring.empty());
    assert(ring.producer_size() == 0);
    assert(ring.consumer_size() == 0);
    
    // Producer pushes
    assert(ring.try_push(1));
    assert(ring.try_push(2));
    assert(ring.producer_size() == 2);
    
    // Consumer acquires
    int* slot = ring.try_acquire();
    assert(slot != nullptr);
    assert(*slot == 1);
    assert(ring.consumer_size() == 1);
    
    // Release (consumer tail advances automatically)
    ring.release();
    assert(ring.consumer_size() == 0); // Actually consumer head advanced
    
    // Second consumer gets next
    slot = ring.try_acquire();
    assert(slot != nullptr);
    assert(*slot == 2);
    
    std::cout << "PASS\n";
}

void test_spmc_concurrent() {
    std::cout << "test_spmc_concurrent... ";
    SPMCRingBuffer<uint64_t, 65536> ring;
    std::atomic<bool> done{false};
    std::atomic<uint64_t> produced{0};
    std::atomic<uint64_t> consumed{0};
    std::atomic<uint64_t> errors{0};
    const int NUM_CONSUMERS = 4;
    const uint64_t ITEMS_PER_PRODUCER = 10000;
    
    std::vector<std::thread> consumers;
    for (int c = 0; c < NUM_CONSUMERS; ++c) {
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
    
    // Producer
    for (uint64_t i = 0; i < ITEMS_PER_PRODUCER; ++i) {
        while (!ring.try_push(i)) {
            std::this_thread::yield();
        }
        produced.fetch_add(1, std::memory_order_relaxed);
    }
    
    done.store(true, std::memory_order_release);
    for (auto& t : consumers) t.join();
    
    assert(produced.load() == ITEMS_PER_PRODUCER);
    assert(consumed.load() == ITEMS_PER_PRODUCER);
    
    std::cout << "PASS\n";
}

void test_spmc_wraparound() {
    std::cout << "test_spmc_wraparound... ";
    SPMCRingBuffer<int, 8> ring;
    
    // Fill
    for (int i = 0; i < 7; ++i) {
        assert(ring.try_push(i));
    }
    assert(ring.full());
    
    // Consume some
    int val;
    assert(ring.try_pop(val)); assert(val == 0);
    assert(ring.try_pop(val)); assert(val == 1);
    
    // Produce more (wrap)
    assert(ring.try_push(100));
    assert(ring.try_push(101));
    
    // Consume rest
    for (int i = 2; i < 7; ++i) {
        assert(ring.try_pop(val)); assert(val == i);
    }
    assert(ring.try_pop(val)); assert(val == 100);
    assert(ring.try_pop(val)); assert(val == 101);
    assert(ring.empty());
    
    std::cout << "PASS\n";
}

int main() {
    std::cout << "Running SPMC/SPSC Ring Buffer Tests\n";
    std::cout << "====================================\n";
    
    test_spsc_basic();
    test_spsc_wraparound();
    test_spsc_move_semantics();
    test_spsc_peek();
    test_spsc_clear();
    test_spmc_basic();
    test_spmc_concurrent();
    test_spmc_wraparound();
    
    std::cout << "\nAll tests passed!\n";
    return 0;
}