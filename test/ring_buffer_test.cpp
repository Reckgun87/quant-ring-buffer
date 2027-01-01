#include "quant_ring/ring_buffer.hpp"

#include <atomic>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <thread>
#include <vector>

using namespace quant_ring;

// Always-on check: assert() disappears under NDEBUG (Release), which would
// silently turn CI runs into no-ops.
#define CHECK(cond)                                                              \
    do {                                                                         \
        if (!(cond)) {                                                           \
            std::fprintf(stderr, "CHECK FAILED %s:%d: %s\n", __FILE__, __LINE__, \
                         #cond);                                                 \
            std::abort();                                                        \
        }                                                                        \
    } while (0)

namespace {

void test_spsc_basic() {
    std::printf("test_spsc_basic... ");
    SPSCRingBuffer<int, 16> ring;

    CHECK(ring.empty());
    CHECK(!ring.full());
    CHECK(ring.size() == 0);
    CHECK(ring.capacity() == 16);

    CHECK(ring.try_push(42));
    CHECK(!ring.empty());
    CHECK(ring.size() == 1);

    int value = 0;
    CHECK(ring.try_peek(value));
    CHECK(value == 42);
    CHECK(ring.size() == 1);

    CHECK(ring.try_pop(value));
    CHECK(value == 42);
    CHECK(ring.empty());
    CHECK(ring.size() == 0);
    CHECK(!ring.try_pop(value));

    std::printf("PASS\n");
}

void test_spsc_full_capacity_and_wraparound() {
    std::printf("test_spsc_full_capacity_and_wraparound... ");
    SPSCRingBuffer<int, 8> ring;

    // All Capacity slots are usable.
    for (int i = 0; i < 8; ++i) {
        CHECK(ring.try_push(i));
    }
    CHECK(ring.full());
    CHECK(ring.size() == 8);
    CHECK(!ring.try_push(99));

    int value = -1;
    CHECK(ring.try_pop(value) && value == 0);
    CHECK(ring.try_push(100));
    CHECK(ring.full());

    for (int expected : {1, 2, 3, 4, 5, 6, 7, 100}) {
        CHECK(ring.try_pop(value) && value == expected);
    }
    CHECK(ring.empty());

    // Multiple wraps.
    for (int round = 0; round < 100; ++round) {
        for (int i = 0; i < 8; ++i) {
            CHECK(ring.try_push(round * 1000 + i));
        }
        for (int i = 0; i < 8; ++i) {
            CHECK(ring.try_pop(value) && value == round * 1000 + i);
        }
    }

    std::printf("PASS\n");
}

struct Payload {
    std::uint64_t seq;
    std::uint64_t timestamp;
    std::uint32_t type;
    std::uint32_t flags;
    std::uint64_t payload[3];
};

void test_spsc_struct_payload() {
    std::printf("test_spsc_struct_payload... ");
    SPSCRingBuffer<Payload, 64> ring;

    for (std::uint64_t i = 0; i < 64; ++i) {
        Payload p{i, i * 10, static_cast<std::uint32_t>(i), 0, {i, i + 1, i + 2}};
        CHECK(ring.try_push(p));
    }
    CHECK(ring.full());

    for (std::uint64_t i = 0; i < 64; ++i) {
        Payload p{};
        CHECK(ring.try_pop(p));
        CHECK(p.seq == i);
        CHECK(p.timestamp == i * 10);
        CHECK(p.type == i);
        CHECK(p.payload[0] == i && p.payload[1] == i + 1 && p.payload[2] == i + 2);
    }
    CHECK(ring.empty());

    std::printf("PASS\n");
}

void test_spsc_concurrent() {
    std::printf("test_spsc_concurrent... ");
    constexpr std::uint64_t kItems = 1'000'000;
    SPSCRingBuffer<std::uint64_t, 1024> ring;

    std::thread producer([&] {
        for (std::uint64_t i = 0; i < kItems; ++i) {
            while (!ring.try_push(i)) {
                std::this_thread::yield();
            }
        }
    });

    std::thread consumer([&] {
        std::uint64_t expected = 0;
        std::uint64_t value = 0;
        while (expected < kItems) {
            if (ring.try_pop(value)) {
                CHECK(value == expected);  // order + no loss + no duplication
                ++expected;
            } else {
                std::this_thread::yield();
            }
        }
    });

    producer.join();
    consumer.join();
    CHECK(ring.empty());

    std::printf("PASS\n");
}

void test_mpmc_basic() {
    std::printf("test_mpmc_basic... ");
    MPMCRingBuffer<int, 8> ring;

    CHECK(ring.empty());
    CHECK(ring.size() == 0);

    for (int i = 0; i < 8; ++i) {
        CHECK(ring.try_push(i));
    }
    CHECK(ring.full());
    CHECK(ring.size() == 8);
    CHECK(!ring.try_push(99));

    int value = -1;
    CHECK(ring.try_pop(value) && value == 0);
    CHECK(ring.try_push(100));

    for (int expected : {1, 2, 3, 4, 5, 6, 7, 100}) {
        CHECK(ring.try_pop(value) && value == expected);
    }
    CHECK(ring.empty());
    CHECK(!ring.try_pop(value));

    // Wraparound over several laps.
    for (int round = 0; round < 100; ++round) {
        for (int i = 0; i < 8; ++i) {
            CHECK(ring.try_push(round * 1000 + i));
        }
        for (int i = 0; i < 8; ++i) {
            CHECK(ring.try_pop(value) && value == round * 1000 + i);
        }
    }

    std::printf("PASS\n");
}

void test_mpmc_concurrent() {
    std::printf("test_mpmc_concurrent... ");
    constexpr int kProducers = 4;
    constexpr int kConsumers = 4;
    constexpr std::uint64_t kPerProducer = 50'000;
    constexpr std::uint64_t kTotal = kProducers * kPerProducer;

    MPMCRingBuffer<std::uint64_t, 512> ring;
    std::vector<std::atomic<unsigned>> seen(kTotal);
    for (auto& s : seen) s.store(0);

    std::atomic<std::uint64_t> consumed{0};
    std::atomic<std::uint64_t> duplicates{0};

    std::vector<std::thread> producers;
    for (int p = 0; p < kProducers; ++p) {
        producers.emplace_back([&, p] {
            for (std::uint64_t i = 0; i < kPerProducer; ++i) {
                const std::uint64_t value = static_cast<std::uint64_t>(p) * kPerProducer + i;
                while (!ring.try_push(value)) {
                    std::this_thread::yield();
                }
            }
        });
    }

    std::vector<std::thread> consumers;
    for (int c = 0; c < kConsumers; ++c) {
        consumers.emplace_back([&] {
            std::uint64_t value = 0;
            while (consumed.load(std::memory_order_relaxed) < kTotal) {
                if (ring.try_pop(value)) {
                    CHECK(value < kTotal);
                    if (seen[value].fetch_add(1, std::memory_order_relaxed) != 0) {
                        duplicates.fetch_add(1, std::memory_order_relaxed);
                    }
                    consumed.fetch_add(1, std::memory_order_relaxed);
                } else {
                    std::this_thread::yield();
                }
            }
        });
    }

    for (auto& t : producers) t.join();
    for (auto& t : consumers) t.join();

    CHECK(duplicates.load() == 0);
    CHECK(consumed.load() == kTotal);
    for (std::uint64_t i = 0; i < kTotal; ++i) {
        CHECK(seen[i].load() == 1);
    }
    CHECK(ring.empty());

    std::printf("PASS\n");
}

}  // namespace

int main() {
    std::printf("Running ring buffer tests\n");
    std::printf("=========================\n");

    test_spsc_basic();
    test_spsc_full_capacity_and_wraparound();
    test_spsc_struct_payload();
    test_spsc_concurrent();
    test_mpmc_basic();
    test_mpmc_concurrent();

    std::printf("\nAll tests passed!\n");
    return 0;
}
