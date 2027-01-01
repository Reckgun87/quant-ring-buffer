#pragma once

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <type_traits>

namespace quant_ring {

// Lock-free bounded ring buffers for passing fixed-size messages between
// threads. Both implementations use IEEE-754-free monotonic counters and
// require the payload to be trivially copyable, so a slot can be written and
// read with a plain assignment guarded by acquire/release ordering.
//
// Capacity is the number of usable slots and must be a power of two.

// ---------------------------------------------------------------------------
// SPSCRingBuffer: single producer, single consumer.
//
// The producer owns head_ (next write index), the consumer owns tail_ (next
// read index). Indices run free (they wrap at 2^64, not at Capacity), so the
// power-of-two mask is only applied when indexing the storage array. This
// allows all Capacity slots to be used and makes the full/empty checks exact:
//
//   empty : head == tail
//   full  : head - tail == Capacity
//
// Memory ordering:
//   producer: load tail (acquire) -> write slot -> store head (release)
//   consumer: load head (acquire) -> read slot  -> store tail (release)
//
// The producer never touches tail_ and the consumer never touches head_, so
// each side has exactly one writer and no CAS is needed. head_ and tail_ sit
// on separate cache lines to avoid false sharing.
// ---------------------------------------------------------------------------
template <typename T, std::size_t Capacity>
class SPSCRingBuffer {
    static_assert(Capacity >= 2, "Capacity must be at least 2");
    static_assert((Capacity & (Capacity - 1)) == 0, "Capacity must be a power of two");
    static_assert(std::is_trivially_copyable_v<T>,
                  "SPSCRingBuffer requires a trivially copyable payload");

    static constexpr std::size_t kCacheLine = 64;
    static constexpr std::size_t kMask = Capacity - 1;

public:
    SPSCRingBuffer() noexcept = default;
    ~SPSCRingBuffer() = default;

    SPSCRingBuffer(const SPSCRingBuffer&) = delete;
    SPSCRingBuffer& operator=(const SPSCRingBuffer&) = delete;
    SPSCRingBuffer(SPSCRingBuffer&&) = delete;
    SPSCRingBuffer& operator=(SPSCRingBuffer&&) = delete;

    // Producer side only.
    bool try_push(const T& item) noexcept {
        const std::uint64_t head = head_.load(std::memory_order_relaxed);
        const std::uint64_t tail = tail_.load(std::memory_order_acquire);
        if (head - tail >= Capacity) {
            return false;
        }
        buffer_[head & kMask] = item;
        head_.store(head + 1, std::memory_order_release);
        return true;
    }

    // Consumer side only.
    bool try_pop(T& out) noexcept {
        const std::uint64_t tail = tail_.load(std::memory_order_relaxed);
        if (tail == head_.load(std::memory_order_acquire)) {
            return false;
        }
        out = buffer_[tail & kMask];
        tail_.store(tail + 1, std::memory_order_release);
        return true;
    }

    // Consumer side only. Same as try_pop but does not advance the tail.
    bool try_peek(T& out) const noexcept {
        const std::uint64_t tail = tail_.load(std::memory_order_relaxed);
        if (tail == head_.load(std::memory_order_acquire)) {
            return false;
        }
        out = buffer_[tail & kMask];
        return true;
    }

    // Approximate: exact for a quiescent buffer, otherwise the number of
    // completed pushes not yet observed by the consumer.
    std::size_t size() const noexcept {
        const std::uint64_t tail = tail_.load(std::memory_order_acquire);
        const std::uint64_t head = head_.load(std::memory_order_acquire);
        return static_cast<std::size_t>(head - tail);
    }

    bool empty() const noexcept {
        const std::uint64_t tail = tail_.load(std::memory_order_acquire);
        return tail == head_.load(std::memory_order_acquire);
    }

    bool full() const noexcept { return size() == Capacity; }

    static constexpr std::size_t capacity() noexcept { return Capacity; }

    // Only safe when no producer or consumer is active.
    void clear() noexcept {
        head_.store(0, std::memory_order_relaxed);
        tail_.store(0, std::memory_order_relaxed);
    }

private:
    alignas(kCacheLine) std::atomic<std::uint64_t> head_{0};
    alignas(kCacheLine) std::atomic<std::uint64_t> tail_{0};
    alignas(kCacheLine) T buffer_[Capacity]{};
};

// ---------------------------------------------------------------------------
// MPMCRingBuffer: multi producer, multi consumer.
//
// Bounded MPMC queue using the classic per-cell sequence-number algorithm
// (D. Vyukov, "Bounded MPMC queue", 2010). Each cell carries its own sequence
// number so that concurrent producers and consumers can claim slots with a
// single CAS on the shared position counter and then operate on disjoint
// cells.
//
// For a cell at index i, seq stores the free-running position for which it is
// available:
//   seq == i                 -> ready for producer at position i
//   seq == i + Capacity      -> ready for consumer at position i (after wrap)
//   otherwise                -> another thread is using the cell
//
// This is slower than the SPSC fast path (one CAS per enqueue/dequeue plus
// per-cell cache misses) and is intended for fan-in/fan-out queues, not the
// single-producer hot path.
// ---------------------------------------------------------------------------
template <typename T, std::size_t Capacity>
class MPMCRingBuffer {
    static_assert(Capacity >= 2, "Capacity must be at least 2");
    static_assert((Capacity & (Capacity - 1)) == 0, "Capacity must be a power of two");
    static_assert(std::is_trivially_copyable_v<T>,
                  "MPMCRingBuffer requires a trivially copyable payload");

    static constexpr std::size_t kCacheLine = 64;
    static constexpr std::size_t kMask = Capacity - 1;

    struct Cell {
        std::atomic<std::size_t> seq{0};
        T value{};
    };

public:
    MPMCRingBuffer() noexcept {
        for (std::size_t i = 0; i < Capacity; ++i) {
            cells_[i].seq.store(i, std::memory_order_relaxed);
        }
    }

    ~MPMCRingBuffer() = default;

    MPMCRingBuffer(const MPMCRingBuffer&) = delete;
    MPMCRingBuffer& operator=(const MPMCRingBuffer&) = delete;
    MPMCRingBuffer(MPMCRingBuffer&&) = delete;
    MPMCRingBuffer& operator=(MPMCRingBuffer&&) = delete;

    bool try_push(const T& item) noexcept {
        std::size_t pos = enqueue_pos_.load(std::memory_order_relaxed);
        Cell* cell = nullptr;
        for (;;) {
            cell = &cells_[pos & kMask];
            const std::size_t seq = cell->seq.load(std::memory_order_acquire);
            const std::intptr_t diff =
                static_cast<std::intptr_t>(seq) - static_cast<std::intptr_t>(pos);
            if (diff == 0) {
                if (enqueue_pos_.compare_exchange_weak(
                        pos, pos + 1, std::memory_order_relaxed)) {
                    break;
                }
                // CAS failed; pos was reloaded with the current value.
            } else if (diff < 0) {
                return false;  // Cell still occupied by an unread value: full.
            } else {
                pos = enqueue_pos_.load(std::memory_order_relaxed);
            }
        }
        cell->value = item;
        cell->seq.store(pos + 1, std::memory_order_release);
        return true;
    }

    bool try_pop(T& out) noexcept {
        std::size_t pos = dequeue_pos_.load(std::memory_order_relaxed);
        Cell* cell = nullptr;
        for (;;) {
            cell = &cells_[pos & kMask];
            const std::size_t seq = cell->seq.load(std::memory_order_acquire);
            const std::intptr_t diff =
                static_cast<std::intptr_t>(seq) - static_cast<std::intptr_t>(pos + 1);
            if (diff == 0) {
                if (dequeue_pos_.compare_exchange_weak(
                        pos, pos + 1, std::memory_order_relaxed)) {
                    break;
                }
            } else if (diff < 0) {
                return false;  // Cell not yet published: empty.
            } else {
                pos = dequeue_pos_.load(std::memory_order_relaxed);
            }
        }
        out = cell->value;
        cell->seq.store(pos + Capacity, std::memory_order_release);
        return true;
    }

    // Approximate number of items in flight.
    std::size_t size() const noexcept {
        const std::size_t deq = dequeue_pos_.load(std::memory_order_acquire);
        const std::size_t enq = enqueue_pos_.load(std::memory_order_acquire);
        const std::size_t diff = enq - deq;
        return diff > Capacity ? Capacity : diff;
    }

    bool empty() const noexcept { return size() == 0; }
    bool full() const noexcept { return size() == Capacity; }

    static constexpr std::size_t capacity() noexcept { return Capacity; }

    // Only safe when no producer or consumer is active.
    void clear() noexcept {
        for (std::size_t i = 0; i < Capacity; ++i) {
            cells_[i].seq.store(i, std::memory_order_relaxed);
        }
        enqueue_pos_.store(0, std::memory_order_relaxed);
        dequeue_pos_.store(0, std::memory_order_relaxed);
    }

private:
    alignas(kCacheLine) std::atomic<std::size_t> enqueue_pos_{0};
    alignas(kCacheLine) std::atomic<std::size_t> dequeue_pos_{0};
    alignas(kCacheLine) Cell cells_[Capacity];
};

}  // namespace quant_ring
