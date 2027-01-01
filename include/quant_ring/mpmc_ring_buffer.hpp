#pragma once

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <type_traits>
#include <utility>
#include <vector>

namespace quant_ring {

// Multi-Producer Multi-Consumer (MPMC) ring buffer
// Lock-free using atomic indices with exponential backoff
// Based on Dmitry Vyukov's bounded MPMC queue

template<typename T, size_t Capacity>
class MPMCRingBuffer {
    static_assert((Capacity & (Capacity - 1)) == 0, "Capacity must be power of 2");
    static_assert(std::is_trivially_copyable_v<T>, "T must be trivially copyable");
    static_assert(std::is_trivially_destructible_v<T>, "T must be trivially destructible");

    static constexpr size_t CACHE_LINE = 64;
    static constexpr size_t MASK = Capacity - 1;

    struct Cell {
        std::atomic<size_t> sequence;
        T data;
    };

    alignas(CACHE_LINE) std::vector<Cell> buffer_;
    alignas(CACHE_LINE) std::atomic<size_t> enqueue_pos_{0};
    alignas(CACHE_LINE) std::atomic<size_t> dequeue_pos_{0};

public:
    MPMCRingBuffer() : buffer_(Capacity) {
        for (size_t i = 0; i < Capacity; ++i) {
            buffer_[i].sequence.store(i, std::memory_order_relaxed);
        }
    }

    ~MPMCRingBuffer() = default;
    MPMCRingBuffer(const MPMCRingBuffer&) = delete;
    MPMCRingBuffer& operator=(const MPMCRingBuffer&) = delete;
    MPMCRingBuffer(MPMCRingBuffer&&) = delete;
    MPMCRingBuffer& operator=(MPMCRingBuffer&&) = delete;

    // Producer: try to enqueue item
    bool try_enqueue(const T& item) noexcept {
        Cell* cell;
        size_t pos = enqueue_pos_.load(std::memory_order_relaxed);
        
        while (true) {
            cell = &buffer_[pos & MASK];
            size_t seq = cell->sequence.load(std::memory_order_acquire);
            intptr_t diff = static_cast<intptr_t>(seq) - static_cast<intptr_t>(pos);
            
            if (diff == 0) {
                // Slot available, try to claim it
                if (enqueue_pos_.compare_exchange_weak(pos, pos + 1, 
                                                        std::memory_order_relaxed,
                                                        std::memory_order_relaxed)) {
                    break;
                }
            } else if (diff < 0) {
                // Queue is full
                return false;
            } else {
                // Another producer beat us, retry
                pos = enqueue_pos_.load(std::memory_order_relaxed);
            }
        }
        
        // Write data
        cell->data = item;
        cell->sequence.store(pos + 1, std::memory_order_release);
        return true;
    }

    bool try_enqueue(T&& item) noexcept {
        Cell* cell;
        size_t pos = enqueue_pos_.load(std::memory_order_relaxed);
        
        while (true) {
            cell = &buffer_[pos & MASK];
            size_t seq = cell->sequence.load(std::memory_order_acquire);
            intptr_t diff = static_cast<intptr_t>(seq) - static_cast<intptr_t>(pos);
            
            if (diff == 0) {
                if (enqueue_pos_.compare_exchange_weak(pos, pos + 1,
                                                        std::memory_order_relaxed,
                                                        std::memory_order_relaxed)) {
                    break;
                }
            } else if (diff < 0) {
                return false;
            } else {
                pos = enqueue_pos_.load(std::memory_order_relaxed);
            }
        }
        
        cell->data = std::move(item);
        cell->sequence.store(pos + 1, std::memory_order_release);
        return true;
    }

    // Consumer: try to dequeue item
    bool try_dequeue(T& item) noexcept {
        Cell* cell;
        size_t pos = dequeue_pos_.load(std::memory_order_relaxed);
        
        while (true) {
            cell = &buffer_[pos & MASK];
            size_t seq = cell->sequence.load(std::memory_order_acquire);
            intptr_t diff = static_cast<intptr_t>(seq) - static_cast<intptr_t>(pos + 1);
            
            if (diff == 0) {
                if (dequeue_pos_.compare_exchange_weak(pos, pos + 1,
                                                        std::memory_order_relaxed,
                                                        std::memory_order_relaxed)) {
                    break;
                }
            } else if (diff < 0) {
                // Queue is empty
                return false;
            } else {
                pos = dequeue_pos_.load(std::memory_order_relaxed);
            }
        }
        
        // Read data
        item = std::move(cell->data);
        cell->sequence.store(pos + Capacity, std::memory_order_release);
        return true;
    }

    // Batch enqueue (more efficient for multiple items)
    size_t try_enqueue_batch(const T* items, size_t count) noexcept {
        size_t enqueued = 0;
        for (size_t i = 0; i < count; ++i) {
            if (!try_enqueue(items[i])) break;
            ++enqueued;
        }
        return enqueued;
    }

    // Batch dequeue
    size_t try_dequeue_batch(T* items, size_t count) noexcept {
        size_t dequeued = 0;
        for (size_t i = 0; i < count; ++i) {
            if (!try_dequeue(items[i])) break;
            ++dequeued;
        }
        return dequeued;
    }

    size_t size() const noexcept {
        size_t enq = enqueue_pos_.load(std::memory_order_acquire);
        size_t deq = dequeue_pos_.load(std::memory_order_acquire);
        return enq - deq;
    }

    bool empty() const noexcept {
        return size() == 0;
    }

    bool full() const noexcept {
        return size() >= Capacity;
    }

    size_t capacity() const noexcept { return Capacity; }

    void clear() noexcept {
        size_t enq = enqueue_pos_.load(std::memory_order_relaxed);
        size_t deq = dequeue_pos_.load(std::memory_order_relaxed);
        while (deq < enq) {
            T dummy;
            try_dequeue(dummy);
            deq = dequeue_pos_.load(std::memory_order_relaxed);
        }
    }
};

// Wait-free single-producer ring buffer with event counting
// Uses eventcount for efficient blocking wait
template<typename T, size_t Capacity>
class SPSCEventCountRingBuffer {
    static_assert((Capacity & (Capacity - 1)) == 0, "Capacity must be power of 2");
    static_assert(std::is_trivially_copyable_v<T>, "T must be trivially copyable");

    static constexpr size_t MASK = Capacity - 1;

    alignas(64) std::atomic<size_t> head_{0};
    alignas(64) std::atomic<size_t> tail_{0};
    alignas(64) T buffer_[Capacity];
    
    // Event count for wait-free notification
    class EventCount {
        std::atomic<uint32_t> count_{0};
        std::atomic<uint32_t> waiters_{0};
        
    public:
        void notify() noexcept {
            count_.fetch_add(1, std::memory_order_release);
        }
        
        uint32_t prepare_wait() noexcept {
            waiters_.fetch_add(1, std::memory_order_acquire);
            return count_.load(std::memory_order_acquire);
        }
        
        bool wait(uint32_t old_count) noexcept {
            // Spin briefly
            for (int i = 0; i < 1000; ++i) {
                if (count_.load(std::memory_order_acquire) != old_count) {
                    waiters_.fetch_sub(1, std::memory_order_release);
                    return true;
                }
                __builtin_ia32_pause();
            }
            waiters_.fetch_sub(1, std::memory_order_release);
            return false;
        }
    };
    
    EventCount event_count_;

public:
    SPSCEventCountRingBuffer() = default;
    
    bool try_push(const T& item) noexcept {
        size_t head = head_.load(std::memory_order_relaxed);
        size_t next = (head + 1) & MASK;
        if (next == tail_.load(std::memory_order_acquire)) {
            return false;
        }
        buffer_[head] = item;
        head_.store(next, std::memory_order_release);
        event_count_.notify();
        return true;
    }
    
    bool try_push(T&& item) noexcept {
        size_t head = head_.load(std::memory_order_relaxed);
        size_t next = (head + 1) & MASK;
        if (next == tail_.load(std::memory_order_acquire)) {
            return false;
        }
        buffer_[head] = std::move(item);
        head_.store(next, std::memory_order_release);
        event_count_.notify();
        return true;
    }
    
    bool try_pop(T& item) noexcept {
        size_t tail = tail_.load(std::memory_order_relaxed);
        if (tail == head_.load(std::memory_order_acquire)) {
            return false;
        }
        item = std::move(buffer_[tail]);
        tail_.store((tail + 1) & MASK, std::memory_order_release);
        return true;
    }
    
    // Blocking pop with event count
    T pop() noexcept {
        T item;
        while (!try_pop(item)) {
            uint32_t key = event_count_.prepare_wait();
            if (try_pop(item)) return item;
            event_count_.wait(key);
        }
        return item;
    }
    
    size_t size() const noexcept {
        size_t head = head_.load(std::memory_order_acquire);
        size_t tail = tail_.load(std::memory_order_acquire);
        return (head - tail) & MASK;
    }
    
    bool empty() const noexcept {
        return tail_.load(std::memory_order_acquire) == head_.load(std::memory_order_acquire);
    }
    
    size_t capacity() const noexcept { return Capacity; }
};

} // namespace quant_ring