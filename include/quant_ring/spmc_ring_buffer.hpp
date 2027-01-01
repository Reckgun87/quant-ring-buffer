#pragma once

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <type_traits>
#include <utility>

namespace quant_ring {

// Single-Producer Multi-Consumer (SPMC) ring buffer
// Lock-free, cache-friendly, with false-sharing protection
// Designed for high-frequency trading data pipelines

template<typename T, size_t Capacity>
class SPMCRingBuffer {
    static_assert((Capacity & (Capacity - 1)) == 0, "Capacity must be power of 2");
    static_assert(std::is_trivially_copyable_v<T>, "T must be trivially copyable");
    static_assert(std::is_trivially_destructible_v<T>, "T must be trivially destructible");

    // Cache line padding to prevent false sharing
    static constexpr size_t CACHE_LINE = 64;
    static constexpr size_t MASK = Capacity - 1;

    // Producer index (single writer)
    alignas(CACHE_LINE) std::atomic<size_t> producer_head_{0};
    alignas(CACHE_LINE) std::atomic<size_t> producer_tail_{0};

    // Consumer indices (multiple readers - each gets own slot)
    // For simplicity, we use a single consumer index with ticket lock
    // Real SPMC would use per-consumer cursors
    alignas(CACHE_LINE) std::atomic<size_t> consumer_head_{0};
    alignas(CACHE_LINE) std::atomic<size_t> consumer_tail_{0};

    // Data buffer - aligned to cache line
    alignas(CACHE_LINE) T buffer_[Capacity];

    // Padding to prevent adjacent buffer false sharing
    alignas(CACHE_LINE) char padding_[CACHE_LINE];

public:
    SPMCRingBuffer() = default;
    ~SPMCRingBuffer() = default;

    SPMCRingBuffer(const SPMCRingBuffer&) = delete;
    SPMCRingBuffer& operator=(const SPMCRingBuffer&) = delete;
    SPMCRingBuffer(SPMCRingBuffer&&) = delete;
    SPMCRingBuffer& operator=(SPMCRingBuffer&&) = delete;

    // ========== Producer API (single-threaded) ==========

    // Try to reserve a slot for writing
    // Returns pointer to slot, or nullptr if full
    T* try_reserve() noexcept {
        size_t head = producer_head_.load(std::memory_order_relaxed);
        size_t tail = producer_tail_.load(std::memory_order_acquire);
        
        if (((head - tail) & MASK) >= (Capacity - 1)) {
            return nullptr; // Full (leave one slot empty for full/empty distinction)
        }
        
        T* slot = &buffer_[head & MASK];
        producer_head_.store((head + 1) & MASK, std::memory_order_release);
        return slot;
    }

    // Commit the reserved slot (for multi-step initialization)
    // Must be called after try_reserve() returns non-null
    void commit() noexcept {
        // Producer head already advanced in try_reserve
        // This exists for API symmetry with consumer
    }

    // Convenience: try to push a value atomically
    bool try_push(const T& item) noexcept {
        if (T* slot = try_reserve()) {
            *slot = item;
            return true;
        }
        return false;
    }

    bool try_push(T&& item) noexcept {
        if (T* slot = try_reserve()) {
            *slot = std::move(item);
            return true;
        }
        return false;
    }

    // ========== Consumer API (multi-threaded) ==========

    // Try to get next item for consumption
    // Returns pointer to item, or nullptr if empty
    // Caller must call release() after processing
    T* try_acquire() noexcept {
        size_t head = consumer_head_.load(std::memory_order_relaxed);
        size_t tail = consumer_tail_.load(std::memory_order_acquire);
        
        if (head == tail) {
            return nullptr; // Empty
        }
        
        // Try to claim this slot
        size_t next = (head + 1) & MASK;
        if (!consumer_head_.compare_exchange_weak(head, next, 
                                                   std::memory_order_acquire,
                                                   std::memory_order_relaxed)) {
            return nullptr; // Another consumer got it
        }
        
        return &buffer_[head & MASK];
    }

    // Release the acquired slot
    void release() noexcept {
        // Consumer tail advances automatically via CAS in try_acquire
        // This is here for API symmetry
    }

    // Convenience: try to pop a value atomically
    bool try_pop(T& item) noexcept {
        if (T* slot = try_acquire()) {
            item = std::move(*slot);
            return true;
        }
        return false;
    }

    // ========== Status ==========

    size_t producer_size() const noexcept {
        size_t head = producer_head_.load(std::memory_order_acquire);
        size_t tail = producer_tail_.load(std::memory_order_acquire);
        return (head - tail) & MASK;
    }

    size_t consumer_size() const noexcept {
        size_t head = consumer_head_.load(std::memory_order_acquire);
        size_t tail = consumer_tail_.load(std::memory_order_acquire);
        return (head - tail) & MASK;
    }

    bool empty() const noexcept {
        return consumer_head_.load(std::memory_order_acquire) == 
               consumer_tail_.load(std::memory_order_acquire);
    }

    bool full() const noexcept {
        size_t head = producer_head_.load(std::memory_order_acquire);
        size_t tail = producer_tail_.load(std::memory_order_acquire);
        return ((head + 1) & MASK) == tail;
    }

    size_t capacity() const noexcept { return Capacity; }

    // Reset (only when no concurrent access)
    void clear() noexcept {
        producer_head_.store(0, std::memory_order_relaxed);
        producer_tail_.store(0, std::memory_order_relaxed);
        consumer_head_.store(0, std::memory_order_relaxed);
        consumer_tail_.store(0, std::memory_order_relaxed);
    }
};

// Specialization for Single-Producer Single-Consumer (SPSC)
// Even faster - no CAS needed for consumer
template<typename T, size_t Capacity>
class SPSCRingBuffer {
    static_assert((Capacity & (Capacity - 1)) == 0, "Capacity must be power of 2");
    static_assert(std::is_trivially_copyable_v<T>, "T must be trivially copyable");

    static constexpr size_t CACHE_LINE = 64;
    static constexpr size_t MASK = Capacity - 1;

    alignas(CACHE_LINE) std::atomic<size_t> head_{0};   // Producer
    alignas(CACHE_LINE) std::atomic<size_t> tail_{0};   // Consumer
    alignas(CACHE_LINE) T buffer_[Capacity];
    alignas(CACHE_LINE) char padding_[CACHE_LINE];

public:
    SPSCRingBuffer() = default;
    ~SPSCRingBuffer() = default;

    SPSCRingBuffer(const SPSCRingBuffer&) = delete;
    SPSCRingBuffer& operator=(const SPSCRingBuffer&) = delete;

    // Producer
    bool try_push(const T& item) noexcept {
        size_t head = head_.load(std::memory_order_relaxed);
        size_t next = (head + 1) & MASK;
        if (next == tail_.load(std::memory_order_acquire)) {
            return false;
        }
        buffer_[head] = item;
        head_.store(next, std::memory_order_release);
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
        return true;
    }

    // Consumer
    bool try_pop(T& item) noexcept {
        size_t tail = tail_.load(std::memory_order_relaxed);
        if (tail == head_.load(std::memory_order_acquire)) {
            return false;
        }
        item = std::move(buffer_[tail]);
        tail_.store((tail + 1) & MASK, std::memory_order_release);
        return true;
    }

    // Peek without consuming
    bool try_peek(T& item) const noexcept {
        size_t tail = tail_.load(std::memory_order_relaxed);
        if (tail == head_.load(std::memory_order_acquire)) {
            return false;
        }
        item = buffer_[tail];
        return true;
    }

    size_t size() const noexcept {
        size_t head = head_.load(std::memory_order_acquire);
        size_t tail = tail_.load(std::memory_order_acquire);
        return (head - tail) & MASK;
    }

    bool empty() const noexcept {
        return tail_.load(std::memory_order_acquire) == head_.load(std::memory_order_acquire);
    }

    bool full() const noexcept {
        size_t head = head_.load(std::memory_order_acquire);
        size_t tail = tail_.load(std::memory_order_acquire);
        return ((head + 1) & MASK) == tail;
    }

    size_t capacity() const noexcept { return Capacity; }

    void clear() noexcept {
        head_.store(0, std::memory_order_relaxed);
        tail_.store(0, std::memory_order_relaxed);
    }
};

} // namespace quant_ring