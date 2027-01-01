#pragma once

#include <cstddef>
#include <cstdint>
#include <type_traits>
#include <new>
#include <memory>

namespace quant_ring {

// Cache-friendly utilities for low-latency systems

// Cache line size (typical x86)
constexpr size_t CACHE_LINE_SIZE = 64;

// Align to cache line boundary
template<typename T>
using cache_aligned = std::aligned_storage<sizeof(T), CACHE_LINE_SIZE>::type;

// Prevent false sharing by padding to cache line
template<typename T>
struct alignas(CACHE_LINE_SIZE) Padded {
    T value;
    
    Padded() = default;
    Padded(const T& v) : value(v) {}
    Padded(T&& v) : value(std::move(v)) {}
    
    Padded& operator=(const T& v) { value = v; return *this; }
    Padded& operator=(T&& v) { value = std::move(v); return *this; }
    
    operator T&() { return value; }
    operator const T&() const { return value; }
    T* operator->() { return &value; }
    const T* operator->() const { return &value; }
};

// Atomic with cache line padding
template<typename T>
struct alignas(CACHE_LINE_SIZE) AtomicPadded {
    std::atomic<T> value;
    
    AtomicPadded() = default;
    AtomicPadded(T v) : value(v) {}
    
    T load(std::memory_order order = std::memory_order_seq_cst) const noexcept {
        return value.load(order);
    }
    
    void store(T v, std::memory_order order = std::memory_order_seq_cst) noexcept {
        value.store(v, order);
    }
    
    T exchange(T v, std::memory_order order = std::memory_order_seq_cst) noexcept {
        return value.exchange(v, order);
    }
    
    bool compare_exchange_weak(T& expected, T desired,
                                std::memory_order success,
                                std::memory_order failure) noexcept {
        return value.compare_exchange_weak(expected, desired, success, failure);
    }
    
    bool compare_exchange_strong(T& expected, T desired,
                                  std::memory_order success,
                                  std::memory_order failure) noexcept {
        return value.compare_exchange_strong(expected, desired, success, failure);
    }
    
    operator T() const noexcept { return value.load(); }
};

// Prefetch hints
inline void prefetch_read(const void* ptr, int locality = 3) noexcept {
    __builtin_prefetch(ptr, 0, locality);
}

inline void prefetch_write(const void* ptr, int locality = 3) noexcept {
    __builtin_prefetch(ptr, 1, locality);
}

// Branch prediction hints
#define LIKELY(x)   __builtin_expect(!!(x), 1)
#define UNLIKELY(x) __builtin_expect(!!(x), 0)

// Force inline for hot paths
#if defined(__GNUC__) || defined(__clang__)
#define FORCE_INLINE __attribute__((always_inline)) inline
#elif defined(_MSC_VER)
#define FORCE_INLINE __forceinline
#else
#define FORCE_INLINE inline
#endif

// Assume aligned pointer
template<typename T>
FORCE_INLINE T* assume_aligned(T* ptr, size_t alignment = CACHE_LINE_SIZE) noexcept {
    #if defined(__GNUC__) || defined(__clang__)
    return static_cast<T*>(__builtin_assume_aligned(ptr, alignment));
    #else
    return ptr;
    #endif
}

// Memory barriers
FORCE_INLINE void compiler_barrier() noexcept {
    __asm__ __volatile__("" ::: "memory");
}

FORCE_INLINE void cpu_relax() noexcept {
    #if defined(__x86_64__) || defined(_M_X64) || defined(__i386__) || defined(_M_IX86)
    __asm__ __volatile__("pause" ::: "memory");
    #elif defined(__aarch64__)
    __asm__ __volatile__("yield" ::: "memory");
    #else
    compiler_barrier();
    #endif
}

// Spin wait with exponential backoff
class SpinWait {
    unsigned count_ = 0;
    
public:
    FORCE_INLINE void spin() noexcept {
        if (count_ < 16) {
            cpu_relax();
            ++count_;
        } else if (count_ < 32) {
            // Yield to OS
            #if defined(_WIN32)
            SwitchToThread();
            #else
            sched_yield();
            #endif
            ++count_;
        } else {
            std::this_thread::yield();
        }
    }
    
    FORCE_INLINE void reset() noexcept { count_ = 0; }
};

// Cache-friendly batch operations
template<typename T, typename Func>
FORCE_INLINE void batch_process(T* data, size_t count, Func&& func) {
    // Process in chunks of cache line
    constexpr size_t ELEMENTS_PER_LINE = CACHE_LINE_SIZE / sizeof(T);
    
    for (size_t i = 0; i < count; i += ELEMENTS_PER_LINE) {
        size_t chunk = std::min(ELEMENTS_PER_LINE, count - i);
        prefetch_read(&data[i + ELEMENTS_PER_LINE]);
        
        for (size_t j = 0; j < chunk; ++j) {
            func(data[i + j]);
        }
    }
}

// Zero-copy memory view
template<typename T>
class MemoryView {
    T* ptr_;
    size_t count_;
    
public:
    MemoryView() noexcept : ptr_(nullptr), count_(0) {}
    MemoryView(T* ptr, size_t count) noexcept : ptr_(ptr), count_(count) {}
    
    T* data() noexcept { return ptr_; }
    const T* data() const noexcept { return ptr_; }
    size_t size() const noexcept { return count_; }
    bool empty() const noexcept { return count_ == 0; }
    
    T& operator[](size_t i) noexcept { return ptr_[i]; }
    const T& operator[](size_t i) const noexcept { return ptr_[i]; }
    
    MemoryView<T> subview(size_t offset, size_t count) noexcept {
        return MemoryView<T>(ptr_ + offset, std::min(count, count_ - offset));
    }
};

// Aligned allocator for containers
template<typename T, size_t Alignment = CACHE_LINE_SIZE>
class AlignedAllocator {
public:
    using value_type = T;
    
    AlignedAllocator() noexcept = default;
    
    template<typename U>
    AlignedAllocator(const AlignedAllocator<U, Alignment>&) noexcept {}
    
    T* allocate(size_t n) {
        if (n > size_t(-1) / sizeof(T)) throw std::bad_alloc();
        void* ptr = aligned_alloc(Alignment, n * sizeof(T));
        if (!ptr) throw std::bad_alloc();
        return static_cast<T*>(ptr);
    }
    
    void deallocate(T* ptr, size_t) noexcept {
        std::free(ptr);
    }
    
    template<typename U>
    struct rebind { using other = AlignedAllocator<U, Alignment>; };
};

template<typename T, size_t A, typename U, size_t B>
bool operator==(const AlignedAllocator<T, A>&, const AlignedAllocator<U, B>&) noexcept {
    return A == B;
}

template<typename T, size_t A, typename U, size_t B>
bool operator!=(const AlignedAllocator<T, A>&, const AlignedAllocator<U, B>&) noexcept {
    return A != B;
}

} // namespace quant_ring