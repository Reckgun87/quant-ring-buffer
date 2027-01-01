#pragma once

#include <algorithm>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <new>
#include <thread>
#include <utility>

#if defined(_WIN32)
#include <windows.h>
#elif defined(__linux__)
#include <sched.h>
#endif

namespace quant_ring {

// Cache-friendly utilities for low-latency systems.

constexpr std::size_t CACHE_LINE_SIZE = 64;

// Prevent false sharing by padding to a cache line.
template <typename T>
struct alignas(CACHE_LINE_SIZE) Padded {
    T value{};

    Padded() = default;
    explicit Padded(const T& v) : value(v) {}
    explicit Padded(T&& v) : value(std::move(v)) {}

    Padded& operator=(const T& v) {
        value = v;
        return *this;
    }
    Padded& operator=(T&& v) {
        value = std::move(v);
        return *this;
    }

    operator T&() { return value; }
    operator const T&() const { return value; }
    T* operator->() { return &value; }
    const T* operator->() const { return &value; }
};

// Atomic with cache line padding.
template <typename T>
struct alignas(CACHE_LINE_SIZE) AtomicPadded {
    std::atomic<T> value{};

    AtomicPadded() = default;
    explicit AtomicPadded(T v) : value(v) {}

    T load(std::memory_order order = std::memory_order_seq_cst) const noexcept {
        return value.load(order);
    }

    void store(T v, std::memory_order order = std::memory_order_seq_cst) noexcept {
        value.store(v, order);
    }

    T exchange(T v, std::memory_order order = std::memory_order_seq_cst) noexcept {
        return value.exchange(v, order);
    }

    T fetch_add(T v, std::memory_order order = std::memory_order_seq_cst) noexcept {
        return value.fetch_add(v, order);
    }

    bool compare_exchange_weak(T& expected, T desired,
                               std::memory_order success = std::memory_order_seq_cst,
                               std::memory_order failure = std::memory_order_seq_cst) noexcept {
        return value.compare_exchange_weak(expected, desired, success, failure);
    }

    bool compare_exchange_strong(T& expected, T desired,
                                 std::memory_order success = std::memory_order_seq_cst,
                                 std::memory_order failure = std::memory_order_seq_cst) noexcept {
        return value.compare_exchange_strong(expected, desired, success, failure);
    }

    operator T() const noexcept { return value.load(); }
};

// Prefetch hints (compilers without __builtin_prefetch become no-ops).
// __builtin_prefetch requires a compile-time constant locality, so the
// runtime argument is dispatched over the four valid locality levels.
#if defined(__GNUC__) || defined(__clang__)
#define QUANT_PREFETCH_DISPATCH(ptr, rw, locality, fn)        \
    do {                                                      \
        switch (locality) {                                   \
            case 0: fn(ptr, rw, 0); break;                    \
            case 1: fn(ptr, rw, 1); break;                    \
            case 2: fn(ptr, rw, 2); break;                    \
            default: fn(ptr, rw, 3); break;                   \
        }                                                     \
    } while (0)
#endif

inline void prefetch_read(const void* ptr, int locality = 3) noexcept {
#if defined(__GNUC__) || defined(__clang__)
    QUANT_PREFETCH_DISPATCH(ptr, 0, locality, __builtin_prefetch);
#else
    (void)ptr;
    (void)locality;
#endif
}

inline void prefetch_write(const void* ptr, int locality = 3) noexcept {
#if defined(__GNUC__) || defined(__clang__)
    QUANT_PREFETCH_DISPATCH(ptr, 1, locality, __builtin_prefetch);
#else
    (void)ptr;
    (void)locality;
#endif
}

#if defined(__GNUC__) || defined(__clang__)
#undef QUANT_PREFETCH_DISPATCH
#endif

#if defined(__GNUC__) || defined(__clang__)
#define LIKELY(x) (__builtin_expect(!!(x), 1))
#define UNLIKELY(x) (__builtin_expect(!!(x), 0))
#define FORCE_INLINE __attribute__((always_inline)) inline
#elif defined(_MSC_VER)
#define LIKELY(x) (x)
#define UNLIKELY(x) (x)
#define FORCE_INLINE __forceinline
#else
#define LIKELY(x) (x)
#define UNLIKELY(x) (x)
#define FORCE_INLINE inline
#endif

// Tell the compiler that ptr is aligned (undefined behaviour if it is not).
template <typename T>
FORCE_INLINE T* assume_aligned(T* ptr,
                               std::size_t alignment = CACHE_LINE_SIZE) noexcept {
#if defined(__GNUC__) || defined(__clang__)
    return static_cast<T*>(__builtin_assume_aligned(ptr, alignment));
#else
    (void)alignment;
    return ptr;
#endif
}

FORCE_INLINE void compiler_barrier() noexcept {
#if defined(__GNUC__) || defined(__clang__)
    __asm__ __volatile__("" ::: "memory");
#else
    std::atomic_signal_fence(std::memory_order_seq_cst);
#endif
}

// x86 PAUSE / ARM YIELD hint for spin loops.
FORCE_INLINE void cpu_relax() noexcept {
#if defined(__x86_64__) || defined(_M_X64) || defined(__i386__) || defined(_M_IX86)
#if defined(_MSC_VER)
    _mm_pause();
#elif defined(__GNUC__) || defined(__clang__)
    __asm__ __volatile__("pause" ::: "memory");
#endif
#elif defined(__aarch64__)
#if defined(_MSC_VER)
    __yield();
#else
    __asm__ __volatile__("yield" ::: "memory");
#endif
#else
    compiler_barrier();
#endif
}

// Spin wait with exponential backoff.
class SpinWait {
    unsigned count_ = 0;

public:
    FORCE_INLINE void spin() noexcept {
        if (count_ < 16) {
            cpu_relax();
            ++count_;
        } else if (count_ < 32) {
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

// Process data in cache-line-sized chunks, prefetching the next chunk.
template <typename T, typename Func>
FORCE_INLINE void batch_process(T* data, std::size_t count, Func&& func) {
    constexpr std::size_t ELEMENTS_PER_LINE = CACHE_LINE_SIZE / sizeof(T);

    for (std::size_t i = 0; i < count; i += ELEMENTS_PER_LINE) {
        const std::size_t chunk = std::min(ELEMENTS_PER_LINE, count - i);
        if (i + ELEMENTS_PER_LINE < count) {
            prefetch_read(&data[i + ELEMENTS_PER_LINE]);
        }
        for (std::size_t j = 0; j < chunk; ++j) {
            func(data[i + j]);
        }
    }
}

// Non-owning contiguous view.
template <typename T>
class MemoryView {
    T* ptr_;
    std::size_t count_;

public:
    constexpr MemoryView() noexcept : ptr_(nullptr), count_(0) {}
    constexpr MemoryView(T* ptr, std::size_t count) noexcept : ptr_(ptr), count_(count) {}

    T* data() noexcept { return ptr_; }
    const T* data() const noexcept { return ptr_; }
    std::size_t size() const noexcept { return count_; }
    bool empty() const noexcept { return count_ == 0; }

    T& operator[](std::size_t i) noexcept { return ptr_[i]; }
    const T& operator[](std::size_t i) const noexcept { return ptr_[i]; }

    MemoryView<T> subview(std::size_t offset, std::size_t count) noexcept {
        if (offset >= count_) {
            return MemoryView<T>(ptr_ + count_, 0);
        }
        return MemoryView<T>(ptr_ + offset, std::min(count, count_ - offset));
    }
};

// Over-aligned allocator for standard containers.
template <typename T, std::size_t Alignment = CACHE_LINE_SIZE>
class AlignedAllocator {
public:
    using value_type = T;

    static constexpr std::size_t alignment = Alignment > alignof(T) ? Alignment : alignof(T);

    AlignedAllocator() noexcept = default;

    template <typename U>
    AlignedAllocator(const AlignedAllocator<U, Alignment>&) noexcept {}

    T* allocate(std::size_t n) {
        if (n > static_cast<std::size_t>(-1) / sizeof(T)) {
            throw std::bad_alloc();
        }
        const std::size_t bytes = n * sizeof(T);
        const std::size_t rounded = (bytes + alignment - 1) & ~(alignment - 1);
#if defined(_WIN32)
        void* ptr = _aligned_malloc(rounded == 0 ? alignment : rounded, alignment);
#else
        void* ptr = std::aligned_alloc(alignment, rounded == 0 ? alignment : rounded);
#endif
        if (!ptr) {
            throw std::bad_alloc();
        }
        return static_cast<T*>(ptr);
    }

    void deallocate(T* ptr, std::size_t) noexcept {
#if defined(_WIN32)
        _aligned_free(ptr);
#else
        std::free(ptr);
#endif
    }

    template <typename U>
    struct rebind {
        using other = AlignedAllocator<U, Alignment>;
    };

    template <typename U>
    bool operator==(const AlignedAllocator<U, Alignment>&) const noexcept {
        return true;
    }
    template <typename U>
    bool operator!=(const AlignedAllocator<U, Alignment>&) const noexcept {
        return false;
    }
};

}  // namespace quant_ring
