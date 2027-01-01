#pragma once

#include <string>
#include <cstdint>
#include <cstddef>
#include <memory>
#include <system_error>
#include <optional>

namespace quant_ring {

// Cross-process shared memory manager for Linux
// Uses shm_open/mmap for zero-copy IPC between processes

class SharedMemory {
public:
    // Create or open shared memory segment
    static std::optional<SharedMemory> create(const std::string& name, size_t size, bool create_new = true);
    static std::optional<SharedMemory> open(const std::string& name, size_t size);

    ~SharedMemory();

    SharedMemory(const SharedMemory&) = delete;
    SharedMemory& operator=(const SharedMemory&) = delete;
    SharedMemory(SharedMemory&& other) noexcept;
    SharedMemory& operator=(SharedMemory&& other) noexcept;

    void* data() noexcept { return ptr_; }
    const void* data() const noexcept { return ptr_; }
    size_t size() const noexcept { return size_; }
    const std::string& name() const noexcept { return name_; }
    int fd() const noexcept { return fd_; }

    // Unlink (delete) the shared memory object
    bool unlink();

    // Synchronize with disk (msync)
    bool sync(bool async = false);

    // Advise kernel about access pattern
    bool advise(int advice); // MADV_* constants

    // Get offset of pointer within shared memory
    template<typename T>
    size_t offset_of(T* ptr) const noexcept {
        return reinterpret_cast<char*>(ptr) - static_cast<char*>(ptr_);
    }

    // Get pointer at offset
    template<typename T>
    T* at_offset(size_t offset) noexcept {
        return reinterpret_cast<T*>(static_cast<char*>(ptr_) + offset);
    }

    template<typename T>
    const T* at_offset(size_t offset) const noexcept {
        return reinterpret_cast<const T*>(static_cast<char*>(ptr_) + offset);
    }

private:
    SharedMemory() = default;
    
    std::string name_;
    int fd_ = -1;
    void* ptr_ = nullptr;
    size_t size_ = 0;
    bool owner_ = false;
};

// RAII wrapper for shared memory with automatic cleanup
class SharedMemorySegment {
public:
    explicit SharedMemorySegment(std::optional<SharedMemory> shm) : shm_(std::move(shm)) {}
    ~SharedMemorySegment() = default;

    SharedMemorySegment(const SharedMemorySegment&) = delete;
    SharedMemorySegment& operator=(const SharedMemorySegment&) = delete;
    SharedMemorySegment(SharedMemorySegment&&) = default;
    SharedMemorySegment& operator=(SharedMemorySegment&&) = default;

    SharedMemory* operator->() noexcept { return shm_.has_value() ? &shm_.value() : nullptr; }
    const SharedMemory* operator->() const noexcept { return shm_.has_value() ? &shm_.value() : nullptr; }
    SharedMemory& operator*() noexcept { return shm_.value(); }
    const SharedMemory& operator*() const noexcept { return shm_.value(); }

    explicit operator bool() const noexcept { return shm_.has_value(); }

private:
    std::optional<SharedMemory> shm_;
};

// Factory for creating ring buffers in shared memory
template<typename RingBufferType>
class SharedMemoryRingFactory {
public:
    static std::optional<SharedMemorySegment> create(const std::string& name, bool create_new = true) {
        size_t size = sizeof(RingBufferType);
        auto shm = SharedMemory::create(name, size, create_new);
        if (!shm) return std::nullopt;
        
        // Placement new to construct ring buffer in shared memory
        new (shm->data()) RingBufferType();
        return SharedMemorySegment(std::move(shm));
    }

    static std::optional<SharedMemorySegment> open(const std::string& name) {
        size_t size = sizeof(RingBufferType);
        auto shm = SharedMemory::open(name, size);
        if (!shm) return std::nullopt;
        return SharedMemorySegment(std::move(shm));
    }

    static bool unlink(const std::string& name) {
        // Need to open first to unlink
        auto shm = SharedMemory::open(name, sizeof(RingBufferType));
        if (shm) {
            return shm->unlink();
        }
        return false;
    }
};

// Memory-mapped file for persistence/logging
class MappedFile {
public:
    static std::optional<MappedFile> create(const std::string& path, size_t size);
    static std::optional<MappedFile> open(const std::string& path, size_t size, bool read_only = false);

    ~MappedFile();

    MappedFile(const MappedFile&) = delete;
    MappedFile& operator=(const MappedFile&) = delete;
    MappedFile(MappedFile&& other) noexcept;
    MappedFile& operator=(MappedFile&& other) noexcept;

    void* data() noexcept { return ptr_; }
    const void* data() const noexcept { return ptr_; }
    size_t size() const noexcept { return size_; }

    bool sync(bool async = false);
    bool advise(int advice);

private:
    MappedFile() = default;
    
    int fd_ = -1;
    void* ptr_ = nullptr;
    size_t size_ = 0;
    bool read_only_ = false;
};

} // namespace quant_ring