#include "quant_ring/shm_manager.hpp"
#include <fcntl.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <unistd.h>
#include <cstring>
#include <cerrno>

namespace quant_ring {

std::optional<SharedMemory> SharedMemory::create(const std::string& name, size_t size, bool create_new) {
    if (name.empty() || name[0] != '/') {
        return std::nullopt; // POSIX shm names must start with '/'
    }
    
    int flags = O_RDWR;
    if (create_new) {
        flags |= O_CREAT | O_EXCL;
    }
    
    int fd = shm_open(name.c_str(), flags, 0600);
    if (fd < 0) {
        return std::nullopt;
    }
    
    // Set size
    if (ftruncate(fd, static_cast<off_t>(size)) < 0) {
        close(fd);
        if (create_new) shm_unlink(name.c_str());
        return std::nullopt;
    }
    
    void* ptr = mmap(nullptr, size, PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
    if (ptr == MAP_FAILED) {
        close(fd);
        if (create_new) shm_unlink(name.c_str());
        return std::nullopt;
    }
    
    SharedMemory shm;
    shm.name_ = name;
    shm.fd_ = fd;
    shm.ptr_ = ptr;
    shm.size_ = size;
    shm.owner_ = create_new;
    
    return shm;
}

std::optional<SharedMemory> SharedMemory::open(const std::string& name, size_t size) {
    if (name.empty() || name[0] != '/') {
        return std::nullopt;
    }
    
    int fd = shm_open(name.c_str(), O_RDWR, 0600);
    if (fd < 0) {
        return std::nullopt;
    }
    
    // Verify size
    struct stat st;
    if (fstat(fd, &st) < 0 || static_cast<size_t>(st.st_size) != size) {
        close(fd);
        return std::nullopt;
    }
    
    void* ptr = mmap(nullptr, size, PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
    if (ptr == MAP_FAILED) {
        close(fd);
        return std::nullopt;
    }
    
    SharedMemory shm;
    shm.name_ = name;
    shm.fd_ = fd;
    shm.ptr_ = ptr;
    shm.size_ = size;
    shm.owner_ = false;
    
    return shm;
}

SharedMemory::~SharedMemory() {
    if (ptr_ && ptr_ != MAP_FAILED) {
        munmap(ptr_, size_);
    }
    if (fd_ >= 0) {
        close(fd_);
    }
}

SharedMemory::SharedMemory(SharedMemory&& other) noexcept
    : name_(std::move(other.name_))
    , fd_(other.fd_)
    , ptr_(other.ptr_)
    , size_(other.size_)
    , owner_(other.owner_) {
    other.fd_ = -1;
    other.ptr_ = nullptr;
    other.size_ = 0;
    other.owner_ = false;
}

SharedMemory& SharedMemory::operator=(SharedMemory&& other) noexcept {
    if (this != &other) {
        if (ptr_ && ptr_ != MAP_FAILED) {
            munmap(ptr_, size_);
        }
        if (fd_ >= 0) {
            close(fd_);
        }
        
        name_ = std::move(other.name_);
        fd_ = other.fd_;
        ptr_ = other.ptr_;
        size_ = other.size_;
        owner_ = other.owner_;
        
        other.fd_ = -1;
        other.ptr_ = nullptr;
        other.size_ = 0;
        other.owner_ = false;
    }
    return *this;
}

bool SharedMemory::unlink() {
    if (!owner_) return false;
    return shm_unlink(name_.c_str()) == 0;
}

bool SharedMemory::sync(bool async) {
    if (!ptr_) return false;
    int flags = async ? MS_ASYNC : MS_SYNC;
    return msync(ptr_, size_, flags) == 0;
}

bool SharedMemory::advise(int advice) {
    if (!ptr_) return false;
    return madvise(ptr_, size_, advice) == 0;
}

MappedFile::~MappedFile() {
    if (ptr_ && ptr_ != MAP_FAILED) {
        munmap(ptr_, size_);
    }
    if (fd_ >= 0) {
        close(fd_);
    }
}

MappedFile::MappedFile(MappedFile&& other) noexcept
    : fd_(other.fd_), ptr_(other.ptr_), size_(other.size_), read_only_(other.read_only_) {
    // Transfer ownership: the moved-from object must not unmap or close on destruction.
    other.fd_ = -1;
    other.ptr_ = nullptr;
    other.size_ = 0;
    other.read_only_ = false;
}

MappedFile& MappedFile::operator=(MappedFile&& other) noexcept {
    if (this != &other) {
        if (ptr_ && ptr_ != MAP_FAILED) {
            munmap(ptr_, size_);
        }
        if (fd_ >= 0) {
            close(fd_);
        }
        fd_ = other.fd_;
        ptr_ = other.ptr_;
        size_ = other.size_;
        read_only_ = other.read_only_;
        other.fd_ = -1;
        other.ptr_ = nullptr;
        other.size_ = 0;
        other.read_only_ = false;
    }
    return *this;
}

std::optional<MappedFile> MappedFile::create(const std::string& path, size_t size) {
    int fd = ::open(path.c_str(), O_RDWR | O_CREAT | O_TRUNC, 0600);
    if (fd < 0) return std::nullopt;
    
    if (ftruncate(fd, static_cast<off_t>(size)) < 0) {
        close(fd);
        unlink(path.c_str());
        return std::nullopt;
    }
    
    void* ptr = mmap(nullptr, size, PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
    if (ptr == MAP_FAILED) {
        close(fd);
        unlink(path.c_str());
        return std::nullopt;
    }
    
    MappedFile mf;
    mf.fd_ = fd;
    mf.ptr_ = ptr;
    mf.size_ = size;
    mf.read_only_ = false;
    return mf;
}

std::optional<MappedFile> MappedFile::open(const std::string& path, size_t size, bool read_only) {
    int fd = ::open(path.c_str(), read_only ? O_RDONLY : O_RDWR, 0600);
    if (fd < 0) return std::nullopt;
    
    struct stat st;
    if (fstat(fd, &st) < 0 || static_cast<size_t>(st.st_size) != size) {
        close(fd);
        return std::nullopt;
    }
    
    void* ptr = mmap(nullptr, size, read_only ? PROT_READ : PROT_READ | PROT_WRITE, 
                     MAP_SHARED, fd, 0);
    if (ptr == MAP_FAILED) {
        close(fd);
        return std::nullopt;
    }
    
    MappedFile mf;
    mf.fd_ = fd;
    mf.ptr_ = ptr;
    mf.size_ = size;
    mf.read_only_ = read_only;
    return mf;
}

bool MappedFile::sync(bool async) {
    if (!ptr_) return false;
    int flags = async ? MS_ASYNC : MS_SYNC;
    return msync(ptr_, size_, flags) == 0;
}

bool MappedFile::advise(int advice) {
    if (!ptr_) return false;
    return madvise(ptr_, size_, advice) == 0;
}

} // namespace quant_ring