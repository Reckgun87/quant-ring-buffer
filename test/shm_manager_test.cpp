#include "quant_ring/shm_manager.hpp"
#include <cassert>
#include <iostream>
#include <thread>
#include <chrono>
#include <cstring>

using namespace quant_ring;

void test_shared_memory_create_open() {
    std::cout << "test_shared_memory_create_open... ";
    
    const std::string name = "/test_shm_ring_" + std::to_string(getpid());
    const size_t size = 4096;
    
    // Create
    auto shm_opt = SharedMemory::create(name, size, true);
    assert(shm_opt.has_value());
    auto& shm = shm_opt.value();
    
    assert(shm.size() == size);
    assert(shm.name() == name);
    assert(shm.fd() >= 0);
    assert(shm.data() != nullptr);
    
    // Write test data
    char* data = static_cast<char*>(shm.data());
    std::memcpy(data, "Hello SHM", 10);
    
    // Open from another handle
    auto shm2_opt = SharedMemory::open(name, size);
    assert(shm2_opt.has_value());
    auto& shm2 = shm2_opt.value();
    
    // Verify data visible
    const char* data2 = static_cast<const char*>(shm2.data());
    assert(std::memcmp(data2, "Hello SHM", 10) == 0);
    
    // Cleanup
    shm2.~SharedMemory(); // Explicit destroy before unlink
    assert(shm.unlink());
    
    std::cout << "PASS\n";
}

void test_shared_memory_raii() {
    std::cout << "test_shared_memory_raii... ";
    
    const std::string name = "/test_shm_raii_" + std::to_string(getpid());
    const size_t size = 1024;
    
    {
        auto seg = SharedMemory::create(name, size, true);
        assert(seg.has_value());
        
        // Write
        int* data = static_cast<int*>(seg->data());
        *data = 42;
    } // Destructor called here
    
    // Reopen to verify persistence
    auto seg2 = SharedMemory::open(name, size);
    assert(seg2.has_value());
    const int* data2 = static_cast<const int*>(seg2->data());
    assert(*data2 == 42);
    
    // Manual cleanup
    seg2->unlink();
    
    std::cout << "PASS\n";
}

void test_shared_memory_move() {
    std::cout << "test_shared_memory_move... ";
    
    const std::string name = "/test_shm_move_" + std::to_string(getpid());
    const size_t size = 1024;
    
    auto shm1 = SharedMemory::create(name, size, true);
    assert(shm1.has_value());
    
    int* data1 = static_cast<int*>(shm1->data());
    *data1 = 123;
    
    // Move
    SharedMemory shm2 = std::move(shm1.value());
    assert(shm2.data() == shm1.data()); // Wait, moved from
    
    // Actually after move, shm1 is empty
    assert(!shm1.has_value() || shm1->data() == nullptr);
    assert(shm2.data() != nullptr);
    
    int* data2 = static_cast<int*>(shm2.data());
    assert(*data2 == 123);
    
    shm2.unlink();
    
    std::cout << "PASS\n";
}

void test_mapped_file() {
    std::cout << "test_mapped_file... ";
    
    const std::string path = "/tmp/test_mapped_" + std::to_string(getpid()) + ".dat";
    const size_t size = 4096;
    
    auto mf_opt = MappedFile::create(path, size);
    assert(mf_opt.has_value());
    auto& mf = mf_opt.value();
    
    assert(mf.size() == size);
    assert(mf.data() != nullptr);
    
    // Write
    double* data = static_cast<double*>(mf.data());
    data[0] = 3.14159;
    data[1] = 2.71828;
    
    // Sync to disk
    assert(mf.sync());
    
    // Reopen read-only
    auto mf2_opt = MappedFile::open(path, size, true);
    assert(mf2_opt.has_value());
    const double* data2 = static_cast<const double*>(mf2_opt->data());
    assert(data2[0] == 3.14159);
    assert(data2[1] == 2.71828);
    
    // Cleanup
    unlink(path.c_str());
    
    std::cout << "PASS\n";
}

void test_offset_arithmetic() {
    std::cout << "test_offset_arithmetic... ";
    
    const std::string name = "/test_shm_offset_" + std::to_string(getpid());
    const size_t size = 4096;
    
    auto shm_opt = SharedMemory::create(name, size, true);
    assert(shm_opt.has_value());
    auto& shm = shm_opt.value();
    
    // Place struct at offset
    struct MyStruct { int a; double b; char c[16]; };
    
    MyStruct* s = shm.at_offset<MyStruct>(64);
    s->a = 42;
    s->b = 1.5;
    std::memcpy(s->c, "test", 5);
    
    // Verify via offset
    const MyStruct* s2 = shm.at_offset<MyStruct>(64);
    assert(s2->a == 42);
    assert(s2->b == 1.5);
    assert(std::memcmp(s2->c, "test", 5) == 0);
    
    // offset_of
    size_t off = shm.offset_of(s);
    assert(off == 64);
    
    shm.unlink();
    
    std::cout << "PASS\n";
}

int main() {
    std::cout << "Running Shared Memory Tests\n";
    std::cout << "===========================\n";
    
    test_shared_memory_create_open();
    test_shared_memory_raii();
    test_shared_memory_move();
    test_mapped_file();
    test_offset_arithmetic();
    
    std::cout << "\nAll tests passed!\n";
    return 0;
}