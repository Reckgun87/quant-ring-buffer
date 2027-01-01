#include "quant_ring/shm_manager.hpp"

#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <string>
#include <unistd.h>

using namespace quant_ring;

#define CHECK(cond)                                                              \
    do {                                                                         \
        if (!(cond)) {                                                           \
            std::fprintf(stderr, "CHECK FAILED %s:%d: %s\n", __FILE__, __LINE__, \
                         #cond);                                                 \
            std::abort();                                                        \
        }                                                                        \
    } while (0)

namespace {

std::string unique_name(const char* tag) {
    return std::string("/quant_ring_") + tag + "_" + std::to_string(getpid());
}

void test_shared_memory_create_open() {
    std::printf("test_shared_memory_create_open... ");
    const std::string name = unique_name("create_open");
    constexpr std::size_t kSize = 4096;

    auto creator = SharedMemory::create(name, kSize, true);
    CHECK(creator.has_value());
    CHECK(creator->size() == kSize);
    CHECK(creator->name() == name);
    CHECK(creator->fd() >= 0);
    CHECK(creator->data() != nullptr);

    std::memcpy(creator->data(), "Hello SHM", 10);

    auto opener = SharedMemory::open(name, kSize);
    CHECK(opener.has_value());
    CHECK(opener->size() == kSize);
    CHECK(std::memcmp(opener->data(), "Hello SHM", 10) == 0);

    // Only the creator may unlink.
    CHECK(!opener->unlink());
    CHECK(creator->unlink());

    std::printf("PASS\n");
}

void test_shared_memory_persistence_and_move() {
    std::printf("test_shared_memory_persistence_and_move... ");
    const std::string name = unique_name("persist");
    constexpr std::size_t kSize = 1024;

    {
        auto seg = SharedMemory::create(name, kSize, true);
        CHECK(seg.has_value());
        *static_cast<int*>(seg->data()) = 42;
        // Moved-from handle must be empty; the new handle owns the mapping.
        SharedMemory moved = std::move(*seg);
        CHECK(moved.data() != nullptr);
        CHECK(seg->data() == nullptr);
        CHECK(*static_cast<int*>(moved.data()) == 42);
        CHECK(moved.unlink());
    }

    // Name was unlinked by the owner, so opening it now must fail.
    CHECK(!SharedMemory::open(name, kSize).has_value());

    std::printf("PASS\n");
}

void test_shared_memory_size_mismatch() {
    std::printf("test_shared_memory_size_mismatch... ");
    const std::string name = unique_name("size");
    auto creator = SharedMemory::create(name, 4096, true);
    CHECK(creator.has_value());
    CHECK(!SharedMemory::open(name, 2048).has_value());
    CHECK(creator->unlink());
    std::printf("PASS\n");
}

void test_mapped_file() {
    std::printf("test_mapped_file... ");
    const std::string path = "/tmp/quant_ring_mapped_" + std::to_string(getpid()) + ".dat";
    constexpr std::size_t kSize = 4096;

    {
        auto mf = MappedFile::create(path, kSize);
        CHECK(mf.has_value());
        CHECK(mf->size() == kSize);
        CHECK(mf->data() != nullptr);

        double* data = static_cast<double*>(mf->data());
        data[0] = 3.14159;
        data[1] = 2.71828;
        CHECK(mf->sync());

        auto ro = MappedFile::open(path, kSize, true);
        CHECK(ro.has_value());
        const double* data2 = static_cast<const double*>(ro->data());
        CHECK(data2[0] == 3.14159);
        CHECK(data2[1] == 2.71828);
    }
    unlink(path.c_str());

    std::printf("PASS\n");
}

void test_offset_arithmetic() {
    std::printf("test_offset_arithmetic... ");
    const std::string name = unique_name("offset");
    auto shm = SharedMemory::create(name, 4096, true);
    CHECK(shm.has_value());

    struct MyStruct {
        int a;
        double b;
        char c[16];
    };
    MyStruct* s = shm->at_offset<MyStruct>(64);
    s->a = 42;
    s->b = 1.5;
    std::memcpy(s->c, "test", 5);

    const MyStruct* s2 = shm->at_offset<MyStruct>(64);
    CHECK(s2->a == 42);
    CHECK(s2->b == 1.5);
    CHECK(std::memcmp(s2->c, "test", 5) == 0);
    CHECK(shm->offset_of(s) == 64);

    CHECK(shm->unlink());
    std::printf("PASS\n");
}

}  // namespace

int main() {
    std::printf("Running shared memory tests\n");
    std::printf("===========================\n");

    test_shared_memory_create_open();
    test_shared_memory_persistence_and_move();
    test_shared_memory_size_mismatch();
    test_mapped_file();
    test_offset_arithmetic();

    std::printf("\nAll tests passed!\n");
    return 0;
}
