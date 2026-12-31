#ifndef RELAYWEAVE_TEST_ALLOCATION_FAILURE_H
#define RELAYWEAVE_TEST_ALLOCATION_FAILURE_H

#include <cstddef>
#include <cstdlib>
#include <new>

// Include in exactly one translation unit of a test executable.
// Fail one C++ allocation during installation, then allow cleanup to run normally.
static thread_local std::ptrdiff_t allocations_before_failure = -1;
static thread_local std::size_t allocation_size_filter = 0;

void *operator new(std::size_t bytes)
{
    if (allocations_before_failure >= 0 && (!allocation_size_filter || allocation_size_filter == bytes) &&
        allocations_before_failure-- == 0)
    {
        throw std::bad_alloc();
    }
    if (auto *storage = std::malloc(bytes ? bytes : 1))
    {
        return storage;
    }
    throw std::bad_alloc();
}
void *operator new[](std::size_t bytes) { return ::operator new(bytes); }
void operator delete(void *storage) noexcept { std::free(storage); }
void operator delete[](void *storage) noexcept { ::operator delete(storage); }
void operator delete(void *storage, std::size_t) noexcept { ::operator delete(storage); }
void operator delete[](void *storage, std::size_t) noexcept { ::operator delete(storage); }

#endif
