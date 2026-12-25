#include "dualindex_map.h"

#include <iostream>
#include <stdexcept>

namespace
{
void require(bool condition, const char *message)
{
    if (!condition)
        throw std::runtime_error(message);
}

void verify_groups()
{
    DualIndexMap<int, int, int> map;
    for (int i = 255; i >= 0; --i)
        require(map.try_emplace(i, i % 32, 8, i * 2), "Insertion failed");
    require(!map.try_emplace(256, 0, 8, 512) && !map.try_emplace(256, 33, 0, 512),
            "A full group or lookup-only operation inserted a key");
    const auto *saved = map.find(1);
    require(saved && map.try_emplace(1, 33, 0, -1) == saved && saved->secondary == 1 && saved->value == 2,
            "Duplicate changed ownership or value");
    for (int group = 0; group < 32; group += 2)
    {
        int removed = 0;
        const auto count = [&](int key, int value) noexcept {
            if (key % 32 == group && value == key * 2)
                ++removed;
        };
        map.erase_secondary(group, count);
        map.erase_secondary(group, count);
        require(removed == 8, "Removal did not notify once per entry");
    }
    require(map.size() == 128 && !map.find(0) && map.find(1) == saved, "Removal affected another group");
    int next = 1;
    map.for_each([&](int key, int value) {
        require(key == next && value == key * 2, "Traversal lost ordering or data");
        next += 2;
    });
    require(next == 257, "Incomplete traversal");
    map.clear();
    require(map.size() == 0 && map.try_emplace(1, 1, 1, 3), "Clear prevented reuse");
}

void verify_rollback()
{
    struct Value
    {
        explicit Value(int value)
        {
            if (value < 0)
                throw std::runtime_error("Construction failed");
        }
    };
    DualIndexMap<int, int, Value> map;
    map.try_emplace(1, 1, 2, 10);
    require(map.try_emplace(1, 2, 2, -1) == map.find(1), "Duplicate constructed a new value");
    for (int group : {1, 2})
    {
        try
        {
            map.try_emplace(2, group, 2, -1);
            throw std::logic_error("Expected value construction to fail");
        }
        catch (const std::runtime_error &)
        {
            require(map.size() == 1 && !map.find(2) && map.find(1), "Failed insertion changed the index");
        }
    }
    require(map.try_emplace(2, 1, 2, 20), "Retry failed");
    map.erase_secondary(1, [](int, const Value &) noexcept {});
    require(map.size() == 0, "Retry left an unindexed entry");
}
} // namespace

int main()
{
    try
    {
        verify_groups();
        verify_rollback();
        std::cout << "[PASS] Dual index ownership, traversal and rollback\n";
        return 0;
    }
    catch (const std::exception &error)
    {
        std::cerr << "[FAIL] " << error.what() << '\n';
        return 1;
    }
}
