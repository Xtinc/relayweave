#include "lnk_channel.h"
#include <asio.hpp>
#include <asio/experimental/channel.hpp>
#include <array>
#include <barrier>
#include <future>
#include <iostream>
#include <map>
#include <mutex>
#include <thread>
#include <vector>

using lnk::PooledBuffer;

void require_buffer(bool condition, const char *reason)
{
    if (!condition)
    {
        throw std::runtime_error(reason);
    }
}

class CountingResource : public std::pmr::memory_resource
{
  public:
    std::size_t allocations = 0;
    bool valid_deallocations = true;
    std::map<void *, std::pair<std::size_t, std::size_t>> live;

  private:
    std::mutex mutex_;
    void *do_allocate(std::size_t bytes, std::size_t alignment) override
    {
        const std::lock_guard guard(mutex_);
        auto memory = std::pmr::new_delete_resource()->allocate(bytes, alignment);
        live.emplace(memory, std::pair(bytes, alignment));
        ++allocations;
        return memory;
    }

    void do_deallocate(void *memory, std::size_t bytes, std::size_t alignment) override
    {
        const std::lock_guard guard(mutex_);
        auto found = live.find(memory);
        if (found == live.end())
        {
            valid_deallocations = false;
            return;
        }
        valid_deallocations = valid_deallocations && found->second == std::pair(bytes, alignment);
        std::pmr::new_delete_resource()->deallocate(memory, found->second.first, found->second.second);
        live.erase(found);
    }

    bool do_is_equal(const std::pmr::memory_resource &other) const noexcept override
    {
        return this == &other;
    }
};

void ownership()
{
    auto resource = std::make_shared<CountingResource>();
    {
        PooledBuffer empty(resource, 0);
        require_buffer(resource->allocations == 0, "empty control frame allocated storage");
        PooledBuffer packet(resource, 3);
        auto storage = packet.data();
        packet.data()[0] = 17;
        packet.data()[2] = 255;
        PooledBuffer moved(std::move(packet));
        PooledBuffer assigned(resource, 16);
        assigned = std::move(moved);
        require_buffer(!packet.data() && !moved.data(), "move retained a second buffer owner");
        require_buffer(packet.bytes().empty() && moved.bytes().empty(),
                       "moved buffer retained a payload or allocation charge");
        require_buffer(assigned.data() == storage && assigned.size() == 3 &&
                           assigned.bytes().front() == 17 && assigned.bytes().back() == 255,
                       "move copied or corrupted the payload");
        require_buffer(resource->allocations == 2 && resource->live.size() == 1,
                       "move assignment allocated or retained the previous block");
        auto &same = assigned;
        assigned = std::move(same);
        require_buffer(assigned.data() == storage && assigned.size() == 3,
                       "self move lost the payload or storage ownership");
        const std::array<std::uint8_t, 3> external{0, 42, 255};
        PooledBuffer copied(resource, external);
        require_buffer(std::equal(copied.bytes().begin(), copied.bytes().end(), external.begin()),
                       "public payload import changed bytes");
    }
    require_buffer(resource->valid_deallocations && resource->live.empty(),
                   "payload was not returned with its original address, size and alignment");
}

void channel_transfer()
{
    auto resource = std::make_shared<CountingResource>();
    {
        asio::io_context io(1);
        asio::experimental::channel<void(asio::error_code, PooledBuffer)> queue(io, 1);
        PooledBuffer first(resource, 4136);
        first.data()[0] = 42;
        const auto storage = first.data();
        require_buffer(queue.try_send(asio::error_code{}, std::move(first)), "pooled buffer was not admitted");
        PooledBuffer rejected(resource, 8);
        const auto unsent = rejected.data();
        require_buffer(!queue.try_send(asio::error_code{}, std::move(rejected)) && rejected.data() == unsent,
                       "full queue consumed an unsent buffer");
        auto pending = asio::co_spawn(io, queue.async_receive(asio::use_awaitable), asio::use_future);
        io.run();
        auto packet = pending.get();
        require_buffer(packet.data() == storage && packet.size() == 4136 && packet.bytes().front() == 42 &&
                           resource->allocations == 2,
                       "channel or coroutine transfer copied or reallocated payload storage");
    }
    require_buffer(resource->valid_deallocations && resource->live.empty(), "queued buffer storage leaked");
}

void pool_reuse()
{
    // Count at the PMR upstream boundary, including when the standard library lives in a DLL.
    CountingResource upstream;
    {
        auto pool = std::make_shared<std::pmr::synchronized_pool_resource>(
            std::pmr::pool_options{.largest_required_pool_block = 65536}, &upstream);
        const auto initial_allocations = upstream.allocations;
        std::size_t warmed_allocations = 0;
        std::barrier warmed(2, [&]() noexcept { warmed_allocations = upstream.allocations; });
        auto transfer = [&] {
            constexpr std::array<std::size_t, 5> sizes{64, 512, 4096, 4137, 65536};
            std::vector<PooledBuffer> warm;
            warm.reserve(sizes.size() * 16);
            for (auto size : sizes)
                for (int i = 0; i < 16; ++i)
                    warm.emplace_back(pool, size);
            warm.clear();
            // Standard synchronized pools can initialise per-thread state.
            warmed.arrive_and_wait();
            for (int i = 0; i < 10000; ++i)
            {
                PooledBuffer packet(pool, sizes[i % sizes.size()]);
                packet.bytes().front() = 42;
                packet.bytes().back() = 255;
            }
        };
        std::thread first(transfer);
        std::thread second(transfer);
        first.join();
        second.join();
        require_buffer(warmed_allocations > initial_allocations, "allocation instrumentation missed the pool");
        require_buffer(upstream.allocations == warmed_allocations,
                       "steady traffic kept allocating upstream after per-thread warmup");
        std::cout << "[PASS] 20000 standard-pool packets reused storage after per-thread warmup\n";
    }
    require_buffer(upstream.valid_deallocations && upstream.live.empty(), "pool retained storage after destruction");
}

void logical_charge()
{
    for (const auto [size, charge] : std::array<std::pair<std::size_t, std::size_t>, 8>{
             {{0, 128}, {1, 384}, {255, 384}, {256, 384}, {257, 640}, {4097, 8320}, {65467, 65664}, {65536, 65664}}})
    {
        require_buffer(lnk::Frame::charge_for_payload(size) == charge, "wire credit charge changed");
    }
}

void shared_resource_lifetime()
{
    CountingResource upstream;
    std::weak_ptr<std::pmr::synchronized_pool_resource> weak;
    PooledBuffer payload;
    {
        auto pool = std::make_shared<std::pmr::synchronized_pool_resource>(&upstream);
        weak = pool;
        payload = PooledBuffer(pool, 1024);
        payload.bytes().front() = 42;
    }
    require_buffer(!weak.expired() && !upstream.live.empty(), "business delivery released its allocator too early");
    std::thread writer([payload = std::move(payload)]() mutable {
        require_buffer(payload.bytes().front() == 42, "cross-executor delivery lost its payload");
        payload = {};
    });
    writer.join();
    require_buffer(weak.expired() && upstream.valid_deallocations && upstream.live.empty(),
                   "last business delivery did not release its shared allocator");
}

int main()
{
    try
    {
        ownership();
        channel_transfer();
        pool_reuse();
        logical_charge();
        shared_resource_lifetime();
        std::cout << "[PASS] exclusive ownership, exact payload storage and asynchronous channel transfers\n";
    }
    catch (const std::exception &error)
    {
        std::cerr << "[FAIL] " << error.what() << '\n';
        return 1;
    }
}
