#include "relay_agent.h"
#include "member_access.h"
#include <algorithm>
#include <array>
#include <barrier>
#include <chrono>
#include <future>
#include <iostream>
#include <stdexcept>
#include <thread>
#include <type_traits>

TEST_MEMBER(RelayAgent, streams_)
TEST_MEMBER(RelayAgent, datagrams_)
TEST_MEMBER(RelayAgent, state_)
TEST_MEMBER(RelayAgent, allocate_relay_request)
TEST_MEMBER(Forwarder, relays_)

namespace
{
using namespace std::chrono_literals;
using tcp = asio::ip::tcp;

template <typename T>
constexpr bool fixed_module = !std::is_copy_constructible_v<T> && !std::is_copy_assignable_v<T> &&
                              !std::is_move_constructible_v<T> && !std::is_move_assignable_v<T>;

static_assert(fixed_module<RelayAgent> && fixed_module<AgentControl> && fixed_module<AgentRouting> &&
              fixed_module<NodeConnection> && fixed_module<Forwarder>);

void require(bool condition, const std::string &message)
{
    if (!condition)
    {
        throw std::runtime_error(message);
    }
}

std::uint16_t unused_port(asio::io_context &io)
{
    tcp::acceptor acceptor(io, tcp::endpoint(asio::ip::address_v4::loopback(), 0));
    return acceptor.local_endpoint().port();
}

AgentConfig base_config(std::uint16_t control_port)
{
    AgentConfig config;
    config.host = "127.0.0.1";
    config.port = control_port;
    config.connect_timeout = 200ms;
    config.reconnect_initial_delay = 100ms;
    config.reconnect_max_delay = 200ms;
    config.relay_open_timeout = 200ms;
    return config;
}

void verify_concurrent_requests(asio::ssl::context &ssl)
{
    asio::io_context control(1), tcp_io(1), udp_io(1);
    RelayAgent agent(control, tcp_io, udp_io, ssl, {});
    std::barrier gate(2);
    std::array<std::uint64_t, 1000> ids{};
    auto allocate = [&](std::size_t first, std::size_t end) {
        gate.arrive_and_wait();
        for (auto i = first; i < end; ++i)
            ids[i] = test_access::RelayAgent_allocate_relay_request(agent);
    };
    std::thread tcp_worker(allocate, 0, 750);
    std::thread udp_worker(allocate, 750, ids.size());
    tcp_worker.join();
    udp_worker.join();
    std::sort(ids.begin(), ids.end());
    for (std::size_t i = 0; i < ids.size(); ++i)
        require(ids[i] == i + 1, "Workers skipped or reused a request ID");
}

void verify_failed_start_cleanup(asio::ssl::context &ssl_context)
{
    asio::io_context control_io(1);
    asio::io_context transfer_io(1);
    asio::io_context udp_io(1);
    const auto forward_port = unused_port(transfer_io);
    auto config = base_config(unused_port(control_io));
    config.forwards.push_back(AgentForwardConfig{"echo", "127.0.0.1", forward_port});
    config.forwards.push_back(AgentForwardConfig{"echo", "invalid-address", 12345, RelayProtocol::Udp});
    RelayAgent client(control_io, transfer_io, udp_io, ssl_context, std::move(config));

    bool failed = false;
    try
    {
        client.start();
    }
    catch (const std::exception &)
    {
        failed = true;
    }
    require(failed, "Client start unexpectedly succeeded with an invalid listener");

    {
        auto control_work = asio::make_work_guard(control_io);
        auto transfer_work = asio::make_work_guard(transfer_io);
        auto udp_work = asio::make_work_guard(udp_io);
        std::thread control_thread([&] { control_io.run(); });
        std::thread transfer_thread([&] { transfer_io.run(); });
        std::thread udp_thread([&] { udp_io.run(); });
        ScopeGuard join_workers([&] {
            transfer_work.reset();
            udp_work.reset();
            transfer_thread.join();
            udp_thread.join();
            control_work.reset();
            control_thread.join();
        });
        client.stop();
    }
    tcp::acceptor probe(transfer_io, tcp::endpoint(asio::ip::address_v4::loopback(), forward_port));
}

/** @brief Exercise cancellation exceptions on the owning worker without production test switches. */
class FailingStopSession final : public AgentSession
{
  public:
    FailingStopSession(Forwarder &owner, std::uint64_t id, const char *error = nullptr, unsigned failures = 1)
        : AgentSession(owner, Start{id, {}, {}, {}}), socket(owner.executor(), tcp::v4()),
          message(error), failures(failures) {}
    std::promise<void> cancelled;
    tcp::socket socket;
    unsigned attempts = 0;

  private:
    const char *message;
    unsigned failures;
    void close_transport() override
    {
        if (++attempts <= failures && message)
        {
            if (attempts == 1)
                cancelled.set_value();
            throw std::runtime_error(message);
        }
        socket.close();
    }
    asio::awaitable<void> attach_transport(RelayAttach, asio::any_io_executor) override { co_return; }
    asio::awaitable<void> establish() override { co_return; }
    asio::awaitable<void> transfer_data(std::string &) override { co_return; }
};

void verify_stop_failure(asio::ssl::context &ssl_context)
{
    asio::io_context control(1);
    asio::io_context tcp_io(1);
    asio::io_context udp_io(1);
    RelayAgent agent(control, tcp_io, udp_io, ssl_context, base_config(unused_port(control)));
    agent.start();
    auto &streams = test_access::RelayAgent_streams_(agent);
    auto &datagrams = test_access::RelayAgent_datagrams_(agent);
    auto tcp = std::make_shared<FailingStopSession>(streams, 1, "TCP stop failure");
    auto sibling = std::make_shared<FailingStopSession>(streams, 2);
    auto udp = std::make_shared<FailingStopSession>(datagrams, 1, "UDP stop failure");
    test_access::Forwarder_relays_(streams).emplace(1, tcp);
    test_access::Forwarder_relays_(streams).emplace(2, sibling);
    test_access::Forwarder_relays_(datagrams).emplace(1, udp);
    auto tcp_work = asio::make_work_guard(tcp_io);
    auto udp_work = asio::make_work_guard(udp_io);
    auto control_work = asio::make_work_guard(control);
    auto stopped = std::async(std::launch::async, [&agent] { agent.stop(); });
    // Release workers in order so both missing waits are observable.
    std::jthread tcp_worker([&] { tcp_io.run(); });
    tcp->cancelled.get_future().wait();
    const bool waited_udp = stopped.wait_for(30ms) == std::future_status::timeout;
    std::jthread udp_worker([&] { udp_io.run(); });
    udp->cancelled.get_future().wait();
    const bool waited_control = stopped.wait_for(30ms) == std::future_status::timeout;
    std::jthread control_worker([&] { control.run(); });
    ScopeGuard release([&] {
        tcp_work.reset();
        udp_work.reset();
        control_work.reset();
    });
    std::string first;
    try
    {
        stopped.get();
    }
    catch (const std::runtime_error &error)
    {
        first = error.what();
    }
    require(waited_udp && waited_control && first == "TCP stop failure", "Stop lost the first exception or returned early");
    const auto failed = test_access::RelayAgent_state_(agent);
    require(failed == decltype(failed)::StopFailed, "Failed stop reported success");
    require(tcp->attempts == 1 && udp->attempts == 1 && tcp->socket.is_open() && udp->socket.is_open(),
            "Failure did not leave the failed closes pending");
    require(sibling->attempts == 1 && !sibling->socket.is_open(), "Failed close blocked a later session");
    agent.stop();
    require(test_access::RelayAgent_state_(agent) == decltype(failed)::Stopped, "Stop retry failed");
    require(tcp->attempts == 2 && udp->attempts == 2 && !tcp->socket.is_open() && !udp->socket.is_open(),
            "Stop retry did not close both pending sockets");
    require(sibling->attempts == 1, "Stop retry closed a completed session twice");
}

void verify_exit_retry(asio::ssl::context &ssl, unsigned failures)
{
    asio::io_context control(1), tcp_io(1), udp_io(1);
    RelayAgent agent(control, tcp_io, udp_io, ssl, base_config(unused_port(control)));
    agent.start();
    auto &streams = test_access::RelayAgent_streams_(agent);
    auto session = std::make_shared<FailingStopSession>(streams, 1, "pending read", failures);
    test_access::Forwarder_relays_(streams).emplace(1, session);
    tcp::acceptor listener(tcp_io, {asio::ip::address_v4::loopback(), 0});
    session->socket.connect(listener.local_endpoint());
    auto peer = listener.accept(); // Leave the remote end open and silent.
    std::array<char, 1> byte{};
    auto read = session->socket.async_read_some(asio::buffer(byte), asio::as_tuple(asio::use_future));
    auto tcp_work = asio::make_work_guard(tcp_io);
    auto udp_work = asio::make_work_guard(udp_io);
    auto control_work = asio::make_work_guard(control);
    std::jthread tcp_worker([&] { tcp_io.run(); });
    std::jthread udp_worker([&] { udp_io.run(); });
    std::jthread control_worker([&] { control.run(); });
    ScopeGuard cleanup([&] {
        tcp_io.stop();
        udp_io.stop();
        control.stop();
    });

    std::exception_ptr failure;
    if (failures == 2)
        failure = std::make_exception_ptr(std::runtime_error("startup failure"));
    const auto start = std::chrono::steady_clock::now();
    const bool drained = agent.stop_for_exit(failure);
    require(session->attempts == 2 && drained == (failures == 1), "Process exit did not bound the stop retry");
    require(exception_description(failure) == (drained ? "pending read" : "startup failure"),
            "Process exit lost the original failure");
    if (!drained)
    {
        require(session->socket.is_open() && read.wait_for(0ms) == std::future_status::timeout,
                "Failed shutdown unexpectedly drained the pending read");
        agent.stop(); // Release the fixture after testing the process's retry limit.
    }
    require(read.wait_for(1s) == std::future_status::ready && std::get<0>(read.get()) == asio::error::operation_aborted,
            "Retry did not abort the pending read");
    tcp_work.reset();
    udp_work.reset();
    tcp_worker.join();
    udp_worker.join();
    control_work.reset();
    control_worker.join();
    cleanup.dismiss();
    require(std::chrono::steady_clock::now() - start < 2s, "Workers did not drain promptly after retry");
}

void verify_stop_before_start(asio::ssl::context &ssl_context)
{
    asio::io_context control_io(1);
    asio::io_context transfer_io(1);
    asio::io_context udp_io(1);
    RelayAgent client(control_io, transfer_io, udp_io, ssl_context, base_config(unused_port(control_io)));
    for (auto *overlap : {&control_io, &transfer_io})
    {
        try
        {
            RelayAgent invalid(control_io, transfer_io, *overlap, ssl_context, {});
            throw std::runtime_error("Overlapping worker contexts were accepted");
        }
        catch (const std::invalid_argument &) {}
    }
    // No worker is needed when start() has never published a task.
    client.stop();
    client.stop();
    require(control_io.poll() == 0 && transfer_io.poll() == 0 && udp_io.poll() == 0, "Unstarted Agent posted shutdown work");
}

asio::awaitable<void> require_disconnected_listener_closes(std::uint16_t forward_port)
{
    const auto executor = co_await asio::this_coro::executor;
    tcp::socket socket(executor);
    co_await socket.async_connect(tcp::endpoint(asio::ip::address_v4::loopback(), forward_port),
                                  asio::cancel_after(1s, asio::use_awaitable));
    std::array<std::uint8_t, 1> byte{};
    auto [error, _] =
        co_await socket.async_read_some(asio::buffer(byte), asio::cancel_after(1s, use_nothrow_awaitable));
    require(error && error != asio::error::timed_out && error != asio::error::operation_aborted,
            "Disconnected local listener did not close the accepted socket");
}

void verify_stop_and_disconnected_listener(asio::ssl::context &ssl_context)
{
    asio::io_context control_io(1);
    asio::io_context transfer_io(1);
    asio::io_context udp_io(1);
    asio::io_context probe_io(1);
    auto control_work = asio::make_work_guard(control_io);
    auto transfer_work = asio::make_work_guard(transfer_io);
    auto udp_work = asio::make_work_guard(udp_io);
    const auto control_port = unused_port(control_io);
    const auto forward_port = unused_port(transfer_io);
    auto config = base_config(control_port);
    config.forwards.push_back(AgentForwardConfig{"echo", "127.0.0.1", forward_port});
    RelayAgent client(control_io, transfer_io, udp_io, ssl_context, std::move(config));

    client.start();
    client.start();

    std::thread control_thread([&control_io]() { control_io.run(); });
    std::thread transfer_thread([&transfer_io]() { transfer_io.run(); });
    std::thread udp_thread([&] { udp_io.run(); });
    auto rejected = asio::co_spawn(probe_io, require_disconnected_listener_closes(forward_port), asio::use_future);
    probe_io.run();
    rejected.get();

    // The owner must wait for the transfer executor to finish shutdown.
    std::promise<void> transfer_blocked;
    std::promise<void> release_transfer;
    auto transfer_released = release_transfer.get_future().share();
    asio::post(transfer_io, [&transfer_blocked, transfer_released]() {
        transfer_blocked.set_value();
        transfer_released.wait();
    });
    transfer_blocked.get_future().get();

    const auto stop_started = std::chrono::steady_clock::now();
    auto stopped = std::async(std::launch::async, [&client] { client.stop(); });
    const auto returned_early = stopped.wait_for(50ms) == std::future_status::ready;
    release_transfer.set_value();
    stopped.get();
    transfer_work.reset();
    udp_work.reset();
    transfer_thread.join();
    udp_thread.join();
    control_work.reset();
    control_thread.join();
    const auto stop_elapsed = std::chrono::steady_clock::now() - stop_started;
    require(!returned_early, "Agent stop returned before transfer shutdown completed");
    require(stop_elapsed < 2s, "Client stop did not promptly cancel its retry/listener operations");
}
} // namespace

int main()
{
    try
    {
        asio::ssl::context ssl_context(asio::ssl::context::tls_client);
        verify_concurrent_requests(ssl_context);
        verify_failed_start_cleanup(ssl_context);
        verify_stop_before_start(ssl_context);
        verify_stop_failure(ssl_context);
        verify_exit_retry(ssl_context, 1);
        verify_exit_retry(ssl_context, 2);
        verify_stop_and_disconnected_listener(ssl_context);
        std::cout << "[PASS] Client failed-start cleanup, pre-start stop, drain retry, disconnected behavior, and blocking stop\n";
        return 0;
    }
    catch (const std::exception &exception)
    {
        std::cerr << "[FAIL] " << exception.what() << '\n';
        return 1;
    }
}
