#include "node_fixture.h"
#include "platform.h"
#include <future>
#include <iostream>

TEST_MEMBER(RelayNode, topology_)
TEST_MEMBER(RelayNode, config_)
TEST_MEMBER(RelayNode, state_)
TEST_MEMBER(RelayNode, tcp_pipeline_)
TEST_MEMBER(RelayNode, datagram_mgr_)
TEST_MEMBER(Topology, running_)
TEST_MEMBER(FlowProtocol, spawn)
TEST_MEMBER(FlowProtocol, stopping_)
TEST_MEMBER(FlowProtocol, tasks_)
TEST_MEMBER(NodeLinkMgr, running_)
TEST_MEMBER(NodeLinkMgr, paths_)
TEST_MEMBER(NodeLinkMgr, pending_opens_)
TEST_MEMBER(StreamPipeline, stopped_)
TEST_MEMBER(DatagramMgr, stopped_)

using namespace std::chrono_literals;

static void require_shutdown(bool condition, const char *message)
{
    if (!condition)
    {
        throw std::runtime_error(message);
    }
}

struct ShutdownNode
{
    asio::io_context control{1};
    asio::io_context tcp{1};
    asio::io_context udp{1};
    asio::io_context data{1};
    asio::executor_work_guard<asio::io_context::executor_type> control_work{control.get_executor()};
    asio::executor_work_guard<asio::io_context::executor_type> tcp_work{tcp.get_executor()};
    asio::executor_work_guard<asio::io_context::executor_type> udp_work{udp.get_executor()};
    asio::executor_work_guard<asio::io_context::executor_type> data_work{data.get_executor()};
    asio::ssl::context ssl{asio::ssl::context::tls};
    RelayNode node;
    std::thread control_worker;
    std::vector<std::thread> data_workers;

    NodeConfig configure(std::uint16_t cluster_port)
    {
        auto config = make_test_node_config();
        config.control.address = config.tcp.address = config.datagram.address = "127.0.0.1";
        config.cluster.control_port = cluster_port;
        config.channel.disconnect_timeout = 100ms;
        ssl.use_certificate_chain_file(config.certificate_chain.string());
        ssl.use_private_key_file(config.private_key.string(), asio::ssl::context::pem);
        ssl.load_verify_file(config.server_ca_file.string());
        return config;
    }

    explicit ShutdownNode(std::uint16_t cluster_port = 0) : node(control, tcp, udp, data, ssl, configure(cluster_port))
    {
        control_worker = std::thread([this] { control.run(); });
        data_workers.emplace_back([this] { tcp.run(); });
        data_workers.emplace_back([this] { udp.run(); });
        data_workers.emplace_back([this] { data.run(); });
    }

    void start(std::function<void(std::string)> failure_handler = {})
    {
        asio::post(control, asio::use_future([this, handler = std::move(failure_handler)]() mutable {
            node.start(std::move(handler));
        })).get();
    }

    ~ShutdownNode()
    {
        try
        {
            node.stop();
        }
        catch (...)
        {
            // Keep the executors alive until teardown even if an unexpected drain failure escapes.
        }
        tcp_work.reset();
        udp_work.reset();
        data_work.reset();
        for (auto &worker : data_workers)
        {
            worker.join();
        }
        control_work.reset();
        control_worker.join();
    }
};

static asio::awaitable<void> hold_data_task(std::shared_ptr<AsyncEvent> release)
{
    co_await release->wait();
}

static asio::awaitable<void> fail_data_task()
{
    throw std::runtime_error("injected data task failure");
    co_return;
}

static void stop_drains_all_domains(bool fail_during_stop)
{
    ShutdownNode f;
    f.start();
    auto &protocol = test_node::links(f.node).protocol();
    auto release = std::make_shared<AsyncEvent>(f.data.get_executor());
    std::future<bool> stopped;
    ScopeGuard unblock([&] { asio::post(f.data, [release] { release->notify_all(); }); });

    auto inject = [&]() -> asio::awaitable<void> {
        test_access::FlowProtocol_spawn(protocol, hold_data_task(release));
        if (!fail_during_stop)
        {
            test_access::FlowProtocol_spawn(protocol, fail_data_task());
            asio::steady_timer wait(f.data);
            const auto deadline = std::chrono::steady_clock::now() + 2s;
            while (!test_access::FlowProtocol_stopping_(protocol))
            {
                require_shutdown(std::chrono::steady_clock::now() < deadline, "Data task failure did not stop the service");
                wait.expires_after(1ms);
                co_await wait.async_wait(asio::use_awaitable);
            }
        }
    };
    asio::co_spawn(f.data, inject(), asio::use_future).get();

    stopped = std::async(std::launch::async, [&] { return f.node.stop(); });
    require_shutdown(stopped.wait_for(50ms) == std::future_status::timeout,
                     "Stop returned before the outstanding data task drained");
    if (fail_during_stop)
    {
        asio::post(f.data, asio::use_future([&] {
            require_shutdown(test_access::FlowProtocol_stopping_(protocol), "Shutdown did not reach the data service");
            test_access::FlowProtocol_spawn(protocol, fail_data_task());
        })).get();
    }
    asio::post(f.data, [release] { release->notify_all(); });
    const bool stop_ok = stopped.get();
    unblock.dismiss();
    require_shutdown(stop_ok == !fail_during_stop && f.node.stop() == stop_ok,
                     "Repeated stop did not preserve its shutdown result");
    asio::post(f.control, asio::use_future([&] {
        using State = decltype(test_access::RelayNode_state_(f.node).load());
        auto &links = test_node::links(f.node);
        auto &topology = test_access::RelayNode_topology_(f.node);
        require_shutdown(test_access::RelayNode_state_(f.node).load() == State::Stopped &&
                             !test_access::Topology_running_(topology) &&
                             !test_access::NodeLinkMgr_running_(links) &&
                             test_access::NodeLinkMgr_paths_(links).empty() &&
                             test_access::NodeLinkMgr_pending_opens_(links).empty() &&
                             test_node::cluster(f.node).broadcast(CtrlMessage{"after.stop"}) == ClusterMgr::SendResult::Stopped,
                         "A shutdown error skipped topology or cluster stop");
    })).get();
    asio::post(f.tcp, asio::use_future([&] {
        require_shutdown(test_access::StreamPipeline_stopped_(test_access::RelayNode_tcp_pipeline_(f.node)),
                         "A shutdown error skipped TCP/TLS shutdown");
    })).get();
    asio::post(f.udp, asio::use_future([&] {
        require_shutdown(test_access::DatagramMgr_stopped_(test_access::RelayNode_datagram_mgr_(f.node)),
                         "A shutdown error skipped UDP shutdown");
    })).get();
    asio::post(f.data, asio::use_future([&] {
        require_shutdown(test_access::FlowProtocol_tasks_(protocol) == 0, "Protocol tasks survived stop completion");
    })).get();
}

static void failed_start_drains_published_tasks()
{
    // Fail the master bind after the data listeners and metrics tasks have started.
    asio::io_context io;
    asio::ip::tcp::acceptor occupied(io);
    occupied.open(asio::ip::tcp::v4());
#if RELAYWEAVE_PLATFORM_WINDOWS
    // The cluster listener enables SO_REUSEADDR, so reserve the test port exclusively.
    const BOOL exclusive = TRUE;
    require_shutdown(::setsockopt(occupied.native_handle(), SOL_SOCKET, SO_EXCLUSIVEADDRUSE,
                                  reinterpret_cast<const char *>(&exclusive), sizeof(exclusive)) == 0,
                     "Could not reserve the cluster control port");
#endif
    occupied.bind({asio::ip::address_v4::loopback(), 0});
    occupied.listen();
    ShutdownNode f(occupied.local_endpoint().port());
    bool failed = false;
    try
    {
        f.start();
    }
    catch (const asio::system_error &error)
    {
        failed = error.code() == asio::error::address_in_use;
#if RELAYWEAVE_PLATFORM_WINDOWS
        failed = failed || error.code() == asio::error::access_denied;
#endif
    }
    using State = decltype(test_access::RelayNode_state_(f.node).load());
    require_shutdown(failed && test_access::RelayNode_state_(f.node).load() == State::Stopping,
                     "Partial startup was marked stopped before its tasks drained");
    require_shutdown(f.node.stop(), "Failed startup did not drain normally");
    require_shutdown(test_access::RelayNode_state_(f.node).load() == State::Stopped,
                     "Failed startup did not complete shutdown");
    const auto &config = test_access::RelayNode_config_(f.node);
    asio::ip::tcp::acceptor tcp(f.data, {asio::ip::address_v4::loopback(), config.cluster.tcp_port});
    asio::ip::udp::socket udp(f.data, {asio::ip::address_v4::loopback(), config.cluster.udp_port});
}

static void master_overflow_stops_node(bool already_stopping)
{
    std::promise<std::string> failure;
    auto failed = failure.get_future();
    unsigned notifications = 0;
    ShutdownNode f;
    f.start([&](std::string reason) {
        if (++notifications == 1)
        {
            failure.set_value(std::move(reason));
        }
    });
    asio::post(f.control, asio::use_future([&] {
        auto &cluster = test_node::cluster(f.node);
        const auto limit = test_access::RelayNode_config_(f.node).channel.max_queued_messages;
        auto result = ClusterMgr::SendResult::Submitted;
        // Stay in one control handler so the consumer cannot drain between submissions.
        for (std::size_t i = 0; i < limit + 2 && result == ClusterMgr::SendResult::Submitted; ++i)
        {
            result = cluster.broadcast(CtrlMessage{"overflow.notice"});
        }
        require_shutdown(result == ClusterMgr::SendResult::QueueFull, "Overflow did not return QueueFull");
        require_shutdown(cluster.broadcast(CtrlMessage{"after.overflow"}) == ClusterMgr::SendResult::Stopped,
                         "Failed master continued accepting messages");
        if (already_stopping)
        {
            // The owner can enter stop() before the posted failure notification runs.
            using State = decltype(test_access::RelayNode_state_(f.node).load());
            test_access::RelayNode_state_(f.node).store(State::Stopping);
        }
    })).get();
    require_shutdown(failed.wait_for(2s) == std::future_status::ready, "Fatal error did not notify the Node owner");
    require_shutdown(failed.get() == "master control outbound queue full", "Fatal error lost its cause");
    require_shutdown(!f.node.stop() && !f.node.stop(), "Fatal shutdown did not preserve its failure result");
    asio::post(f.control, asio::use_future([&] {
        using State = decltype(test_access::RelayNode_state_(f.node).load());
        require_shutdown(notifications == 1 && test_access::RelayNode_state_(f.node).load() == State::Stopped &&
                             !test_node::cluster(f.node).stop(),
                         "Fatal shutdown lost its failure result or repeated the notification");
    })).get();
}

int main()
{
    try
    {
        stop_drains_all_domains(false);
        stop_drains_all_domains(true);
        failed_start_drains_published_tasks();
        master_overflow_stops_node(false);
        master_overflow_stops_node(true);
        std::cout << "[PASS] Shutdown results, runtime failures, partial startup and repeated stop\n";
        return 0;
    }
    catch (const std::exception &error)
    {
        std::cerr << "[FAIL] " << error.what() << '\n';
        return 1;
    }
}
