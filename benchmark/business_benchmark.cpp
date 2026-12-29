#include "relay_workload.h"
#include "relay_agent.h"
#include "member_access.h"
#include "node_test_config.h"
#include <thread>

TEST_MEMBER(RelayAgent, streams_)
TEST_MEMBER(RelayAgent, datagrams_)
TEST_MEMBER(Forwarder, service_nodes_)
TEST_MEMBER(Forwarder, relays_)
TEST_MEMBER(RelayNode, relay_sessions_)

namespace
{
using namespace relay_bench;
using bench::Clock;
using bench::Timer;
const auto loopback = asio::ip::address_v4::loopback();

/** @brief Keep one production executor alive through owner-initiated shutdown. */
struct Domain
{
    asio::io_context io{1};
    asio::executor_work_guard<asio::io_context::executor_type> work{io.get_executor()};
};

/** @brief Observe session state on its owning executor, without modifying routing or discovery.
 * @param ready Read-only condition evaluated on each poll.
 * @param error Diagnostic if readiness or drainage takes longer than 12 seconds.
 * @return Completes once the condition holds, or throws on timeout or cancellation.
 */
template <class Predicate>
asio::awaitable<void> wait_until(Predicate ready, const char *error)
{
    const auto deadline = Clock::now() + 12s;
    asio::steady_timer timer(co_await asio::this_coro::executor);
    while (!ready())
    {
        require(Clock::now() < deadline, error);
        timer.expires_after(2ms);
        co_await timer.async_wait(asio::use_awaitable);
    }
}

/** @brief Load the shared test identity and Node trust store into an Agent client context. */
void load_client(asio::ssl::context &context)
{
    const auto dir = test_data::directory();
    context.load_verify_file((dir / "tls_channel_test_ca.pem").string());
    context.use_certificate_chain_file((dir / "tls_channel_test_client.pem").string());
    context.use_private_key_file((dir / "tls_channel_test_client.key").string(), asio::ssl::context::pem);
}

/** @brief Drive the application and target on one thread through two real Agents and one Node.
 * The caller owns the report. Control and data domains keep running until all three owners drain.
 */
struct Business
{
    bench::Report &report;
    asio::io_context app{1};
    tcp::acceptor plain_target{app, {loopback, 0}};
    tcp::acceptor secure_target{app, {loopback, 0}};
    udp::socket udp_target{app, {loopback, 0}};
    tcp::endpoint plain;
    tcp::endpoint encrypted;
    udp::endpoint datagram;

    /** @brief Time a verified first reply, duplex payload and application EOF separately. */
    asio::awaitable<void> stream(std::string protocol, tcp::endpoint entry, tcp::acceptor &target)
    {
        tcp::socket client(app);
        tcp::socket service(app);
        constexpr std::size_t size = 32768;
        Timer first;
        co_await client.async_connect(entry, asio::use_awaitable);
        client.set_option(tcp::no_delay(true));
        co_await send(client, 1, 64, 0);
        co_await target.async_accept(service, asio::use_awaitable);
        service.set_option(tcp::no_delay(true));
        co_await receive(service, 1, 64, 0);
        co_await send(service, 1, 64, 1);
        co_await receive(client, 1, 64, 1);
        first.stop();

        Timer transfer;
        co_await (exchange(client, report.iterations, size, 0) && exchange(service, report.iterations, size, 1));
        transfer.stop();
        Timer close;
        co_await (finish(client) && finish(service));
        close.stop();

        const auto prefix = "business/" + protocol + "/";
        report.add(prefix + "first_reply", 1, 128, first, 128, {{"includes_setup", true}});
        const auto bytes = report.iterations * size * 2;
        report.add(prefix + "duplex", report.iterations * 2, bytes, transfer, bytes,
                   {{"chunk_bytes", size}, {"directions", 2}, {"includes_setup", false}});
        report.add(prefix + "application_eof", 1, 0, close, 1);
    }

    /** @brief Check the first request and two payload sizes on the same UDP association. */
    asio::awaitable<void> datagrams()
    {
        udp::socket client(app, {loopback, 0});
        client.connect(datagram);
        udp::endpoint source;
        udp::endpoint association;
        BytesBuf buffer(4097);
        auto roundtrip = [&](BytesBuf &request) -> asio::awaitable<void> {
            require(co_await client.async_send(asio::buffer(request), asio::use_awaitable) == request.size(),
                    "short UDP request");
            const auto count = co_await udp_target.async_receive_from(asio::buffer(buffer), source, asio::use_awaitable);
            require(count == request.size() && std::equal(request.begin(), request.end(), buffer.begin()),
                    "UDP request changed");
            if (!association.port())
            {
                association = source;
            }
            require(source == association, "UDP association changed during transfer");
            buffer[count - 1] ^= 0xff;
            require(co_await udp_target.async_send_to(asio::buffer(buffer.data(), count), source, asio::use_awaitable) == count,
                    "short UDP reply");
            const auto received = co_await client.async_receive(asio::buffer(buffer), asio::use_awaitable);
            buffer[count - 1] ^= 0xff;
            require(received == count && std::equal(request.begin(), request.end(), buffer.begin()), "UDP reply changed");
        };
        auto probe = packet(64, 0, 0);
        Timer first;
        co_await roundtrip(probe);
        first.stop();
        report.add("business/udp/first_reply", 1, 128, first, 128, {{"includes_setup", true}});
        for (const auto size : {1400u, 4096u})
        {
            std::vector<double> latency;
            latency.reserve(report.iterations);
            auto request = packet(size, 0, 0);
            Timer transfer;
            for (std::uint64_t sequence = 1; sequence <= report.iterations; ++sequence)
            {
                std::memcpy(request.data(), &sequence, sizeof(sequence));
                const auto began = Clock::now();
                co_await roundtrip(request);
                latency.push_back(std::chrono::duration<double, std::micro>(Clock::now() - began).count());
            }
            transfer.stop();
            bench::Json details{{"packet_bytes", size}, {"in_flight", 1}, {"includes_setup", false}};
            add_latency(details, latency);
            report.add("business/udp/roundtrip/" + std::to_string(size), report.iterations,
                       report.iterations * size * 2, transfer, report.iterations, std::move(details));
        }
    }

    /** @brief Reserve loopback ports, start the services and join all workers before owner destruction. */
    void run_all()
    {
        asio::ssl::context server(asio::ssl::context::tls_server);
        asio::ssl::context publisher(asio::ssl::context::tls_client);
        asio::ssl::context subscriber(asio::ssl::context::tls_client);
        load_client(publisher);
        load_client(subscriber);
        const auto dir = test_data::directory();
        auto config = make_test_node_config();
        config.ca_file = dir / "tls_channel_test_client_ca.pem";
        server.load_verify_file(config.ca_file.string());
        server.use_certificate_chain_file(config.certificate_chain.string());
        server.use_private_key_file(config.private_key.string(), asio::ssl::context::pem);

        const auto host = loopback.to_string();
        tcp::acceptor control(app, {loopback, 0});
        tcp::acceptor data(app, {loopback, 0});
        tcp::acceptor link(app, {loopback, 0});
        tcp::acceptor tcp_entry(app, {loopback, 0});
        tcp::acceptor tls_entry(app, {loopback, 0});
        udp::socket udp_data(app, {loopback, 0});
        udp::socket udp_entry(app, {loopback, 0});
        udp::socket udp_link(app, {loopback, 0});
        config.control.address = config.tcp.address = config.datagram.address = host;
        config.control.port = control.local_endpoint().port();
        config.tcp.port = data.local_endpoint().port();
        config.datagram.port = udp_data.local_endpoint().port();
        config.cluster.tcp_port = link.local_endpoint().port();
        config.cluster.udp_port = udp_link.local_endpoint().port();
        plain = tcp_entry.local_endpoint();
        encrypted = tls_entry.local_endpoint();
        datagram = udp_entry.local_endpoint();
        AgentConfig publish;
        publish.business_ca_file = test_data::directory() / "tls_channel_test_client_ca.pem";
        AgentConfig subscribe;
        subscribe.business_ca_file = test_data::directory() / "tls_channel_test_client_ca.pem";
        publish.host = subscribe.host = host;
        publish.port = subscribe.port = config.control.port;
        publish.services = {{"plain", host, plain_target.local_endpoint().port(), RelayProtocol::Tcp},
                            {"secure", host, secure_target.local_endpoint().port(), RelayProtocol::Tls},
                            {"datagram", host, udp_target.local_endpoint().port(), RelayProtocol::Udp}};
        subscribe.forwards = {{"plain", host, plain.port(), RelayProtocol::Tcp},
                              {"secure", host, encrypted.port(), RelayProtocol::Tls, {}, "test-agent"},
                              {"datagram", host, datagram.port(), RelayProtocol::Udp}};
        subscribe.udp_idle_timeout = 500ms;

        Domain master;
        Domain streams;
        Domain packets;
        Domain links;
        Domain producer_control;
        Domain producer_streams;
        Domain producer_datagrams;
        Domain consumer_control;
        Domain consumer_streams;
        Domain consumer_datagrams;
        RelayNode node(master.io, streams.io, packets.io, links.io, server, std::move(config));
        RelayAgent producer(producer_control.io, producer_streams.io, producer_datagrams.io, publisher, std::move(publish));
        RelayAgent consumer(consumer_control.io, consumer_streams.io, consumer_datagrams.io, subscriber, std::move(subscribe));
        std::exception_ptr failure;
        try
        {
            control.close();
            data.close();
            link.close();
            udp_data.close();
            udp_link.close();
            node.start();
            producer.start();
            tcp_entry.close();
            tls_entry.close();
            udp_entry.close();
            consumer.start();
        }
        catch (...)
        {
            failure = std::current_exception();
        }
        const std::array controls{&master, &producer_control, &consumer_control};
        const std::array transfers{&streams, &packets, &links, &producer_streams, &producer_datagrams,
                                   &consumer_streams, &consumer_datagrams};
        std::vector<std::jthread> control_workers;
        ScopeGuard release_control([&] {
            for (auto *domain : controls)
                domain->work.reset();
        });
        std::vector<std::jthread> transfer_workers;
        ScopeGuard release_transfer([&] {
            for (auto *domain : transfers)
                domain->work.reset();
        });
        for (auto *domain : controls)
            control_workers.emplace_back([domain] { domain->io.run(); });
        for (auto *domain : transfers)
            transfer_workers.emplace_back([domain] { domain->io.run(); });
        try
        {
            if (failure)
            {
                std::rethrow_exception(failure);
            }
            auto &in = test_access::RelayAgent_streams_(consumer);
            auto &udp_in = test_access::RelayAgent_datagrams_(consumer);
            auto &out = test_access::RelayAgent_streams_(producer);
            auto &udp_out = test_access::RelayAgent_datagrams_(producer);
            const std::array<Forwarder *, 4> managers{&in, &udp_in, &out, &udp_out};
            auto drained = [&]() -> asio::awaitable<void> {
                for (auto *owner : managers)
                {
                    co_await asio::co_spawn(owner->executor(), wait_until([owner] {
                        return test_access::Forwarder_relays_(*owner).empty();
                    }, "Agent transport did not drain"), asio::use_awaitable);
                }
                co_await asio::co_spawn(master.io, wait_until([&] { return test_access::RelayNode_relay_sessions_(node).empty(); },
                    "node did not drain"), asio::use_awaitable);
            };
            auto iteration = [&]() -> asio::awaitable<void> {
                co_await asio::co_spawn(consumer_streams.io, wait_until([&] {
                    return test_access::Forwarder_service_nodes_(in).size() == 2;
                }, "stream service discovery timed out"), asio::use_awaitable);
                co_await asio::co_spawn(consumer_datagrams.io, wait_until([&] {
                    return test_access::Forwarder_service_nodes_(udp_in).size() == 1;
                }, "service discovery timed out"), asio::use_awaitable);
                co_await stream("tcp", plain, plain_target);
                co_await drained();
                co_await stream("tls", encrypted, secure_target);
                co_await drained();
                co_await datagrams();
                co_await drained();
            };
            for (unsigned repeat = 0; repeat < report.repeats; ++repeat)
            {
                run(app, iteration());
            }
        }
        catch (...)
        {
            failure = std::current_exception();
        }
        auto stop = [&](auto action) {
            try
            {
                action();
            }
            catch (...)
            {
                if (!failure)
                {
                    failure = std::current_exception();
                }
            }
        };
        stop([&] { consumer.stop(); });
        stop([&] { producer.stop(); });
        stop([&] { require(node.stop(), "Node shutdown failed"); });
        if (failure)
        {
            std::rethrow_exception(failure);
        }
    }
};
} // namespace

int main(int argc, char **argv)
{
    try
    {
        bench::Report report(argc, argv, 1024);
        Business{report}.run_all();
        report.save();
    }
    catch (const std::exception &error)
    {
        std::cerr << "[FAIL] " << error.what() << '\n';
        return 1;
    }
}
