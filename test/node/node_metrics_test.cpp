#include "node_control.h"
#include "tls_test_config.h"
#include "node_journal.h"
#include "registry_mgr.h"
#include "flow_protocol.h"
#include "member_access.h"
#include <iostream>

TEST_MEMBER(FlowProtocol, forwarded_bytes_)
TEST_MEMBER(NodeMetrics, bandwidth_at_)

using namespace std::chrono_literals;

static void require_metrics(bool condition, const char *message)
{
    if (!condition)
    {
        throw std::runtime_error(message);
    }
}

static void verify_bandwidth(bool transit)
{
    asio::io_context control(1);
    asio::io_context tcp(1);
    asio::io_context udp(1);
    asio::io_context data(1);
    NodeJournal journal(control.get_executor());
    const ControlNodeConfig limits{"127.0.0.1", 0, 8, 8, 8};
    RegistryMgr registry(limits, journal);
    asio::ssl::context ssl(asio::ssl::context::tls);
    auto session =
        std::make_shared<TLSChannel>(asio::ip::tcp::socket(control), ssl, TLSChannelRole::S, test_tls::defaults);
    const auto id = registry.add(session);
    require_metrics(registry.register_service(id, "metrics", RelayProtocol::Tcp) == RegistryMgr::Result::Registered,
                    "Metrics service was not registered");
    auto traffic = registry.find_service("metrics")->traffic;
    FlowProtocol protocol(data.get_executor(), control.get_executor(),
                          "metrics", "127.0.0.1", 0, "127.0.0.1", 0, journal);
    NodeMetrics metrics(control.get_executor(), tcp.get_executor(), udp.get_executor(), registry, 1);
    const auto before_start = std::chrono::steady_clock::now();
    metrics.start(protocol);
    asio::post(control, [&] {
        const auto initial = metrics.queue_delays();
        const auto invalid = std::numeric_limits<std::uint32_t>::max();
        require_metrics(initial.control_queue_delay_us == invalid && initial.transfer_tcp_queue_delay_us == invalid &&
                            initial.transfer_udp_queue_delay_us == invalid,
                        "Unmeasured executor delay was reported as healthy");
        require_metrics(metrics.available() == 1.0 && metrics.uptime() <= std::chrono::steady_clock::now() - before_start,
                        "Metrics did not record the startup time");
        // Exercise each source independently so one cannot hide stale samples from the other.
        test_access::FlowProtocol_forwarded_bytes_(protocol).store(transit ? 100'000'000 : 0);
        traffic->rx.add(transit ? 1000 : 1'000'000);
        traffic->tx.add(2000);
        test_access::NodeMetrics_bandwidth_at_(metrics) -= 5s;
    });
    control.poll();

    bool sampled = false;
    double available = 1.0;
    const auto deadline = std::chrono::steady_clock::now() + 3s;
    while (!sampled && std::chrono::steady_clock::now() < deadline)
    {
        tcp.restart();
        tcp.poll();
        udp.restart();
        udp.poll();
        control.restart();
        asio::post(control, [&] {
            const auto delays = metrics.queue_delays();
            const auto invalid = std::numeric_limits<std::uint32_t>::max();
            sampled = delays.control_queue_delay_us != invalid && delays.transfer_tcp_queue_delay_us != invalid &&
                      delays.transfer_udp_queue_delay_us != invalid;
            available = metrics.available();
        });
        control.run_for(10ms);
    }
    require_metrics(sampled, "One or more executor probes did not run");
    require_metrics(available == 0.0 && protocol.take_forwarded_bytes() == 0,
                    transit ? "Transit bytes were omitted" : "Current service rate was omitted");
    require_metrics(traffic->rx_bytes_per_second() > 0 && traffic->tx_bytes_per_second() > 0,
                    "Control probe did not sample service traffic");

    // Cancel on each owning executor and drain callbacks before destroying the metrics provider.
    asio::post(control, [&metrics] { metrics.stop_control(); });
    control.restart();
    control.poll();
    asio::post(tcp, [&metrics] { metrics.stop_tcp(); });
    asio::post(udp, [&metrics] { metrics.stop_udp(); });
    for (auto *io : {&tcp, &udp, &control})
    {
        io->restart();
        io->poll();
        require_metrics(io->stopped(), "Cancelled probe callbacks rearmed or left work pending");
    }
}

int main()
{
    try
    {
        verify_bandwidth(false);
        verify_bandwidth(true);
        std::cout << "[PASS] Metrics bootstrap, executor probes, local and transit bandwidth and cancellation drain\n";
        return 0;
    }
    catch (const std::exception &error)
    {
        std::cerr << "[FAIL] " << error.what() << '\n';
        return 1;
    }
}
