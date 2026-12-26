#ifndef RELAYWEAVE_AGENT_SESSION_H
#define RELAYWEAVE_AGENT_SESSION_H

#include "agent_common.h"
#include "agent_config.h"
#include "dtls_channel.h"
#include "xfr_channel.h"
#include <memory>
#include <variant>

class Forwarder;

// State and coroutine entry points belong to Forwarder's transfer executor.
class AgentSession : public std::enable_shared_from_this<AgentSession>
{
  public:
    AgentSession(Forwarder &owner, std::uint64_t request, ServiceKey service, std::string destination,
                 std::chrono::steady_clock::time_point deadline);
    /**
     * @brief Own the session lifecycle on transfer_io, using a one-shot preferred path for consumers.
     * @param configured_path Validated configured Node sequence; empty selects automatically.
     * @return Completes after transfer tasks and sockets drain. Forwarder removes the session on completion.
     * @pre The caller retains the session until the task completes.
     */
    asio::awaitable<void> run(std::vector<std::string> configured_path);
    // Returns true when this call supplies the first cancellation cause.
    bool cancel(std::string cause);

  private:
    friend class Forwarder;

    struct StreamData
    {
        explicit StreamData(asio::any_io_executor executor) : resolver(executor), local(executor), transfer(executor)
        {
        }
        asio::ip::tcp::resolver resolver;
        asio::ip::tcp::socket local;
        asio::ip::tcp::socket transfer;
        std::optional<TLSStream> tls;
    };

    struct DatagramData
    {
        explicit DatagramData(asio::any_io_executor executor) : resolver(executor), transfer(executor)
        {
        }
        asio::ip::udp::resolver resolver;
        asio::ip::udp::socket transfer;
        std::optional<asio::ip::udp::socket> target;
        UdpChannel channel;
        std::unique_ptr<DtlsChannel> dtls;
        asio::ip::udp::endpoint local_peer;
        std::optional<BytesBuf> first_packet;
        std::chrono::steady_clock::time_point last_activity;

        /** @brief Submit one datagram using the association's selected transport. */
        asio::awaitable<bool> send(std::span<const std::uint8_t> payload)
        {
            if (dtls)
                return dtls->send(transfer, payload);
            return channel.send(transfer, payload);
        }
    };

    /** @brief Node attachment retained on transfer_io for all transport types. */
    struct RelayEndpoint
    {
        std::uint64_t uuid = 0;
        std::uint64_t ticket = 0;
        std::string address;
        std::uint16_t port = 0;
    };

    bool producer() const
    {
        return target != nullptr;
    }

    /** @brief Validate the attachment and prepare UDP framing before publishing the endpoint. */
    void install_endpoint(const njson &params);
    void handle(CtrlCommand command, const njson &params);
    void fail(std::string cause);
    /** @brief Check the signed peer on transfer_io and arm expiry before service exchange. */
    void authorize(PeerIdentity identity);
    void close_io();
    void throw_if_cancelled() const;
    asio::awaitable<void> attach();
    asio::awaitable<void> attach_stream(RelayAttach attachment, asio::any_io_executor probes);
    asio::awaitable<BytesBuf> attach_udp(RelayAttach attachment, asio::any_io_executor probes);
    /** @brief Connect the UDP target after service verification for encrypted associations. */
    asio::awaitable<void> connect_udp_target();
    /** @brief Verify the DTLS peer and service before the Producer connects and confirms. */
    asio::awaitable<void> establish_dtls();
    DatagramData *active_datagram();
    /** @brief Forwarder holds the session and payload until the listener's send completes. */
    asio::awaitable<void> send_local_datagram(std::span<const std::uint8_t> payload);
    void expire_datagram(std::chrono::steady_clock::time_point cutoff);
    asio::awaitable<void> relay_datagrams(DatagramData &sockets, auto &channel);
    /** @brief Authenticate the peer and confirm the service before touching the TLS Producer target. */
    asio::awaitable<void> establish_tls();
    /** @brief Complete TLS shutdown and carrier EOF on transfer_io within one disconnect deadline. */
    asio::awaitable<void> finish_tls();
    /** @brief Connect the Producer local TCP target within the original setup deadline. */
    asio::awaitable<void> connect_target();
    /** @brief Limit one setup operation to its remaining absolute establishment budget. */
    std::chrono::steady_clock::duration remaining(std::chrono::steady_clock::duration timeout) const;
    enum class Phase { Opening, TunnelReady, Ready };
    bool ready() const { return phase == Phase::Ready; }
    bool tunnel_ready() const { return phase >= Phase::TunnelReady; }

    Forwarder &owner;
    std::uint64_t request;
    ServiceKey service;
    std::string destination;
    std::chrono::steady_clock::time_point deadline;
    RelaySelection selection;
    std::optional<RelayEndpoint> endpoint;
    std::optional<std::size_t> forward;
    const AgentServiceConfig *target = nullptr; // Producers borrow the immutable service from AgentConfig.
    using Data = std::variant<StreamData, DatagramData>;
    Data data;
    asio::steady_timer changed;
    asio::system_timer expiry;
    /** @brief Borrowed from the immutable forward configuration. */
    std::string_view expected_peer;
    std::optional<PeerIdentity> peer;
    Phase phase = Phase::Opening;
    bool node_closed = false;
    std::string reason;
};

#endif
