#ifndef PROXY_TLS_CHANNEL_H
#define PROXY_TLS_CHANNEL_H

#include "asio.hpp"
#include "asio/experimental/channel.hpp"
#include "asio/ssl.hpp"
#include "peer_identity.h"
#include <map>

inline constexpr auto use_nothrow_awaitable = asio::as_tuple(asio::use_awaitable);

template <typename F> class ScopeGuard
{
  public:
    explicit ScopeGuard(F &&f) : f_(std::forward<F>(f)), active_(true)
    {
    }
    ScopeGuard(ScopeGuard &&other) noexcept : f_(std::move(other.f_)), active_(std::exchange(other.active_, false))
    {
    }
    ScopeGuard(const ScopeGuard &) = delete;
    ScopeGuard &operator=(const ScopeGuard &) = delete;
    ~ScopeGuard()
    {
        if (active_)
        {
            f_();
        }
    }

    void dismiss()
    {
        active_ = false;
    }

  private:
    F f_;
    bool active_;
};

/**
 * @brief Own bounded IPv4 admission penalties for one TCP listener on its single-threaded executor.
 * @details Access advances one shared minute clock and ages the whole table. Entries contain only
 * counters, never individual timestamps. IPv4 loopback (127.0.0.0/8) is never tracked or blocked.
 * No tasks or external dependencies are retained.
 */
class PeerBlacklist
{
  public:
    using Clock = std::chrono::steady_clock;
    static constexpr auto round_duration = std::chrono::minutes(1);
    static constexpr std::uint8_t failure_limit = 5;
    static constexpr std::uint16_t initial_rounds = 30;
    static constexpr std::uint16_t maximum_rounds = 720;
    static constexpr std::size_t capacity = 16384;
    enum class Renewal { Fixed, ExtendOnReject };
    enum class Result { None, Banned, Full };

    /**
     * @brief Initialize the listener's common aging clock without starting a timer.
     * @param listener Listener name copied for ban and capacity diagnostics.
     * @param renewal Only NodeLink TCP extends an active ban on each rejected connection.
     */
    explicit PeerBlacklist(std::string_view listener, Renewal renewal = Renewal::Fixed);

    std::string_view listener() const noexcept
    {
        return listener_;
    }

    /**
     * @brief Age entries and reject active bans according to the listener renewal policy.
     * @param address IPv4 source of a newly accepted TCP socket, independent of its source port.
     * @return True when the socket must be rejected; false for loopback, an allowed or expired source.
     * @pre Call exactly once per accepted socket, on this listener's executor.
     */
    bool blocked(asio::ip::address_v4 address);

    /**
     * @brief Record one qualifying failure, banning on the fifth this round.
     * @param address IPv4 source captured before transferring ownership of the accepted socket.
     * @param reason Diagnostic reason used only when a new ban is installed.
     * @return Banned on a new ban, Full on the first capacity failure per round, otherwise None.
     * @pre Call at most once per failed connection, on this listener's executor.
     */
    Result record_failure(asio::ip::address_v4 address, std::string_view reason);

  private:
    struct Entry
    {
        std::uint8_t failures = 0;
        std::uint16_t rounds = 0;
    };

    /** @brief Clear all suspicion counters and subtract elapsed rounds from bans in one bounded scan. */
    void age(Clock::time_point now);

    std::string listener_;
    Renewal renewal_;
    Clock::time_point round_at_ = Clock::now();
    std::map<std::uint32_t, Entry> entries_;
    bool capacity_reported_ = false;
};

struct TLSChannelConfig
{
    std::chrono::steady_clock::duration handshake_timeout = std::chrono::seconds(5);
    std::chrono::steady_clock::duration disconnect_timeout = std::chrono::seconds(5);
    std::chrono::steady_clock::duration heartbeat_interval = std::chrono::seconds(5);
    std::chrono::steady_clock::duration heartbeat_timeout = std::chrono::seconds(30);
    std::size_t max_queued_messages = 100;
};

enum class TLSChannelRole
{
    C,
    S,
};

using TLSStream = asio::ssl::stream<asio::ip::tcp::socket>;

void configure_tls_client(TLSStream &stream, const std::string &verify_host,
                          const std::optional<std::string> &sni_name = std::nullopt);
void configure_tls_server(TLSStream &stream);

/**
 * @brief Load a control endpoint's own credentials and its peer trust root.
 * @param context Fresh Agent, Node or cluster control context.
 * @param chain Local PEM certificate chain.
 * @param key Matching PEM private key.
 * @param ca Trust root selected for this control channel.
 */
void configure_control_tls(asio::ssl::context &context, const std::filesystem::path &chain,
                           const std::filesystem::path &key, const std::filesystem::path &ca);

/**
 * @brief Retain the local control credentials in a separate mutual X.509 context.
 * @param identity Source of the certificate chain and private key.
 * @param ca Client CA bundle for business peers.
 * @param protocol TLS 1.3 or DTLS 1.2 service.
 * @return A fresh context owned by the Forwarder until its sessions drain.
 */
asio::ssl::context make_business_context(asio::ssl::context &identity, const std::filesystem::path &ca,
                                         RelayProtocol protocol);

template <typename Stream>
asio::awaitable<CtrlMessage> read_ctrl_frame(Stream &stream, std::chrono::steady_clock::time_point deadline)
{
    const auto remaining = [&]() {
        const auto value = deadline - std::chrono::steady_clock::now();
        if (value <= std::chrono::steady_clock::duration::zero())
        {
            throw asio::system_error(asio::error::timed_out, "frame read deadline");
        }
        return value;
    };
    WireMessage::Header header{};
    co_await asio::async_read(stream, asio::buffer(header), asio::cancel_after(remaining(), asio::use_awaitable));
    BytesBuf payload(WireMessage::decode_length(header));
    co_await asio::async_read(stream, asio::buffer(payload), asio::cancel_after(remaining(), asio::use_awaitable));
    co_return CtrlMessage::deserialize(payload);
}

// A broadcast can share one encoded message (including all fragments) until every write completes.
using SharedControlFrame = std::shared_ptr<const BytesBuf>;

class TLSChannel : public std::enable_shared_from_this<TLSChannel>
{
    using tcp = asio::ip::tcp;
    using time_point = std::chrono::steady_clock::time_point;
    using write_channel = asio::experimental::channel<void(asio::error_code, SharedControlFrame)>;
    using receive_channel = asio::experimental::channel<void(asio::error_code, CtrlMessage)>;
    using signal_channel = asio::experimental::channel<void(asio::error_code)>;

    enum class State
    {
        Created,
        Handshaking,
        Connected,
        Closing,
        Closed,
    };

  public:
    /**
     * @brief Adopt a connected socket and borrow immutable settings for all channel operations.
     * @param socket Connected TCP socket transferred to the channel.
     * @param ssl_context TLS context used to initialize the stream.
     * @param role Client or server side of the TLS handshake.
     * @param config Settings that must stay alive and unchanged until the channel and its tasks are gone.
     */
    TLSChannel(tcp::socket &&socket, asio::ssl::context &ssl_context, TLSChannelRole role,
               const TLSChannelConfig &config);
    TLSChannel(tcp::socket &&, asio::ssl::context &, TLSChannelRole, const TLSChannelConfig &&) = delete;
    TLSChannel(const TLSChannel &) = delete;
    TLSChannel &operator=(const TLSChannel &) = delete;
    TLSChannel(TLSChannel &&) = delete;
    TLSChannel &operator=(TLSChannel &&) = delete;

    asio::awaitable<void> start(std::string verify_host, std::optional<std::string> sni_name = std::nullopt);
    /** @brief Request closure. The channel retains itself through TLS shutdown on its executor. */
    void disconnect();
    asio::awaitable<CtrlMessage> async_receive(
        std::chrono::steady_clock::duration timeout = std::chrono::steady_clock::duration::max());
    void send(CtrlMessage message);
    void send_packed(SharedControlFrame frame);
    asio::any_io_executor executor() const noexcept;
    std::string_view peer() const noexcept;
    /**
     * @brief Read an authenticated device on the control executor after start().
     * @return The verified peer identity or an exception for an invalid device certificate.
     */
    PeerIdentity device_identity() { return peer_identity(stream_.native_handle()); }
    /** @brief Immediately terminate an unauthorized connection on the channel executor. */
    void abort()
    {
        request_close();
        finalize_close();
    }
    /**
     * @brief Classify a server handshake failure for control listener admission.
     * @param error Error returned by the failed TLS handshake.
     * @return True only for explicit certificate or protocol violations. Transport errors,
     * including EOF reported by OpenSSL, never count against the source address.
     */
    static bool peer_violation(const asio::error_code &error) noexcept;

  private:
    asio::awaitable<void> run();
    asio::awaitable<void> rloop(time_point &deadline);
    asio::awaitable<void> wloop();
    asio::awaitable<void> keepalive(time_point &deadline);

    void configure_tls(const std::string &verify_host, const std::optional<std::string> &sni_name);
    void enqueue_message(SharedControlFrame message);
    void request_close();
    void finalize_close() noexcept;
    static const char *state_name(State state) noexcept;

  private:
    asio::any_io_executor executor_;
    TLSStream stream_;
    TLSChannelRole role_;
    const TLSChannelConfig &config_;
    write_channel write_channel_;
    receive_channel receive_channel_;
    signal_channel close_channel_;
    std::string log_context_;

    State state_ = State::Created;
};

TLSChannelConfig parse_channel_config(const njson &root);

using ControlSession = TLSChannel;
using ControlSessionPtr = std::shared_ptr<ControlSession>;

#endif // PROXY_TLS_CHANNEL_H
