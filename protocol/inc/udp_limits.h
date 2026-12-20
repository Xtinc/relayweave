#ifndef RELAYWEAVE_UDP_LIMITS_H
#define RELAYWEAVE_UDP_LIMITS_H

#include "message.h"
#include "path_mtu.h"
#include <algorithm>

/** @brief Carry directional fragment payload budgets on the existing attachment and ready messages.
 * Zero in both directions selects legacy unframed datagrams. Values always use Consumer perspective. */
struct UdpLimits
{
    static constexpr std::size_t header = 8;
    static constexpr std::size_t access = 20 + 8 + DatagramHeader::length + header;
    static constexpr std::size_t transit = access + LnkFrameHeader::length;
    static constexpr std::uint16_t smallest = pmtu::minimum - transit;
    static constexpr std::uint16_t largest = pmtu::maximum - access;
    // Every fragment of one maximum routed datagram at the smallest budget.
    static constexpr std::size_t routed_burst = (LnkFrameHeader::maximum_payload + smallest - 1) / smallest;

    std::uint16_t forward = 0;
    std::uint16_t reverse = 0;

    /** @brief Compute the per-hop user budget. @param mtu IPv4 bytes or zero for unknown.
     * @param link True for NodeLink encapsulation. @return Bytes available after all headers. */
    static std::uint16_t budget(std::uint16_t mtu, bool link)
    {
        return (mtu ? mtu : pmtu::fallback) - (link ? transit : access);
    }

    /** @brief Fall back to a conservative NodeLink size for a missing hop or an older Master. */
    static UdpLimits unknown_link()
    {
        const auto size = budget(0, true);
        return {size, size};
    }

    /** @brief Intersect two path sections. @param other Other endpoint's capabilities.
     * @return Smaller limits or legacy mode if either participant lacks support. */
    UdpLimits intersect(UdpLimits other) const noexcept
    {
        return {std::min(forward, other.forward), std::min(reverse, other.reverse)};
    }

    /** @brief Add negotiated fields for capable peers. @param params Outgoing object. */
    void write(njson &params) const
    {
        if (forward && reverse)
        {
            params["udp_fragment_version"] = 1u;
            params["udp_forward_bytes"] = forward;
            params["udp_reverse_bytes"] = reverse;
        }
    }

    /** @brief Decode the extension. @param params Incoming object.
     * @return Validated budgets or legacy mode for absent or unsupported versions. */
    static UdpLimits read(const njson &params)
    {
        if (!params.contains("udp_fragment_version") || config::require_unsigned(params, "udp_fragment_version") != 1)
        {
            return {};
        }
        const auto f = config::require_unsigned(params, "udp_forward_bytes");
        const auto r = config::require_unsigned(params, "udp_reverse_bytes");
        if (f < smallest || r < smallest || f > largest || r > largest)
        {
            throw std::invalid_argument("invalid UDP fragment budget");
        }
        return {static_cast<std::uint16_t>(f), static_cast<std::uint16_t>(r)};
    }
};
#endif
