#include "udp_receive_buffer.h"
#include "udp_buffer_check.h"
#include <algorithm>
#include <array>
#include <fstream>
#include <iostream>

namespace
{
using udp = asio::ip::udp;

template <udp_buffer::Role role>
void verify(asio::io_context &io, int requested, int maximum)
{
    udp::socket sender(io, udp::v4());
    for (int attempt = 0; attempt < 2; ++attempt)
    {
        udp::socket receiver(io, udp::v4());
        udp_buffer::configure<role>(receiver);
        check_udp_buffer(receiver, requested);
        // Asio normalizes SO_RCVBUF on Linux. Check the raw value used by the diagnostic too.
        int actual = 0;
        socklen_t length = sizeof(actual);
        if (::getsockopt(receiver.native_handle(), SOL_SOCKET, SO_RCVBUF, &actual, &length) != 0)
        {
            throw std::system_error(errno, std::generic_category(), "getsockopt");
        }
        // Below this range the kernel may enforce a minimum.
        if (maximum >= 65536 && actual != 2 * std::min(requested, maximum))
        {
            throw std::runtime_error("Unexpected Linux receive buffer accounting");
        }
        receiver.bind({asio::ip::address_v4::loopback(), 0});
        const std::array<unsigned char, 3> payload{1, 3, 5};
        sender.send_to(asio::buffer(payload), receiver.local_endpoint());
        std::array<unsigned char, 3> received{};
        if (receiver.receive(asio::buffer(received)) != payload.size() || received != payload)
        {
            throw std::runtime_error("UDP delivery failed after configuring receive buffer");
        }
    }
}
} // namespace

int main()
{
    try
    {
        asio::io_context io;
        int maximum = -1;
        std::ifstream("/proc/sys/net/core/rmem_max") >> maximum;
        verify<udp_buffer::Role::NodeData>(io, 2 * 1024 * 1024, maximum);
        verify<udp_buffer::Role::NodeLink>(io, 2 * 1024 * 1024, maximum);
        verify<udp_buffer::Role::Listener>(io, 512 * 1024, maximum);
        verify<udp_buffer::Role::Transfer>(io, 512 * 1024, maximum);
        verify<udp_buffer::Role::Target>(io, 512 * 1024, maximum);
        std::cout << "[PASS] Five UDP roles reopened and delivered with rmem_max=" << maximum << '\n';
    }
    catch (const std::exception &error)
    {
        std::cerr << "[FAIL] " << error.what() << '\n';
        return 1;
    }
}
