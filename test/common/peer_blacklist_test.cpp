#include "tls_channel.h"
#include "member_access.h"
#include <iostream>
#include <stdexcept>

TEST_MEMBER(PeerBlacklist, age)
TEST_MEMBER(PeerBlacklist, round_at_)
TEST_MEMBER(PeerBlacklist, entries_)

namespace
{
using namespace std::chrono_literals;
using Clock = PeerBlacklist::Clock;
using Result = PeerBlacklist::Result;
const auto address = asio::ip::make_address_v4("192.0.2.1");
const auto other = asio::ip::make_address_v4("192.0.2.2");

void require(bool condition, const char *reason)
{
    if (!condition)
    {
        throw std::runtime_error(reason);
    }
}

void ban(PeerBlacklist &list, asio::ip::address_v4 ip)
{
    for (int i = 0; i < 5; ++i)
    {
        require(!list.blocked(ip), "Banned before threshold");
        require(list.record_failure(ip, "test") == (i == 4 ? Result::Banned : Result::None),
                "Only the threshold failure should return Banned");
    }
    require(test_access::PeerBlacklist_entries_(list).at(ip.to_uint()).rounds == 30,
            "Fifth failure did not install the initial ban");
}

void rounds_and_expiry()
{
    PeerBlacklist list("test");
    const auto start = test_access::PeerBlacklist_round_at_(list);
    const auto advance = [&](Clock::duration elapsed) { test_access::PeerBlacklist_age(list, start + elapsed); };
    advance(59s);
    for (int i = 0; i < 4; ++i)
        list.record_failure(address, "test");
    require(!list.blocked(address), "Banned before threshold");
    advance(60s);
    require(test_access::PeerBlacklist_entries_(list).empty(), "Previous round's failures leaked");
    advance(90s);
    require(!list.blocked(other), "Another IP was blocked");
    advance(119s);
    ban(list, address);
    advance(30min + 59s);
    for (int i = 0; i < 3; ++i)
        require(list.blocked(address), "Control ban ended early");
    advance(31min);
    require(!list.blocked(address), "Repeated control connections extended a fixed ban");
    ban(list, address);
    require(list.record_failure(address, "late failure") == Result::None, "Late failure reported another ban");
    advance(61min);
    require(!list.blocked(address), "Late failure renewed a ban");
    ban(list, address);
    advance(48h);
    require(!list.blocked(address), "Long idle retained a ban");
}

void loopback_exemption()
{
    PeerBlacklist list("test");
    for (const char *text : {"127.0.0.0", "127.0.0.1", "127.0.0.2", "127.1.2.3", "127.255.255.255"})
    {
        const auto ip = asio::ip::make_address_v4(text);
        for (int i = 0; i < 20; ++i)
        {
            require(list.record_failure(ip, "loopback failure") == Result::None, "Reported loopback failure");
            require(!list.blocked(ip), "Loopback address was blocked");
        }
    }
    require(test_access::PeerBlacklist_entries_(list).empty(), "Loopback source consumed capacity");
    for (const char *text : {"126.255.255.255", "128.0.0.0", "10.0.0.1", "192.168.1.1"})
    {
        const auto ip = asio::ip::make_address_v4(text);
        ban(list, ip);
        require(list.blocked(ip), "Non-loopback address was exempted");
    }
}

void renewal_and_cap()
{
    PeerBlacklist list("nodelink-tcp", PeerBlacklist::Renewal::ExtendOnReject);
    const auto start = test_access::PeerBlacklist_round_at_(list);
    ban(list, address);
    for (int i = 0; i < 1000; ++i)
        require(list.blocked(address), "Repeated access removed a ban");
    require(test_access::PeerBlacklist_entries_(list).at(address.to_uint()).rounds == 720, "Wrong ban cap");
    test_access::PeerBlacklist_age(list, start + 720min);
    require(!list.blocked(address), "Ban exceeded the 720-round cap");

    ban(list, address);
    for (int i = 1; i <= 1000; ++i)
    {
        test_access::PeerBlacklist_age(list, start + 720min + std::chrono::minutes(i));
        require(list.blocked(address), "Continuous access lost its ban");
    }
    test_access::PeerBlacklist_age(list, start + 1750min);
    require(!list.blocked(address), "Renewal failed to age after access stopped");
}

void capacity_and_isolation()
{
    PeerBlacklist first("first"), second("second");
    const auto start = test_access::PeerBlacklist_round_at_(first);
    ban(first, address);
    require(!second.blocked(address), "Listeners shared a ban");
    for (std::uint32_t i = 1; i < PeerBlacklist::capacity; ++i)
        first.record_failure(asio::ip::address_v4(i), "test");
    for (int i = 0; i < 5; ++i)
        require(first.record_failure(other, "test") == (i == 0 ? Result::Full : Result::None),
                "Only the first capacity failure in a round should return Full");
    require(first.blocked(address), "Capacity pressure evicted a ban");
    require(!first.blocked(other), "Capacity limit admitted another record");
    test_access::PeerBlacklist_age(first, start + 1min);
    ban(first, other);
    require(first.blocked(address), "Batch aging removed an active ban");
}

} // namespace

int main()
{
    try
    {
        rounds_and_expiry();
        loopback_exemption();
        renewal_and_cap();
        capacity_and_isolation();
        std::cout << "peer_blacklist_test passed\n";
        return 0;
    }
    catch (const std::exception &error)
    {
        std::cerr << error.what() << '\n';
        return 1;
    }
}
