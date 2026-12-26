#pragma once

#include "agent_config.h"
#include "tls_credentials.h"
#include "tls_test_config.h"

inline AgentConfig make_test_agent_config(std::uint16_t control_port)
{
    using namespace std::chrono_literals;
    AgentConfig config;
    config.business_ca_file = test_tls::client_ca;
    config.host = "127.0.0.1";
    config.port = control_port;
    config.connect_timeout = 1s;
    config.reconnect_initial_delay = 50ms;
    config.reconnect_max_delay = 200ms;
    config.channel = test_tls::fast;
    return config;
}
