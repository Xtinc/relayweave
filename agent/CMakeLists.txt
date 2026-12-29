add_library(relayweave_agent_lib
    src/agent_routing.cpp
    src/relay_agent.cpp
    src/agent_control.cpp
    src/node_connection.cpp
    src/forwarder.cpp
    src/agent_session.cpp
    src/stream_session.cpp
    src/datagram_session.cpp
    src/stream_forwarder.cpp
    src/datagram_forwarder.cpp
)
target_link_libraries(relayweave_agent_lib PUBLIC relayweave_protocol relayweave_routing_lib)
target_include_directories(relayweave_agent_lib PUBLIC inc)

add_executable(relayweave_agent src/main.cpp)
target_link_libraries(relayweave_agent PRIVATE relayweave_agent_lib)
target_include_directories(relayweave_agent PRIVATE "${PROJECT_BINARY_DIR}/generated")
if(BUILD_BENCHMARKS)
    target_compile_definitions(relayweave_agent PRIVATE RELAYWEAVE_BENCHMARKS)
    target_include_directories(relayweave_agent PRIVATE "${PROJECT_SOURCE_DIR}/benchmark")
endif()
set_target_properties(relayweave_agent PROPERTIES OUTPUT_NAME relayweave-agent)

if(NOT WIN32)
    install(TARGETS relayweave_agent
        RUNTIME DESTINATION usr/bin
        COMPONENT agent
    )
    install(FILES "${PROJECT_SOURCE_DIR}/packaging/agent/relayweave-agent.service"
        DESTINATION lib/systemd/system
        COMPONENT agent
    )
    install(FILES "${PROJECT_SOURCE_DIR}/examples/agent.example.json"
        DESTINATION etc/relayweave
        RENAME agent.json
        COMPONENT agent
    )
    install(FILES
        "${PROJECT_SOURCE_DIR}/examples/agent.consumer.example.json"
        "${PROJECT_SOURCE_DIR}/examples/agent.producer.example.json"
        "${PROJECT_SOURCE_DIR}/examples/agent.dashboard.example.json"
        "${PROJECT_SOURCE_DIR}/examples/revoked.example.json"
        DESTINATION usr/share/relayweave-agent
        COMPONENT agent
    )
    install(DIRECTORY DESTINATION etc/relayweave/certs COMPONENT agent)
    install(PROGRAMS "${PROJECT_SOURCE_DIR}/scripts/provision_relayweave.sh"
        DESTINATION usr/sbin
        RENAME relayweave-provision-agent
        COMPONENT agent
    )
endif()
