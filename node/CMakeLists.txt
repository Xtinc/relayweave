add_library(relayweave_node_lib
    src/node_common.cpp
    src/pipeline_mgr.cpp
    src/datagram_mgr.cpp
    src/registry_mgr.cpp
    src/node_session.cpp
    src/node_config.cpp
    src/node_control.cpp
    src/relay_node.cpp
    src/cluster_mgr.cpp
    src/topology.cpp
    src/nodelink_mgr.cpp
)
target_link_libraries(relayweave_node_lib PUBLIC
    relayweave_protocol
    relayweave_routing_lib
)
target_include_directories(relayweave_node_lib PUBLIC inc)

add_executable(relayweave_node src/main.cpp)
target_link_libraries(relayweave_node PRIVATE relayweave_node_lib)
target_include_directories(relayweave_node PRIVATE "${PROJECT_BINARY_DIR}/generated")
set_target_properties(relayweave_node PROPERTIES OUTPUT_NAME relayweave-node)

if(NOT WIN32)
    install(TARGETS relayweave_node
        RUNTIME DESTINATION usr/bin
        COMPONENT node
    )
    install(FILES "${PROJECT_SOURCE_DIR}/packaging/node/relayweave-node.service"
        DESTINATION lib/systemd/system
        COMPONENT node
    )
    install(FILES "${PROJECT_SOURCE_DIR}/examples/node.example.json"
        DESTINATION etc/relayweave
        RENAME node.json
        COMPONENT node
    )
    install(FILES
        "${PROJECT_SOURCE_DIR}/examples/node.minimal.example.json"
        "${PROJECT_SOURCE_DIR}/examples/node.slave.example.json"
        "${PROJECT_SOURCE_DIR}/examples/revoked.example.json"
        DESTINATION usr/share/relayweave-node
        COMPONENT node
    )
    install(DIRECTORY DESTINATION etc/relayweave/certs COMPONENT node)
    install(PROGRAMS "${PROJECT_SOURCE_DIR}/scripts/provision_relayweave.sh"
        DESTINATION usr/sbin
        RENAME relayweave-provision-node
        COMPONENT node
    )
endif()
