file(WRITE "${CMAKE_CURRENT_BINARY_DIR}/VERSION" "${PROJECT_VERSION}\n")
install(FILES "${CMAKE_CURRENT_BINARY_DIR}/VERSION" DESTINATION usr/lib/relayweave/dashboard COMPONENT dashboard)
# Python sources are architecture independent; building the package does not run Python.
install(FILES dashboard.py upgrade.py deploy_shared.py proxy_client.py proxy_protocol.py history_store.py ip_location.py service_runtime.py flow_map.py
    DESTINATION usr/lib/relayweave/dashboard COMPONENT dashboard)
install(FILES templates/upgrade.html templates/upgrade.js templates/dashboard.html templates/dashboard.css templates/dashboard.js templates/flow_lanes.js
    DESTINATION usr/lib/relayweave/dashboard/templates COMPONENT dashboard)
configure_file("${PROJECT_SOURCE_DIR}/packaging/dashboard/relayweave-dashboard"
    "${PROJECT_BINARY_DIR}/packaging/dashboard/relayweave-dashboard"
    @ONLY NEWLINE_STYLE UNIX)
install(PROGRAMS "${PROJECT_BINARY_DIR}/packaging/dashboard/relayweave-dashboard"
    DESTINATION usr/bin COMPONENT dashboard)
install(FILES "${PROJECT_SOURCE_DIR}/packaging/dashboard/relayweave-dashboard.service"
    DESTINATION lib/systemd/system COMPONENT dashboard)
install(FILES "${PROJECT_SOURCE_DIR}/examples/dashboard.example.json"
    DESTINATION etc/relayweave RENAME dashboard.json COMPONENT dashboard)
install(PROGRAMS "${PROJECT_SOURCE_DIR}/scripts/provision_relayweave.sh"
    DESTINATION usr/sbin RENAME relayweave-provision-dashboard COMPONENT dashboard)
