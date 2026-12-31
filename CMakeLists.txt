cmake_minimum_required(VERSION 3.22)
project(relayweave VERSION 1.1.1 LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

option(GCC_LOW_MEMORY "Trade GCC compile time for lower memory usage" ON)
option(BUILD_BENCHMARKS "Build manual performance benchmarks" OFF)
if(CMAKE_CXX_COMPILER_ID STREQUAL "GNU" AND GCC_LOW_MEMORY)
    add_compile_options(--param=ggc-min-expand=20 --param=ggc-min-heapsize=65535)
endif()

set(CMAKE_INSTALL_DEFAULT_DIRECTORY_PERMISSIONS
    OWNER_READ OWNER_WRITE OWNER_EXECUTE
    GROUP_READ GROUP_EXECUTE
    WORLD_READ WORLD_EXECUTE
)

configure_file(
    cmake/relayweave_version.h.in
    "${PROJECT_BINARY_DIR}/generated/relayweave_version.h"
    @ONLY
)

if(CMAKE_SYSTEM_NAME STREQUAL "Linux" AND CMAKE_CXX_COMPILER_ID STREQUAL "GNU")
    add_link_options(-static-libstdc++ -static-libgcc)
endif()

find_package(Threads REQUIRED)
option(OPENSSL_USE_STATIC_LIBS "Build vendored OpenSSL statically; OFF uses system shared libraries" ON)
include(cmake/OpenSSL.cmake)
relayweave_setup_openssl()

include(FetchContent)
if(EXISTS "${CMAKE_CURRENT_SOURCE_DIR}/vendor/asio-1.38.2/include/asio.hpp")
    message(STATUS "Using vendored Asio 1.38.2")
    FetchContent_Declare(asio SOURCE_DIR "${CMAKE_CURRENT_SOURCE_DIR}/vendor/asio-1.38.2")
else()
    FetchContent_Declare(asio
        URL https://github.com/chriskohlhoff/asio/archive/refs/tags/asio-1-38-2.tar.gz
        URL_HASH SHA256=9f2648fa483e58a6bf848d970ee0ea650ca19ed7769dfa520ed4f7b8d27af1db
    )
endif()

if(EXISTS "${CMAKE_CURRENT_SOURCE_DIR}/vendor/json-3.12.0/CMakeLists.txt" AND
   EXISTS "${CMAKE_CURRENT_SOURCE_DIR}/vendor/json-3.12.0/include/nlohmann/json.hpp")
    message(STATUS "Using vendored nlohmann_json 3.12.0")
    FetchContent_Declare(nlohmann_json SOURCE_DIR "${CMAKE_CURRENT_SOURCE_DIR}/vendor/json-3.12.0")
else()
    FetchContent_Declare(nlohmann_json
        URL https://github.com/nlohmann/json/archive/refs/tags/v3.12.0.tar.gz
        URL_HASH SHA256=4b92eb0c06d10683f7447ce9406cb97cd4b453be18d7279320f7b2f025c10187
    )
endif()
set(JSON_BuildTests OFF CACHE INTERNAL "")
FetchContent_MakeAvailable(asio nlohmann_json)

add_library(asio INTERFACE)
target_include_directories(asio INTERFACE "${asio_SOURCE_DIR}/include")
target_compile_definitions(asio INTERFACE $<$<CXX_COMPILER_ID:MSVC>:_WIN32_WINNT=0x0601>)
target_link_libraries(asio INTERFACE Threads::Threads)

option(ENABLE_IO_URING "Use Asio's io_uring backend on Linux" OFF)

# Keep epoll as the default because io_uring can cause high iowait on some VMs.
if(ENABLE_IO_URING)
    if(NOT CMAKE_SYSTEM_NAME STREQUAL "Linux")
        message(FATAL_ERROR "ENABLE_IO_URING is only supported on Linux")
    endif()
    if(CMAKE_SYSTEM_VERSION VERSION_LESS "5.10.0")
        message(FATAL_ERROR
            "ENABLE_IO_URING requires Linux 5.10 or newer (found ${CMAKE_SYSTEM_VERSION})")
    endif()

    find_package(PkgConfig REQUIRED)
    pkg_check_modules(LIBURING REQUIRED IMPORTED_TARGET liburing)

    target_compile_definitions(asio INTERFACE
        ASIO_HAS_IO_URING
        ASIO_DISABLE_EPOLL
    )
    target_link_libraries(asio INTERFACE PkgConfig::LIBURING)
    message(STATUS
        "Asio backend: io_uring (Linux ${CMAKE_SYSTEM_VERSION}, liburing ${LIBURING_VERSION})")
elseif(CMAKE_SYSTEM_NAME STREQUAL "Linux")
    message(STATUS "Asio backend: epoll (ENABLE_IO_URING=OFF)")
endif()

add_subdirectory(protocol)
add_subdirectory(route)
add_subdirectory(node)
add_subdirectory(agent)
add_subdirectory(proxy)
if(NOT WIN32)
    add_subdirectory(dashboard)
    add_subdirectory(deploy)
endif()

set(pch_headers <asio.hpp> <asio/ssl.hpp> <nlohmann/json.hpp>)
set(pch_libs relayweave_node_lib relayweave_agent_lib relayweave_proxy_lib)
target_precompile_headers(relayweave_protocol PRIVATE ${pch_headers})
if(BUILD_SHARED_LIBS)
    # Each shared library has its own export definitions.
    foreach(target IN LISTS pch_libs)
        target_precompile_headers(${target} PRIVATE ${pch_headers})
    endforeach()
else()
    foreach(target IN ITEMS ${pch_libs} relayweave_routing_lib relayweave_node relayweave_agent relayweave_proxy)
        target_precompile_headers(${target} REUSE_FROM relayweave_protocol)
    endforeach()
endif()

include(CTest)
if(BUILD_TESTING)
    add_subdirectory(test)
endif()

if(BUILD_BENCHMARKS)
    add_subdirectory(benchmark)
endif()

if(WIN32 OR CMAKE_SYSTEM_NAME STREQUAL "Linux")
    include(cmake/Packaging.cmake)
endif()
