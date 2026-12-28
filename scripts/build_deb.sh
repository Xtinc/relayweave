#!/usr/bin/env bash
set -euo pipefail

script_dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd -P)
source_dir=$(cd -- "$script_dir/.." && pwd -P)
build_dir=${1:-"$source_dir/build-package"}
release_arg=-URELAYWEAVE_PACKAGE_RELEASE
if [[ -n ${RELAYWEAVE_PACKAGE_RELEASE:-} ]]; then
    release_arg="-DRELAYWEAVE_PACKAGE_RELEASE=$RELAYWEAVE_PACKAGE_RELEASE"
fi
build_jobs=${RELAYWEAVE_BUILD_JOBS:-1}

if [[ ! "$build_jobs" =~ ^[1-9][0-9]*$ ]]; then
    echo "RELAYWEAVE_BUILD_JOBS must be a positive integer" >&2
    exit 2
fi

cmake -S "$source_dir" -B "$build_dir" \
    -DCMAKE_BUILD_TYPE=Release \
    -DCMAKE_CXX_FLAGS="--param=ggc-min-expand=20 --param=ggc-min-heapsize=65536" \
    -DBUILD_TESTING=OFF \
    -DBUILD_SHARED_LIBS=OFF \
    -DOPENSSL_USE_STATIC_LIBS=ON \
    -DENABLE_IO_URING=OFF \
    "$release_arg"
cmake --build "$build_dir" --parallel "$build_jobs"
cpack --config "$build_dir/CPackConfig.cmake" -G DEB

echo "Packages written to $build_dir/packages"
