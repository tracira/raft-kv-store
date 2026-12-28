#!/usr/bin/env bash
# Runs inside the image, on a copy of the repo: the sources on the host are not modified.
set -euo pipefail
cd /src
# Same build as the benchmark (release, debug logging off), plus the web node.
cat >> example/raftCoreExample/CMakeLists.txt <<'CMAKE'

add_executable(web_node ${PROJECT_SOURCE_DIR}/web/node.cpp)
target_link_libraries(web_node skip_list_on_raft rpc_lib protobuf muduo_net muduo_base pthread)
CMAKE
bash bench/build.sh
cmake --build build --target web_node -j"$(nproc)"
