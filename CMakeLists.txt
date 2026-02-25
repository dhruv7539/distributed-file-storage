cmake_minimum_required(VERSION 3.16)
project(distributed_fs VERSION 1.0.0 LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_EXPORT_COMPILE_COMMANDS ON)

# ──────────────────────────────────────────────
# Find system-installed dependencies
# ──────────────────────────────────────────────
list(APPEND CMAKE_PREFIX_PATH "/opt/homebrew")

find_package(Protobuf CONFIG REQUIRED)
find_package(gRPC CONFIG REQUIRED)
find_package(spdlog REQUIRED)
find_package(nlohmann_json REQUIRED)

# Locate protoc and grpc_cpp_plugin executables
find_program(_PROTOBUF_PROTOC protoc REQUIRED)
find_program(_GRPC_CPP_PLUGIN_EXECUTABLE grpc_cpp_plugin REQUIRED)

message(STATUS "Using protoc: ${_PROTOBUF_PROTOC}")
message(STATUS "Using grpc_cpp_plugin: ${_GRPC_CPP_PLUGIN_EXECUTABLE}")

# ──────────────────────────────────────────────
# Proto generation
# ──────────────────────────────────────────────
set(PROTO_SRC_DIR "${CMAKE_SOURCE_DIR}/proto")
set(PROTO_GEN_DIR "${CMAKE_BINARY_DIR}/generated")
file(MAKE_DIRECTORY ${PROTO_GEN_DIR})

function(generate_proto PROTO_NAME)
    set(PROTO_FILE "${PROTO_SRC_DIR}/${PROTO_NAME}.proto")
    set(PB_CC  "${PROTO_GEN_DIR}/${PROTO_NAME}.pb.cc")
    set(PB_H   "${PROTO_GEN_DIR}/${PROTO_NAME}.pb.h")
    set(GRPC_CC "${PROTO_GEN_DIR}/${PROTO_NAME}.grpc.pb.cc")
    set(GRPC_H  "${PROTO_GEN_DIR}/${PROTO_NAME}.grpc.pb.h")

    add_custom_command(
        OUTPUT "${PB_CC}" "${PB_H}" "${GRPC_CC}" "${GRPC_H}"
        COMMAND ${_PROTOBUF_PROTOC}
            --grpc_out "${PROTO_GEN_DIR}"
            --cpp_out  "${PROTO_GEN_DIR}"
            -I "${PROTO_SRC_DIR}"
            --plugin=protoc-gen-grpc="${_GRPC_CPP_PLUGIN_EXECUTABLE}"
            "${PROTO_FILE}"
        DEPENDS "${PROTO_FILE}"
        COMMENT "Generating gRPC/protobuf sources for ${PROTO_NAME}"
    )

    add_library(${PROTO_NAME}_proto
        ${PB_CC}
        ${GRPC_CC}
    )
    target_include_directories(${PROTO_NAME}_proto PUBLIC ${PROTO_GEN_DIR})
    target_link_libraries(${PROTO_NAME}_proto PUBLIC
        gRPC::grpc++
        gRPC::grpc++_reflection
        protobuf::libprotobuf
    )
endfunction()

generate_proto(common)
generate_proto(raft)
generate_proto(master)
generate_proto(chunk)

# ──────────────────────────────────────────────
# Common library
# ──────────────────────────────────────────────
add_library(dfs_common
    src/common/config.cpp
    src/common/utils.cpp
    src/common/thread_pool.cpp
)
target_include_directories(dfs_common PUBLIC
    ${CMAKE_SOURCE_DIR}/include
    ${PROTO_GEN_DIR}
)
target_link_libraries(dfs_common PUBLIC
    common_proto
    spdlog::spdlog
    nlohmann_json::nlohmann_json
)

# ──────────────────────────────────────────────
# Raft library
# ──────────────────────────────────────────────
add_library(raft_lib
    src/raft/raft_node.cpp
    src/raft/raft_log.cpp
    src/raft/raft_service.cpp
    src/raft/state_machine.cpp
)
target_include_directories(raft_lib PUBLIC
    ${CMAKE_SOURCE_DIR}/include
    ${PROTO_GEN_DIR}
)
target_link_libraries(raft_lib PUBLIC
    raft_proto
    common_proto
    dfs_common
    gRPC::grpc++
    spdlog::spdlog
)

# ──────────────────────────────────────────────
# Master server
# ──────────────────────────────────────────────
add_library(master_lib
    src/master/metadata_manager.cpp
    src/master/chunk_manager.cpp
    src/master/master_service.cpp
    src/master/master_server.cpp
)
target_include_directories(master_lib PUBLIC
    ${CMAKE_SOURCE_DIR}/include
    ${PROTO_GEN_DIR}
)
target_link_libraries(master_lib PUBLIC
    master_proto
    chunk_proto
    raft_lib
    dfs_common
    gRPC::grpc++
    spdlog::spdlog
)

add_executable(master_server src/master/main.cpp)
target_link_libraries(master_server PRIVATE master_lib)

# ──────────────────────────────────────────────
# Chunk server
# ──────────────────────────────────────────────
add_library(chunk_lib
    src/chunk/chunk_store.cpp
    src/chunk/chunk_service.cpp
    src/chunk/chunk_server.cpp
)
target_include_directories(chunk_lib PUBLIC
    ${CMAKE_SOURCE_DIR}/include
    ${PROTO_GEN_DIR}
)
target_link_libraries(chunk_lib PUBLIC
    chunk_proto
    master_proto
    dfs_common
    gRPC::grpc++
    spdlog::spdlog
)

add_executable(chunk_server src/chunk/main.cpp)
target_link_libraries(chunk_server PRIVATE chunk_lib)

# ──────────────────────────────────────────────
# Client library + CLI
# ──────────────────────────────────────────────
add_library(client_lib
    src/client/dfs_client.cpp
)
target_include_directories(client_lib PUBLIC
    ${CMAKE_SOURCE_DIR}/include
    ${PROTO_GEN_DIR}
)
target_link_libraries(client_lib PUBLIC
    master_proto
    chunk_proto
    dfs_common
    gRPC::grpc++
    spdlog::spdlog
)

add_executable(dfs_cli src/client/cli.cpp)
target_link_libraries(dfs_cli PRIVATE client_lib)

# ──────────────────────────────────────────────
# Benchmark tool
# ──────────────────────────────────────────────
add_executable(dfs_benchmark src/benchmark/benchmark.cpp)
target_link_libraries(dfs_benchmark PRIVATE client_lib)
