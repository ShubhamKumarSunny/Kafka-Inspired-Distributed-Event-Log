# Kafka-inspired distributed event log (C++17, gRPC).
#
#   cmake -S . -B build -DCMAKE_PREFIX_PATH=$HOME/opt/grpc -DCMAKE_BUILD_TYPE=Release
#   cmake --build build -j 8
#   ctest --test-dir build --output-on-failure
cmake_minimum_required(VERSION 3.16)
project(elog LANGUAGES C CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
if(NOT CMAKE_BUILD_TYPE)
  set(CMAKE_BUILD_TYPE Release)
endif()
option(ELOG_BUILD_TESTS "Build unit tests (downloads GoogleTest)" ON)

find_package(Threads REQUIRED)

# gRPC: prefer the CMake package (source build, Homebrew); fall back to
# pkg-config (Debian/Ubuntu libgrpc++-dev).
find_package(Protobuf CONFIG QUIET)
find_package(gRPC CONFIG QUIET)
if(gRPC_FOUND)
  set(ELOG_GRPC_LIBS gRPC::grpc++ protobuf::libprotobuf)
  set(ELOG_PROTOC $<TARGET_FILE:protobuf::protoc>)
  set(ELOG_GRPC_PLUGIN $<TARGET_FILE:gRPC::grpc_cpp_plugin>)
else()
  find_package(PkgConfig REQUIRED)
  pkg_check_modules(GRPCPP REQUIRED IMPORTED_TARGET grpc++ protobuf)
  find_program(ELOG_PROTOC protoc REQUIRED)
  find_program(ELOG_GRPC_PLUGIN grpc_cpp_plugin REQUIRED)
  set(ELOG_GRPC_LIBS PkgConfig::GRPCPP)
endif()

# ---------------------------------------------------------------- protocol
set(PROTO ${CMAKE_CURRENT_SOURCE_DIR}/proto/elog.proto)
set(GEN ${CMAKE_CURRENT_BINARY_DIR}/gen)
file(MAKE_DIRECTORY ${GEN})
add_custom_command(
  OUTPUT ${GEN}/elog.pb.cc ${GEN}/elog.pb.h ${GEN}/elog.grpc.pb.cc ${GEN}/elog.grpc.pb.h
  COMMAND ${ELOG_PROTOC} --cpp_out ${GEN} --grpc_out ${GEN}
          --plugin=protoc-gen-grpc=${ELOG_GRPC_PLUGIN}
          -I ${CMAKE_CURRENT_SOURCE_DIR}/proto ${PROTO}
  DEPENDS ${PROTO}
  COMMENT "protoc elog.proto")

add_library(elog_proto STATIC ${GEN}/elog.pb.cc ${GEN}/elog.grpc.pb.cc)
target_include_directories(elog_proto PUBLIC ${GEN})
target_link_libraries(elog_proto PUBLIC ${ELOG_GRPC_LIBS} Threads::Threads)

# ---------------------------------------------------------------- core library
add_library(elog_core STATIC
  src/common/util.cc
  src/common/crc32.cc
  src/common/fileutil.cc
  src/common/grpc_util.cc
  src/storage/record.cc
  src/storage/epoch_cache.cc
  src/storage/log.cc
  src/storage/producer_state.cc
  src/raft/raft_storage.cc
  src/raft/raft.cc
  src/controller/state.cc
  src/controller/controller.cc
  src/broker/partition.cc
  src/broker/broker.cc
  src/client/metadata.cc
  src/client/producer.cc
  src/client/consumer.cc)
target_include_directories(elog_core PUBLIC ${CMAKE_CURRENT_SOURCE_DIR}/src)
target_link_libraries(elog_core PUBLIC elog_proto)
target_compile_options(elog_core PRIVATE -Wall -Wextra -Wno-unused-parameter)

function(elog_binary name src)
  add_executable(${name} ${src})
  target_link_libraries(${name} PRIVATE elog_core)
  target_compile_options(${name} PRIVATE -Wall -Wextra -Wno-unused-parameter)
endfunction()

elog_binary(elog-controller src/controller/main.cc)
elog_binary(elog-broker src/broker/main.cc)
elog_binary(elog-admin src/tools/admin.cc)
elog_binary(elog-producer src/tools/producer_tool.cc)
elog_binary(elog-consumer src/tools/consumer_tool.cc)

# ---------------------------------------------------------------- harness
# Cluster launcher, fault-injection demos, correctness checker, benchmarks.
add_library(elog_harness STATIC
  src/harness/json.cc
  src/harness/proc.cc
  src/harness/cluster.cc
  src/harness/check.cc
  src/harness/analysis.cc
  src/harness/plot.cc)
target_link_libraries(elog_harness PUBLIC elog_core)
target_compile_options(elog_harness PRIVATE -Wall -Wextra -Wno-unused-parameter)

function(elog_harness_binary name src)
  add_executable(${name} ${src})
  target_link_libraries(${name} PRIVATE elog_harness)
  target_compile_options(${name} PRIVATE -Wall -Wextra -Wno-unused-parameter)
endfunction()

elog_harness_binary(elog-cluster src/harness/cluster_main.cc)
elog_harness_binary(elog-check src/harness/check_main.cc)
elog_harness_binary(elog-demo src/harness/demo_main.cc)
elog_harness_binary(elog-bench src/harness/bench_main.cc)

# ---------------------------------------------------------------- tests
if(ELOG_BUILD_TESTS)
  include(FetchContent)
  FetchContent_Declare(googletest
    URL https://github.com/google/googletest/archive/refs/tags/v1.15.2.tar.gz
    DOWNLOAD_EXTRACT_TIMESTAMP TRUE)
  set(INSTALL_GTEST OFF CACHE BOOL "" FORCE)
  set(BUILD_GMOCK OFF CACHE BOOL "" FORCE)
  FetchContent_MakeAvailable(googletest)
  enable_testing()
  add_executable(elog_tests
    tests/storage_test.cc
    tests/state_test.cc
    tests/raft_test.cc
    tests/cluster_test.cc)
  target_link_libraries(elog_tests PRIVATE elog_core GTest::gtest_main)
  include(GoogleTest)
  gtest_discover_tests(elog_tests DISCOVERY_TIMEOUT 30)
endif()
