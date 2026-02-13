cmake_minimum_required(VERSION 3.16)
project(PriceAggregator)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)

# Find required packages (must be before sanitizer flags for TSAN compatibility)
find_package(Threads REQUIRED)

# Sanitizer options for detecting bugs
option(ENABLE_ASAN "Enable Address Sanitizer" OFF)
option(ENABLE_TSAN "Enable Thread Sanitizer" OFF)
option(ENABLE_UBSAN "Enable Undefined Behavior Sanitizer" OFF)

# Warn if multiple sanitizers are enabled (ASAN and TSAN are incompatible)
if(ENABLE_ASAN AND ENABLE_TSAN)
    message(FATAL_ERROR "Cannot enable both ASAN and TSAN simultaneously")
endif()

# Apply sanitizer flags
if(ENABLE_ASAN)
    message(STATUS "Building with Address Sanitizer (ASAN)")
    set(SANITIZER_FLAGS "-fsanitize=address -fno-omit-frame-pointer -g")
    set(CMAKE_CXX_FLAGS "${CMAKE_CXX_FLAGS} ${SANITIZER_FLAGS}")
    set(CMAKE_EXE_LINKER_FLAGS "${CMAKE_EXE_LINKER_FLAGS} ${SANITIZER_FLAGS}")
endif()

if(ENABLE_TSAN)
    message(STATUS "Building with Thread Sanitizer (TSAN)")
    set(SANITIZER_FLAGS "-fsanitize=thread -fno-omit-frame-pointer -g")
    set(CMAKE_CXX_FLAGS "${CMAKE_CXX_FLAGS} ${SANITIZER_FLAGS}")
    set(CMAKE_EXE_LINKER_FLAGS "${CMAKE_EXE_LINKER_FLAGS} ${SANITIZER_FLAGS}")
    # TSAN requires position independent code
    set(CMAKE_POSITION_INDEPENDENT_CODE ON)
endif()

if(ENABLE_UBSAN)
    message(STATUS "Building with Undefined Behavior Sanitizer (UBSAN)")
    set(SANITIZER_FLAGS "-fsanitize=undefined -fno-omit-frame-pointer -g")
    set(CMAKE_CXX_FLAGS "${CMAKE_CXX_FLAGS} ${SANITIZER_FLAGS}")
    set(CMAKE_EXE_LINKER_FLAGS "${CMAKE_EXE_LINKER_FLAGS} ${SANITIZER_FLAGS}")
endif()

# Prefer system protobuf to match gRPC version
set(CMAKE_PREFIX_PATH "/usr" ${CMAKE_PREFIX_PATH})
find_package(Protobuf REQUIRED)

find_package(OpenSSL REQUIRED)
find_package(Boost REQUIRED COMPONENTS system)

# Find websocketpp (header-only library)
find_path(WEBSOCKETPP_INCLUDE_DIR 
    NAMES websocketpp/client.hpp
    PATHS /usr/include /usr/local/include
)

if(NOT WEBSOCKETPP_INCLUDE_DIR)
    message(FATAL_ERROR "websocketpp not found. Install with: apt-get install libwebsocketpp-dev")
endif()

message(STATUS "Found websocketpp: ${WEBSOCKETPP_INCLUDE_DIR}")

# Find jsoncpp and gRPC using pkg-config
find_package(PkgConfig REQUIRED)
pkg_check_modules(JSONCPP REQUIRED jsoncpp)
pkg_check_modules(GRPC REQUIRED grpc++)
pkg_check_modules(GRPCPP REQUIRED grpc++)

# Find spdlog
find_package(spdlog REQUIRED)

# Include directories - prioritize system paths
include_directories(BEFORE SYSTEM
    /usr/include
)
include_directories(
    ${CMAKE_CURRENT_SOURCE_DIR}/src
    ${CMAKE_CURRENT_BINARY_DIR}
    ${WEBSOCKETPP_INCLUDE_DIR}
    ${JSONCPP_INCLUDE_DIRS}
    ${GRPC_INCLUDE_DIRS}
    ${GRPCPP_INCLUDE_DIRS}
    ${Boost_INCLUDE_DIRS}
    ${OPENSSL_INCLUDE_DIR}
    ${Protobuf_INCLUDE_DIRS}
)

# Link directories
link_directories(
    ${GRPC_LIBRARY_DIRS}
    ${GRPCPP_LIBRARY_DIRS}
    ${JSONCPP_LIBRARY_DIRS}
)

# Generate gRPC/Protobuf files
set(PROTO_FILES ${CMAKE_CURRENT_SOURCE_DIR}/proto/aggregator.proto)
set(PROTO_SRCS ${CMAKE_CURRENT_BINARY_DIR}/aggregator.pb.cc)
set(PROTO_HDRS ${CMAKE_CURRENT_BINARY_DIR}/aggregator.pb.h)
set(GRPC_SRCS ${CMAKE_CURRENT_BINARY_DIR}/aggregator.grpc.pb.cc)
set(GRPC_HDRS ${CMAKE_CURRENT_BINARY_DIR}/aggregator.grpc.pb.h)

# Find protoc and grpc_cpp_plugin - use system versions only
set(PROTOC_EXECUTABLE "/usr/bin/protoc")
set(GRPC_CPP_PLUGIN "/usr/bin/grpc_cpp_plugin")

if(NOT EXISTS ${PROTOC_EXECUTABLE})
    message(FATAL_ERROR "System protoc not found at ${PROTOC_EXECUTABLE}")
endif()

if(NOT EXISTS ${GRPC_CPP_PLUGIN})
    message(FATAL_ERROR "grpc_cpp_plugin not found at ${GRPC_CPP_PLUGIN}")
endif()

message(STATUS "Using protoc: ${PROTOC_EXECUTABLE}")
message(STATUS "Using grpc_cpp_plugin: ${GRPC_CPP_PLUGIN}")

add_custom_command(
    OUTPUT ${PROTO_SRCS} ${PROTO_HDRS} ${GRPC_SRCS} ${GRPC_HDRS}
    COMMAND ${PROTOC_EXECUTABLE}
    ARGS --grpc_out=${CMAKE_CURRENT_BINARY_DIR}
         --cpp_out=${CMAKE_CURRENT_BINARY_DIR}
         -I${CMAKE_CURRENT_SOURCE_DIR}/proto
         --plugin=protoc-gen-grpc=${GRPC_CPP_PLUGIN}
         ${PROTO_FILES}
    DEPENDS ${PROTO_FILES}
    COMMENT "Generating protobuf and gRPC files"
)

# Common library
add_library(common
    src/common/OrderBook.cpp
    src/common/ExchangeConnector.cpp
    src/common/SPSCQueueCluster.cpp
    src/common/Config.cpp
    src/common/Logger.cpp
)
target_link_libraries(common
    Threads::Threads
    spdlog::spdlog
)

# Aggregator service (SPSC Queue Cluster Architecture)
add_executable(aggregator
    src/aggregator/main.cpp
    src/aggregator/AggregatorService.cpp
    src/aggregator/OrderBookAggregatorThread.cpp
    src/aggregator/BinanceConnector.cpp
    src/aggregator/CoinbaseConnector.cpp
    src/aggregator/KrakenConnector.cpp
    src/aggregator/MockConnector.cpp
    ${PROTO_SRCS}
    ${GRPC_SRCS}
)

target_link_libraries(aggregator
    common
    ${GRPC_LIBRARIES}
    ${GRPCPP_LIBRARIES}
    ${Protobuf_LIBRARIES}
    ${JSONCPP_LIBRARIES}
    ${Boost_LIBRARIES}
    ${OPENSSL_LIBRARIES}
    Threads::Threads
)

# Client application
add_executable(client
    src/client/main.cpp
    ${PROTO_SRCS}
    ${GRPC_SRCS}
)

target_link_libraries(client
    common
    ${GRPC_LIBRARIES}
    ${GRPCPP_LIBRARIES}
    ${Protobuf_LIBRARIES}
    Threads::Threads
)

# Benchmark application
add_executable(benchmark
    src/benchmark/benchmark_spsc.cpp
    src/aggregator/OrderBookAggregatorThread.cpp
    ${PROTO_SRCS}
    ${GRPC_SRCS}
)

target_link_libraries(benchmark
    common
    ${GRPC_LIBRARIES}
    ${GRPCPP_LIBRARIES}
    ${Protobuf_LIBRARIES}
    Threads::Threads
)

# Google Test for unit tests
find_package(GTest QUIET)

if(GTEST_FOUND)
    enable_testing()
    include_directories(${GTEST_INCLUDE_DIRS})
    
    # Unit tests
    add_executable(run_tests
        tests/unit/test_spsc_queue.cpp
        tests/unit/test_order_book.cpp
        tests/unit/test_volume_bands.cpp
        tests/unit/test_price_bands.cpp
        tests/unit/test_spsc_cluster.cpp
        tests/unit/test_config.cpp
    )
    
    target_link_libraries(run_tests
        common
        ${GTEST_LIBRARIES}
        ${GTEST_MAIN_LIBRARIES}
        Threads::Threads
        pthread
    )
    
    add_test(NAME UnitTests COMMAND run_tests)
    
    message(STATUS "Google Test found - unit tests enabled")
else()
    message(STATUS "Google Test not found - unit tests disabled. Install with: apt-get install libgtest-dev")
endif()

# Install targets
install(TARGETS aggregator client benchmark
    RUNTIME DESTINATION bin
)
