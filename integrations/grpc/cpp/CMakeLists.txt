cmake_minimum_required(VERSION 3.20)

project(grpc_dpumesh VERSION 0.3.0 LANGUAGES C CXX)

include(CTest)

set(DPUMESH_GRPC_REQUIRED_VERSION "1.80.0")
set(DPUMESH_GRPC_SOURCE_DIR "" CACHE PATH
    "Path to an exact gRPC v1.80.0 source checkout")
set(DPUMESH_ROOT "${CMAKE_CURRENT_LIST_DIR}/../../.." CACHE PATH
    "Path to the DPUmesh source tree")
option(DPUMESH_GRPC_ENABLE_SANITIZERS
       "Enable AddressSanitizer and UndefinedBehaviorSanitizer for the full build"
       OFF)
option(DPUMESH_GRPC_ENABLE_TSAN
       "Enable ThreadSanitizer for the full build"
       OFF)
option(DPUMESH_GRPC_BUILD_EXAMPLES "Build the hello gRPC example" ON)

# libdpumesh_stream.so links the reactor and abseil statically.
set(CMAKE_POSITION_INDEPENDENT_CODE ON)

# Directory-wide, so a gRPC built from DPUMESH_GRPC_SOURCE_DIR is instrumented
# too; a prebuilt one is not.
if(DPUMESH_GRPC_ENABLE_SANITIZERS)
  add_compile_options(-fsanitize=address,undefined -fno-omit-frame-pointer)
  add_link_options(-fsanitize=address,undefined)
elseif(DPUMESH_GRPC_ENABLE_TSAN)
  add_compile_options(-fsanitize=thread -fno-omit-frame-pointer)
  add_link_options(-fsanitize=thread)
endif()

if(DPUMESH_GRPC_SOURCE_DIR)
  if(NOT EXISTS "${DPUMESH_GRPC_SOURCE_DIR}/include/grpc/event_engine/event_engine.h")
    message(FATAL_ERROR
      "DPUMESH_GRPC_SOURCE_DIR does not contain the EventEngine headers")
  endif()

  file(STRINGS "${DPUMESH_GRPC_SOURCE_DIR}/CMakeLists.txt"
       _grpc_version_line REGEX "^set\\(PACKAGE_VERSION[ \\t]+\"[^\"]+\"\\)")
  string(REGEX REPLACE ".*\"([^\"]+)\".*" "\\1"
         _grpc_source_version "${_grpc_version_line}")
  if(NOT _grpc_source_version VERSION_EQUAL DPUMESH_GRPC_REQUIRED_VERSION)
    message(FATAL_ERROR
      "gRPC ${DPUMESH_GRPC_REQUIRED_VERSION} is required; source is ${_grpc_source_version}")
  endif()

  set(gRPC_BUILD_TESTS OFF CACHE BOOL "" FORCE)
  if(DPUMESH_GRPC_BUILD_EXAMPLES)
    set(gRPC_BUILD_CODEGEN ON CACHE BOOL "" FORCE)
    set(gRPC_BUILD_GRPC_CPP_PLUGIN ON CACHE BOOL "" FORCE)
    set(gRPC_BUILD_GRPC_CSHARP_PLUGIN OFF CACHE BOOL "" FORCE)
    set(gRPC_BUILD_GRPC_NODE_PLUGIN OFF CACHE BOOL "" FORCE)
    set(gRPC_BUILD_GRPC_OBJECTIVE_C_PLUGIN OFF CACHE BOOL "" FORCE)
    set(gRPC_BUILD_GRPC_PHP_PLUGIN OFF CACHE BOOL "" FORCE)
    set(gRPC_BUILD_GRPC_PYTHON_PLUGIN OFF CACHE BOOL "" FORCE)
    set(gRPC_BUILD_GRPC_RUBY_PLUGIN OFF CACHE BOOL "" FORCE)
  else()
    set(gRPC_BUILD_CODEGEN OFF CACHE BOOL "" FORCE)
  endif()
  set(gRPC_INSTALL OFF CACHE BOOL "" FORCE)
  set(gRPC_SSL_PROVIDER package CACHE STRING "" FORCE)
  set(gRPC_ZLIB_PROVIDER package CACHE STRING "" FORCE)
  set(gRPC_ABSL_PROVIDER module CACHE STRING "" FORCE)
  set(gRPC_CARES_PROVIDER module CACHE STRING "" FORCE)
  set(gRPC_PROTOBUF_PROVIDER module CACHE STRING "" FORCE)
  set(gRPC_RE2_PROVIDER module CACHE STRING "" FORCE)
  set(protobuf_INSTALL OFF CACHE BOOL "" FORCE)
  set(protobuf_BUILD_TESTS OFF CACHE BOOL "" FORCE)
  set(utf8_range_ENABLE_INSTALL OFF CACHE BOOL "" FORCE)
  set(utf8_range_ENABLE_TESTS OFF CACHE BOOL "" FORCE)
  set(RE2_BUILD_TESTING OFF CACHE BOOL "" FORCE)
  add_subdirectory("${DPUMESH_GRPC_SOURCE_DIR}"
                   "${CMAKE_CURRENT_BINARY_DIR}/third_party/grpc"
                   EXCLUDE_FROM_ALL)
  if(NOT TARGET gRPC::grpc++)
    add_library(gRPC::grpc++ ALIAS grpc++)
  endif()
else()
  find_package(gRPC ${DPUMESH_GRPC_REQUIRED_VERSION} EXACT CONFIG REQUIRED)
endif()

find_package(Threads REQUIRED)

set(DPUMESH_INCLUDE_DIR "${DPUMESH_ROOT}/include")
find_library(DPUMESH_LIBRARY NAMES dpumesh
  HINTS "${DPUMESH_ROOT}/build/lib" NO_DEFAULT_PATH)

# What every target below compiles with.
function(dpumesh_target name)
  target_compile_features(${name} PUBLIC cxx_std_17)
  target_compile_options(${name} PRIVATE -Wall -Wextra)
  target_include_directories(${name} PRIVATE
    "${CMAKE_CURRENT_LIST_DIR}/src"
    "${CMAKE_CURRENT_LIST_DIR}/include"
    "${CMAKE_CURRENT_LIST_DIR}/testing"
    "${DPUMESH_INCLUDE_DIR}")
endfunction()

# A shared library that exports only the stream C ABI
# (include/dpumesh_stream.h); the reactor and abseil stay private to it.
function(dpumesh_stream_library name)
  add_library(${name} SHARED src/dmesh_stream.cc ${ARGN})
  dpumesh_target(${name})
  target_include_directories(${name} INTERFACE
    "${CMAKE_CURRENT_LIST_DIR}/include")
  target_link_libraries(${name} PRIVATE dpumesh_reactor_core)
  target_link_options(${name} PRIVATE
    "-Wl,--version-script=${CMAKE_CURRENT_LIST_DIR}/src/dpumesh_stream.map"
    "-Wl,--exclude-libs,ALL" "-Wl,--no-undefined")
  set_target_properties(${name} PROPERTIES
    LINK_DEPENDS "${CMAKE_CURRENT_LIST_DIR}/src/dpumesh_stream.map")
endfunction()

# The reactor and runtime need no gRPC: the gRPC endpoint and the stream C ABI
# are two sinks over them.
add_library(dpumesh_reactor_core STATIC
  src/dmesh_reactor.cc
  src/dmesh_runtime.cc
  src/spare_flows.cc
  src/thread_executor.cc)
dpumesh_target(dpumesh_reactor_core)
target_link_libraries(dpumesh_reactor_core PUBLIC
  absl::status absl::statusor absl::strings absl::any_invocable
  absl::function_ref absl::span Threads::Threads)

add_library(grpc_dpumesh_reactor STATIC
  src/dmesh_endpoint.cc
  src/dmesh_grpc_runtime.cc)
dpumesh_target(grpc_dpumesh_reactor)
target_link_libraries(grpc_dpumesh_reactor PUBLIC
  dpumesh_reactor_core gRPC::grpc++)

# The stream C ABI over an in-process loopback, for the adapters' tests.
dpumesh_stream_library(dpumesh_stream_loopback
  testing/loopback_dmesh_ops.cc testing/memory_dmesh_ops.cc)

if(DPUMESH_LIBRARY)
  add_library(dpumesh_native UNKNOWN IMPORTED)
  set_target_properties(dpumesh_native PROPERTIES
    IMPORTED_LOCATION "${DPUMESH_LIBRARY}"
    INTERFACE_INCLUDE_DIRECTORIES "${DPUMESH_INCLUDE_DIR}")

  # The stream C ABI over libdpumesh, for the language adapters.
  dpumesh_stream_library(dpumesh_stream
    src/dmesh_stream_open.cc src/dmesh_api_ops.cc)
  target_link_libraries(dpumesh_stream PRIVATE dpumesh_native)

  # What a C++ gRPC application links.
  add_library(grpc_dpumesh STATIC src/dmesh_api_ops.cc)
  dpumesh_target(grpc_dpumesh)
  target_include_directories(grpc_dpumesh INTERFACE
    "${CMAKE_CURRENT_LIST_DIR}/src")
  target_link_libraries(grpc_dpumesh PUBLIC grpc_dpumesh_reactor dpumesh_native)

  add_executable(dpumesh_channel_bench bench/channel_bench.cc)
  dpumesh_target(dpumesh_channel_bench)
  target_link_libraries(dpumesh_channel_bench PRIVATE grpc_dpumesh)

  if(DPUMESH_GRPC_BUILD_EXAMPLES AND DPUMESH_GRPC_SOURCE_DIR)
    add_subdirectory("${CMAKE_CURRENT_LIST_DIR}/../../../examples/grpc"
                     "${CMAKE_CURRENT_BINARY_DIR}/examples/grpc")
  endif()
else()
  message(STATUS "libdpumesh was not found; only the loopback library and the "
                 "tests over memory doubles will be built")
endif()

if(BUILD_TESTING)
  # dpumesh_test_program(name SOURCES <source>... LIBRARIES <library>...)
  function(dpumesh_test_program name)
    cmake_parse_arguments(ARG "" "" "SOURCES;LIBRARIES" ${ARGN})
    add_executable(${name} ${ARG_SOURCES})
    dpumesh_target(${name})
    target_link_libraries(${name} PRIVATE ${ARG_LIBRARIES} Threads::Threads)
  endfunction()

  # The native API doubles.
  add_library(dpumesh_fake_native STATIC
    testing/memory_dmesh_ops.cc
    tests/fake_dmesh_ops.cc)
  dpumesh_target(dpumesh_fake_native)

  dpumesh_test_program(grpc_dpumesh_endpoint_test
    SOURCES tests/endpoint_test.cc
    LIBRARIES grpc_dpumesh_reactor)
  dpumesh_test_program(grpc_dpumesh_channel_test
    SOURCES tests/grpc_channel_test.cc
    LIBRARIES grpc_dpumesh_reactor)
  dpumesh_test_program(grpc_dpumesh_reactor_test
    SOURCES tests/reactor_test.cc
    LIBRARIES grpc_dpumesh_reactor dpumesh_fake_native)
  dpumesh_test_program(dpumesh_stream_test
    SOURCES tests/stream_test.cc src/dmesh_stream.cc
    LIBRARIES dpumesh_reactor_core dpumesh_fake_native)
  dpumesh_test_program(dpumesh_stream_loopback_test
    SOURCES tests/stream_loopback_test.cc
    LIBRARIES dpumesh_stream_loopback)
  set(DPUMESH_TESTS
    grpc_dpumesh_endpoint_test grpc_dpumesh_channel_test
    grpc_dpumesh_reactor_test dpumesh_stream_test
    dpumesh_stream_loopback_test)

  if(DPUMESH_LIBRARY)
    dpumesh_test_program(grpc_dpumesh_native_link_test
      SOURCES tests/native_api_link_test.cc
      LIBRARIES grpc_dpumesh)
    list(APPEND DPUMESH_TESTS grpc_dpumesh_native_link_test)

    # Opens a real channel, so it runs by hand in a BlueField-enabled pod and
    # is not registered with CTest.
    dpumesh_test_program(dpumesh_stream_smoke
      SOURCES tests/stream_smoke.cc
      LIBRARIES dpumesh_stream)
  endif()

  foreach(test IN LISTS DPUMESH_TESTS)
    add_test(NAME ${test} COMMAND ${test})
  endforeach()
endif()
