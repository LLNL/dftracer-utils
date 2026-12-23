# SPDX-License-Identifier: MIT
cmake_minimum_required(VERSION 3.20)

# Allow dependencies with older CMake minimum versions
set(CMAKE_POLICY_VERSION_MINIMUM 3.5)

if(APPLE
   AND DEFINED ENV{MACOSX_DEPLOYMENT_TARGET}
   AND NOT CMAKE_OSX_DEPLOYMENT_TARGET)
  set(CMAKE_OSX_DEPLOYMENT_TARGET
      "$ENV{MACOSX_DEPLOYMENT_TARGET}"
      CACHE STRING "Minimum macOS version" FORCE)
endif()

# An empty CMAKE_OSX_SYSROOT leaves CMake's implicit-include detection unaware
# of the SDK's /usr/include
if(APPLE AND NOT CMAKE_OSX_SYSROOT)
  execute_process(
    COMMAND xcrun --show-sdk-path
    OUTPUT_VARIABLE _dftracer_sdk_path
    OUTPUT_STRIP_TRAILING_WHITESPACE ERROR_QUIET)
  if(_dftracer_sdk_path AND IS_DIRECTORY "${_dftracer_sdk_path}")
    set(CMAKE_OSX_SYSROOT
        "${_dftracer_sdk_path}"
        CACHE PATH "macOS SDK sysroot" FORCE)
  endif()
endif()

include(${CMAKE_CURRENT_SOURCE_DIR}/cmake/modules/Versions.cmake)
dftracer_utils_release_version()

# Pretty-print helpers (dftracer_utils_status/ok/warn/section/item). Included
# early so even pre-project status output can use it.
include(${CMAKE_CURRENT_SOURCE_DIR}/cmake/modules/Pretty.cmake)

# Use Ninja as default generator if available and not already specified
if(NOT DEFINED ENV{CMAKE_GENERATOR} AND NOT CMAKE_GENERATOR)
  find_program(NINJA_EXECUTABLE ninja)
  if(NINJA_EXECUTABLE)
    set(CMAKE_GENERATOR
        "Ninja"
        CACHE INTERNAL "Default generator" FORCE)
    dftracer_utils_ok("Using Ninja generator")
  endif()
endif()

project(
  dftracer_utils
  VERSION ${DFTRACER_UTILS_VERSION}
  LANGUAGES C CXX)

find_program(CCACHE_EXECUTABLE ccache)
if(CCACHE_EXECUTABLE)
  foreach(lang C CXX ASM)
    if(NOT CMAKE_${lang}_COMPILER_LAUNCHER)
      set(CMAKE_${lang}_COMPILER_LAUNCHER
          "${CCACHE_EXECUTABLE}"
          CACHE STRING "Compiler launcher for ${lang}" FORCE)
    endif()
  endforeach()
  dftracer_utils_ok("Using ccache: ${CCACHE_EXECUTABLE}")
endif()

set(DFTRACER_UTILS_PACKAGE ${PROJECT_NAME})
set(DFTRACER_UTILS_PACKAGE_NAME ${PROJECT_NAME})
set(DFTRACER_UTILS_PACKAGE_VERSION "${PROJECT_VERSION}")
set(DFTRACER_UTILS_PACKAGE_VERSION_MAJOR
    "${PROJECT_VERSION_MAJOR}.${PROJECT_VERSION_MINOR}")
set(DFTRACER_UTILS_PACKAGE_VERSION_MINOR "${PROJECT_VERSION_PATCH}")
set(DFTRACER_UTILS_PACKAGE_STRING
    "${DFTRACER_UTILS_PACKAGE_NAME} ${DFTRACER_UTILS_PACKAGE_VERSION}")
set(DFTRACER_UTILS_PACKAGE_TARNAME "${DFTRACER_UTILS_PACKAGE}")
set(DEPENDENCY_LIBRARY_DIRS "")

# ##############################################################################
# Options
# ##############################################################################

option(DFTRACER_UTILS_TESTS "Build tests" OFF)
option(DFTRACER_UTILS_COVERAGE "Enable coverage reporting" OFF)
option(DFTRACER_UTILS_DEBUG "Enable debug mode including verbose logging" OFF)
if(DFTRACER_UTILS_DEBUG)
  add_compile_definitions(DFTRACER_UTILS_EXPECTED_CHECKS=1)
endif()
option(
  DFTRACER_UTILS_TEST_PROBES
  "Compile in the counters and switches that only tests read; the tests that read them build only when it is ON"
  OFF)
if(DFTRACER_UTILS_TEST_PROBES)
  add_compile_definitions(DFTRACER_UTILS_TEST_PROBES=1)
endif()
option(
  DFTRACER_UTILS_LOGGER_LEVEL_TRACE
  "Compile in TRACE-level logging and coroutine auto-tracing (still runtime-gated by DFTRACER_UTILS_LOG_LEVEL); OFF strips it for a minimal build"
  ON)
option(DFTRACER_UTILS_BUILD_SHARED "Build shared library" ON)
option(DFTRACER_UTILS_BUILD_STATIC "Build static library" ON)
option(DFTRACER_UTILS_SINGLE_LIBRARY
       "Build one library dftracer_utils instead of one per area" OFF)
option(DFTRACER_UTILS_BUILD_BINARIES "Build command-line binaries" ON)
option(DFTRACER_UTILS_BUILD_PYTHON "Build Python bindings" OFF)
option(DFTRACER_UTILS_ENABLE_PCH "Enable precompiled headers" OFF)
option(DFTRACER_UTILS_ENABLE_ASAN "Enable AddressSanitizer" OFF)
option(DFTRACER_UTILS_ENABLE_UBSAN "Enable UndefinedBehaviorSanitizer" OFF)
option(DFTRACER_UTILS_ENABLE_TSAN "Enable ThreadSanitizer" OFF)
option(DFTRACER_UTILS_VALGRIND_MODE
       "Build for Valgrind (disables io_uring; bug #428364 in Valgrind <3.23.0)"
       OFF)
if(DFTRACER_UTILS_VALGRIND_MODE)
  add_compile_definitions(DFTRACER_UTILS_VALGRIND_MODE=1)
endif()
set(DFTRACER_UTILS_MEMORY_BACKEND
    "page_heap"
    CACHE STRING
    "Default memory backend: page_heap or system; the environment variable of the same name overrides it at start")
set_property(CACHE DFTRACER_UTILS_MEMORY_BACKEND PROPERTY STRINGS page_heap
                                                          system)
if(NOT DFTRACER_UTILS_MEMORY_BACKEND MATCHES "^(page_heap|system)$")
  message(
    FATAL_ERROR
      "DFTRACER_UTILS_MEMORY_BACKEND must be page_heap or system, not '${DFTRACER_UTILS_MEMORY_BACKEND}'"
  )
endif()
set(DFTRACER_UTILS_DEPS_BUILD_TYPE
    "RelWithDebInfo"
    CACHE STRING "Build type of the dependencies built as installs (vectorscan)")
set(DFTRACER_UTILS_DEPS_PREFIX
    "$ENV{DFTRACER_UTILS_DEPS_PREFIX}"
    CACHE PATH "Directory that keeps dependency installs between builds")
option(DFTRACER_UTILS_ENABLE_MPI "Enable MPI support for call tree" OFF)
option(DFTRACER_UTILS_ENABLE_VECTORSCAN "Use Vectorscan for duql regexes and the raw prefilter" ON)
option(
  DFTRACER_UTILS_LOCAL_PACKAGES
  "Prefer system-installed bundled dependencies (zstd, simdjson, ...) when available; set OFF to build them from source for portable wheels"
  ON)

if(DFTRACER_UTILS_TESTS)
  dftracer_utils_ok("Building tests")
  set(DFTRACER_UTILS_TESTS
      ON
      CACHE BOOL "" FORCE)
  # Coverage is opt-in (DFTRACER_UTILS_COVERAGE / the `coverage` preset);
  # building tests does not imply instrumentation. set(DFTRACER_UTILS_DEBUG ON
  # CACHE BOOL "" FORCE)
  if(NOT DFTRACER_UTILS_BUILD_SHARED AND NOT DFTRACER_UTILS_BUILD_STATIC)
    message(
      FATAL_ERROR "DFTRACER_UTILS_TESTS requires a shared or static build")
  endif()
  set(DFTRACER_UTILS_BUILD_BINARIES
      ON
      CACHE BOOL "" FORCE)
  # set(DFTRACER_UTILS_ENABLE_ASAN ON CACHE BOOL "" FORCE)
  # set(DFTRACER_UTILS_ENABLE_UBSAN ON CACHE BOOL "" FORCE)
  # set(DFTRACER_UTILS_ENABLE_TSAN ON CACHE BOOL "" FORCE)
endif()

if(DFTRACER_UTILS_ENABLE_MPI)
  find_package(MPI REQUIRED)
endif()

# Validation: Ensure at least one library type is enabled
if(NOT DFTRACER_UTILS_BUILD_SHARED AND NOT DFTRACER_UTILS_BUILD_STATIC)
  message(
    FATAL_ERROR
      "At least one of DFTRACER_UTILS_BUILD_SHARED or DFTRACER_UTILS_BUILD_STATIC must be enabled"
  )
endif()

# io_uring: detect kernel header (no external library needed)
include(CheckIncludeFile)
include(CheckSymbolExists)
check_include_file("linux/io_uring.h" HAVE_LINUX_IO_URING_H)
if(HAVE_LINUX_IO_URING_H)
  check_symbol_exists(__NR_io_uring_setup "sys/syscall.h" HAVE_IO_URING_SYSCALL)
endif()
if(HAVE_LINUX_IO_URING_H AND HAVE_IO_URING_SYSCALL)
  set(DFTRACER_UTILS_HAVE_IO_URING ON)
  dftracer_utils_ok("io_uring support: enabled (kernel header found)")
else()
  set(DFTRACER_UTILS_HAVE_IO_URING OFF)
  dftracer_utils_warn(
    "io_uring support: disabled (kernel header or syscall not found)")
endif()

# kqueue: detect availability (macOS, FreeBSD, etc.)
check_include_file("sys/event.h" HAVE_SYS_EVENT_H)
if(HAVE_SYS_EVENT_H)
  set(DFTRACER_UTILS_HAVE_KQUEUE ON)
  dftracer_utils_ok("kqueue support: enabled (sys/event.h found)")
else()
  set(DFTRACER_UTILS_HAVE_KQUEUE OFF)
  dftracer_utils_warn("kqueue support: disabled (sys/event.h not found)")
endif()

# lustreapi: optional for stripe_count / stripe_size queries. When absent, the
# parallel writer treats Lustre like an opaque POSIX filesystem.
check_include_file("lustre/lustreapi.h" HAVE_LUSTRE_LUSTREAPI_H)
find_library(LUSTREAPI_LIBRARY NAMES lustreapi)
if(HAVE_LUSTRE_LUSTREAPI_H AND LUSTREAPI_LIBRARY)
  set(DFTRACER_UTILS_HAVE_LUSTREAPI ON)
  dftracer_utils_ok("lustreapi support: enabled (${LUSTREAPI_LIBRARY})")
else()
  set(DFTRACER_UTILS_HAVE_LUSTREAPI OFF)
  dftracer_utils_warn(
    "lustreapi support: disabled (header or library not found)")
endif()

# Set C++ standard
set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)
set(CMAKE_CXX_SCAN_FOR_MODULES OFF)

# Enable optimization

set(CMAKE_EXPORT_COMPILE_COMMANDS ON)

# ##############################################################################
# Internal Paths for cmake libraries and Setup install and output Directories
# ##############################################################################

# This sets where to look for dependent libraries
set(CMAKE_PREFIX_PATH ${CMAKE_PREFIX_PATH} ${CMAKE_BINARY_DIR}
                      ${CMAKE_INSTALL_PREFIX})
include(${CMAKE_CURRENT_SOURCE_DIR}/cmake/modules/CompilerWarnings.cmake)
include(${CMAKE_CURRENT_SOURCE_DIR}/cmake/modules/LibraryHelpers.cmake)
include(${CMAKE_CURRENT_SOURCE_DIR}/cmake/modules/InstallHelpers.cmake)
include(${CMAKE_CURRENT_SOURCE_DIR}/cmake/modules/CPM.cmake)
include(${CMAKE_CURRENT_SOURCE_DIR}/cmake/modules/Dependencies.cmake)
include(${CMAKE_CURRENT_SOURCE_DIR}/cmake/modules/Utils.cmake)
include(${CMAKE_CURRENT_SOURCE_DIR}/cmake/modules/Rpath.cmake)
include(${CMAKE_CURRENT_SOURCE_DIR}/cmake/modules/PythonHelpers.cmake)
include(${CMAKE_CURRENT_SOURCE_DIR}/cmake/modules/Sanitizer.cmake)
include(${CMAKE_CURRENT_SOURCE_DIR}/cmake/modules/PrecompiledHeader.cmake)

# pcre2 and highway put BUILD_SHARED_LIBS in the cache, so without this the
# dependencies added before them see it unset on the first configure only, and
# zlib-ng then exports a target name that changes on the next configure.
set(BUILD_SHARED_LIBS OFF)

link_libatomic()

configure_sanitizers()
print_sanitizer_status()

if(SKBUILD)
  # CI wheels set dftracer_utils_native: scripts/ci/packaging.py splits on it.
  set(DFTRACER_UTILS_NATIVE_DIR
      "dftracer"
      CACHE STRING "Wheel folder that holds lib, bin and include")
  set(CMAKE_INSTALL_LIBDIR
      "${DFTRACER_UTILS_NATIVE_DIR}/lib"
      CACHE STRING "Library install directory" FORCE)
  set(CMAKE_INSTALL_BINDIR
      # "${SKBUILD_SCRIPTS_DIR}"
      "${DFTRACER_UTILS_NATIVE_DIR}/bin"
      CACHE STRING "Binary install directory" FORCE)
  set(CMAKE_INSTALL_VENV_BIN_DIR
      "${SKBUILD_SCRIPTS_DIR}"
      CACHE STRING "Virtualenv build directory" FORCE)
  set(CMAKE_INSTALL_INCLUDEDIR
      "${DFTRACER_UTILS_NATIVE_DIR}/include"
      CACHE STRING "Include install directory" FORCE)
endif()

if(DFTRACER_UTILS_DEBUG)
  configure_file(
    "${CMAKE_CURRENT_SOURCE_DIR}/cmake/configure_files/dftracer_utils_config.dbg.h.in"
    "${CMAKE_BINARY_DIR}/include/dftracer/utils/common/config.h"
    @ONLY)
else()
  configure_file(
    "${CMAKE_CURRENT_SOURCE_DIR}/cmake/configure_files/dftracer_utils_config.h.in"
    "${CMAKE_BINARY_DIR}/include/dftracer/utils/common/config.h"
    @ONLY)
endif()

dftracer_utils_interface_versions("${CMAKE_CURRENT_SOURCE_DIR}/VERSION"
                                  "${CMAKE_BINARY_DIR}/include")

if(DFTRACER_UTILS_TESTS AND DFTRACER_UTILS_COVERAGE)
  add_compile_definitions(DFTRACER_UTILS_COVERAGE_BUILD)
endif()

# Configuration summary
dftracer_utils_section("dftracer-utils ${DFTRACER_UTILS_VERSION}")
dftracer_utils_item("Build type     " "${CMAKE_BUILD_TYPE}")
dftracer_utils_item("Compiler       "
                    "${CMAKE_CXX_COMPILER_ID} ${CMAKE_CXX_COMPILER_VERSION}")
dftracer_utils_item("Target arch    " "${CMAKE_SYSTEM_PROCESSOR}")
dftracer_utils_item(
  "Libraries      "
  "shared=${DFTRACER_UTILS_BUILD_SHARED} static=${DFTRACER_UTILS_BUILD_STATIC} single=${DFTRACER_UTILS_SINGLE_LIBRARY}"
)
dftracer_utils_item(
  "Binaries / PyExt"
  "${DFTRACER_UTILS_BUILD_BINARIES} / ${DFTRACER_UTILS_BUILD_PYTHON}")
dftracer_utils_item("Tests          " "${DFTRACER_UTILS_TESTS}")
dftracer_utils_item("MPI            " "${DFTRACER_UTILS_ENABLE_MPI}")
dftracer_utils_item("Vectorscan     " "${DFTRACER_UTILS_ENABLE_VECTORSCAN}")
dftracer_utils_item("Async I/O      "
                    "io_uring=${DFTRACER_UTILS_HAVE_IO_URING} kqueue=${DFTRACER_UTILS_HAVE_KQUEUE}"
)
dftracer_utils_item("Lustre API     " "${DFTRACER_UTILS_HAVE_LUSTREAPI}")

add_subdirectory(src)

if(DFTRACER_UTILS_TESTS)
  enable_testing()
  add_subdirectory(tests)
endif()
