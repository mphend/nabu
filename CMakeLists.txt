cmake_minimum_required(VERSION 3.21)

project(nabu
        VERSION 0.1.0
        DESCRIPTION "nabu database"
        LANGUAGES CXX
)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

if(NOT CMAKE_BUILD_TYPE AND NOT CMAKE_CONFIGURATION_TYPES)
    set(CMAKE_BUILD_TYPE "Release" CACHE STRING "Build type" FORCE)
endif()

option(MYAPP_BUILD_TESTS "Build the test suite" ON)
option(MYAPP_BUILD_EXAMPLES "Build the src/examples programs" ON)
option(MYAPP_BUILD_STRESS_TESTS "Build the stress_tests programs" ON)

# -----------------------------------------------------------------------
# Dependencies (all resolved through vcpkg — see vcpkg.json)
# -----------------------------------------------------------------------

find_package(OpenSSL REQUIRED)
find_package(CURL REQUIRED)
find_package(ZLIB REQUIRED)
find_package(jsoncpp CONFIG REQUIRED)
find_package(xxHash CONFIG REQUIRED)
find_package(CLI11 CONFIG REQUIRED)

# fcgiapp (fastcgi) is old-school, has no vcpkg port, and must be
# installed already as a prebuilt tree matching the TARGET architecture —
# not the build host. A prebuilt x86_64 fcgi cannot be linked into an
# armhf binary, so the search root has to vary with CMAKE_SYSTEM_PROCESSOR
# (set by the cross toolchain file) rather than being a single hardcoded
# path.
#
# NOTE: "/opt/arm-fcgi" below is a guess mirroring the existing
# "/opt/x86-fcgi" convention — point it at wherever you actually place an
# armhf-built fcgi, or override at configure time with
# `-DFCGI_ROOT=/path/to/armhf/fcgi` without editing this file.
if(CMAKE_SYSTEM_PROCESSOR STREQUAL "arm")
    set(_fcgi_default_root "/opt/arm-fcgi")
elseif(CMAKE_SYSTEM_PROCESSOR STREQUAL "aarch64")
    set(_fcgi_default_root "/opt/arm64-fcgi")
else()
    set(_fcgi_default_root "/opt/x86-fcgi")
endif()

set(FCGI_ROOT "${_fcgi_default_root}" CACHE PATH
        "Root directory containing include/ and lib/ for a prebuilt fcgi matching CMAKE_SYSTEM_PROCESSOR")

find_path(FCGI_INCLUDE_DIR
        HINTS "${FCGI_ROOT}/include"
        NAMES fcgiapp.h
        NO_CMAKE_FIND_ROOT_PATH
)

find_library(FCGI_LIBRARY
        HINTS "${FCGI_ROOT}/lib"
        NAMES fcgi
        # ignore the usual root path restriction, and look more broadly
        # (for instance, in /opt, etc.)
        NO_CMAKE_FIND_ROOT_PATH
)

# Verify dependencies exist
include(FindPackageHandleStandardArgs)
find_package_handle_standard_args(FCGI
        DEFAULT_MSG
        FCGI_LIBRARY
        FCGI_INCLUDE_DIR
)

# jsoncpp's exported CMake target name has changed across releases and
# vcpkg versions. Normalize it once here instead of guessing at the call
# site. If this ever hits the FATAL_ERROR below, run
# `vcpkg install jsoncpp --triplet <your-triplet>` directly and read the
# "Usage" text it prints for the current target name.
if(TARGET JsonCpp::JsonCpp)
    set(_myapp_jsoncpp_target JsonCpp::JsonCpp)
elseif(TARGET jsoncpp_lib)
    set(_myapp_jsoncpp_target jsoncpp_lib)
elseif(TARGET jsoncpp_static)
    set(_myapp_jsoncpp_target jsoncpp_static)
else()
    message(FATAL_ERROR
            "Could not determine the jsoncpp CMake target name for this vcpkg "
            "version. Run `vcpkg install jsoncpp` and check the 'Usage' text "
            "it prints, then update CMakeLists.txt accordingly.")
endif()

# Same situation for xxHash.
if(TARGET xxHash::xxhash)
    set(_myapp_xxhash_target xxHash::xxhash)
elseif(TARGET xxHash::xxhash_static)
    set(_myapp_xxhash_target xxHash::xxhash_static)
else()
    message(FATAL_ERROR
            "Could not determine the xxHash CMake target name for this vcpkg "
            "version. Run `vcpkg install xxhash` and check the 'Usage' text "
            "it prints, then update CMakeLists.txt accordingly.")
endif()

# libuuid is a Linux/util-linux concept and has no Windows package in
# vcpkg.json (see the "!windows" platform guard there). Windows generates
# UUIDs through the OS-provided RPC API instead — linked further down —
# so there is nothing to find() here on Windows.
#
# vcpkg's "libuuid" port exports its own CMake package named
# "unofficial-libuuid" with target unofficial::UUID::uuid (confirmed
# against the port's CMakeLists.txt/export namespace directly, since this
# doesn't follow the plain "libuuid::libuuid" pattern you'd guess).
# vcpkg cross-builds this correctly for the arm-linux triplet along with
# everything else, so it needs no per-architecture handling here — unlike
# fcgi above, which vcpkg doesn't know about at all.
if(NOT WIN32)
    find_package(unofficial-libuuid CONFIG REQUIRED)
endif()

# suppress an annoying warning from GCC about an abi change
add_definitions(-Wno-psabi)

# -----------------------------------------------------------------------
# nabu: the testable library — hashing, compression, JSON, UUIDs.
# Deliberately excludes libcurl, which only the CLI entry point needs;
# keeping the dependency graph precise per-target is the point of doing
# this with a library split rather than one flat executable.
# -----------------------------------------------------------------------

# -----------------------------------------------------------------------
# myapp: the CLI executable
# -----------------------------------------------------------------------
add_library(mcor STATIC
        src/mcor/big_number.cpp
        src/mcor/big_number.h
        src/mcor/big_number_range.cpp
        src/mcor/big_number_range.h
        src/mcor/binary.cpp
        src/mcor/binary.h
        src/mcor/condition_queue.h
        src/mcor/field_matcher.cpp
        src/mcor/field_matcher.h
        src/mcor/hash_md5.cpp
        src/mcor/hash_md5.h
        src/mcor/istring_map.cpp
        src/mcor/istring_map.h
        src/mcor/lockout.h
        src/mcor/mcondition.cpp
        src/mcor/mcondition.h
        src/mcor/mexception.cpp
        src/mcor/mexception.h
        src/mcor/mfile.cpp
        src/mcor/mfile.h
        src/mcor/mmutex.cpp
        src/mcor/mmutex.h
        src/mcor/mthread.cpp
        src/mcor/mthread.h
        src/mcor/mtimer.cpp
        src/mcor/mtimer.h
        src/mcor/profiler.cpp
        src/mcor/profiler.h
        src/mcor/random.cpp
        src/mcor/random.h
        src/mcor/resource_cache.h
        src/mcor/rwlock.cpp
        src/mcor/rwlock.h
        src/mcor/safe_file.cpp
        src/mcor/safe_file.h
        src/mcor/string_file.cpp
        src/mcor/string_file.h
        src/mcor/strutil.cpp
        src/mcor/strutil.h
        src/mcor/thread_analysis.cpp
        src/mcor/thread_analysis.h
        src/mcor/thread_set.h
        src/mcor/mtime.h
        src/mcor/mtime.cpp
        src/mcor/time_buffer.h
        src/mcor/timerange.cpp
        src/mcor/timerange.h
        src/mcor/url.cpp
        src/mcor/url.h
        src/mcor/json_config.cpp
        src/mcor/json_config.h
        src/mcor/json_safe_file.cpp
        src/mcor/json_safe_file.h
        src/mcor/json_strutil.cpp
        src/mcor/json_strutil.h
        src/mcor/json_time.cpp
        src/mcor/json_time.h
        src/mcor/muuid.cpp
        src/mcor/string_map.h
)
target_include_directories(mcor PUBLIC src)
target_link_libraries(mcor ${_myapp_jsoncpp_target})

add_library(mfcgi STATIC
        src/mfcgi/header.cpp
        src/mfcgi/stream.h
        src/mfcgi/server.cpp
        src/mfcgi/header.h
        src/mfcgi/json_parameters.cpp
        src/mfcgi/stream.cpp
        src/mfcgi/url_matcher.cpp
        src/mfcgi/url_matcher.h
        src/mfcgi/json_parameters.h
        src/mfcgi/handler.cpp
        src/mfcgi/request.h
        src/mfcgi/handler.h
        src/mfcgi/exception.cpp
        src/mfcgi/exception.h
        src/mfcgi/server.h
        src/mfcgi/request.cpp
)
target_include_directories(mfcgi PRIVATE ${FCGI_INCLUDE_DIR} PUBLIC src)
target_link_libraries(mfcgi
        ${FCGI_LIBRARY}
        ${_myapp_jsoncpp_target})

add_library(nabu_client STATIC
        src/nabu_client/simple.h
        src/nabu_client/simple.cpp
        src/nabu_client/branch.cpp
        src/nabu_client/access.cpp
        src/nabu_client/iop.h
        src/nabu_client/database.cpp
        src/nabu_client/access.h
        src/nabu_client/tag.cpp
        src/nabu_client/iop.cpp
        src/nabu_client/database.h
        src/nabu_client/branch.h
        src/nabu_client/tag.h
        src/interweb/http_parameters.h
        src/interweb/base64url.h
        src/interweb/http_parameters.cpp
        src/interweb/http_headers.cpp
        src/interweb/request.h
        src/interweb/request.cpp
        src/interweb/base64url.cpp
        src/interweb/http_headers.h
)
target_include_directories(nabu_client PUBLIC src)
target_link_libraries(nabu_client PUBLIC
        ${_myapp_jsoncpp_target})

add_library(nabulib STATIC
        src/nabu/access.cpp
        src/nabu/access_imp.cpp
        src/nabu/access.h
        src/nabu/access_table.cpp
        src/nabu/access_table.h
        src/nabu/address.cpp
        src/nabu/address.h
        src/nabu/async_status.cpp
        src/nabu/async_status.h
        src/nabu/branch.cpp
        src/nabu/branch.h
        src/nabu/branch_imp.cpp
        src/nabu/branch_imp.h
        src/nabu/cache.cpp
        src/nabu/cache.h
        src/nabu/chunk_path.cpp
        src/nabu/chunk_path.h
        src/nabu/column_hash_map.cpp
        src/nabu/column_hash_map.h
        src/nabu/column_name.cpp
        src/nabu/column_name.h
        src/nabu/config.cpp
        src/nabu/config.h
        src/nabu/context.cpp
        src/nabu/context.h
        src/nabu/data_file.cpp
        src/nabu/data_file.h
        src/nabu/database.cpp
        src/nabu/database.h
        src/nabu/database_imp.cpp
        src/nabu/database_imp.h
        src/nabu/exception.cpp
        src/nabu/exception.h
        src/nabu/filenamer.cpp
        src/nabu/filenamer.h
        src/nabu/garbage.cpp
        src/nabu/garbage.h
        src/nabu/interface_types.h
        src/nabu/io_op.cpp
        src/nabu/io_op.h
        src/nabu/io_op_imp_read.cpp
        src/nabu/io_op_imp_write.cpp
        src/nabu/io_op_imp.h
        src/nabu/journal.cpp
        src/nabu/journal.h
        src/nabu/journal_thread.cpp
        src/nabu/journal_thread.h
        src/nabu/leak_detector.cpp
        src/nabu/leak_detector.h
        src/nabu/metadata.h
        src/nabu/metadata.cpp
        src/nabu/metadata_map.cpp
        src/nabu/metadata_map.h
        src/nabu/metadata_table.cpp
        src/nabu/metadata_table.h
        src/nabu/private_types.cpp
        src/nabu/private_types.h
        src/nabu/profiler.cpp
        src/nabu/profiler.h
        src/nabu/record.cpp
        src/nabu/record.h
        src/nabu/table_address.h
        src/nabu/table_address.cpp
        src/nabu/tag.cpp
        src/nabu/tag.h
        src/nabu/tag_imp.cpp
        src/nabu/tag_imp.h
        src/nabu/trace.cpp
        src/nabu/trace.h
        src/nabu/version.cpp
        src/nabu/version.h
        src/nabu/wcm.cpp
        src/nabu/wcm.h
        src/nabu/column.cpp
        src/nabu/column.h
        src/nabu/interface_types.cpp
        src/nabu/address_resolver.cpp
        src/nabu/address_resolver.h
)
target_compile_features(nabulib PUBLIC cxx_std_17)
target_include_directories(nabulib PUBLIC src)
target_link_libraries(nabulib PUBLIC
        OpenSSL::Crypto
        ZLIB::ZLIB
        ${_myapp_jsoncpp_target}
        ${_myapp_xxhash_target}
)

add_executable(nabu
        src/utilities/nabu/main.cpp
)
target_include_directories(nabu PUBLIC src)
target_link_libraries(nabu PRIVATE
        nabu_client
        nabulib
        mcor
        CLI11::CLI11
        ${_myapp_jsoncpp_target}
        CURL::libcurl
        unofficial::UUID::uuid)

add_executable(data
        src/utilities/data/data.cpp
)
target_include_directories(data PUBLIC src)
target_link_libraries(data PRIVATE
        nabulib
        mcor
        CLI11::CLI11
        ${_myapp_jsoncpp_target}
        unofficial::UUID::uuid
)

add_executable(nlocate
        src/utilities/nlocate/nlocate.cpp
)
target_include_directories(nlocate PUBLIC src)
target_link_libraries(nlocate PRIVATE
        nabulib
        mcor
        CLI11::CLI11
        ${_myapp_jsoncpp_target}
        unofficial::UUID::uuid
)

add_executable(nabu_server
        src/server/access.cpp
        src/server/database_handler.cpp
        src/server/main.cpp
        src/server/options.cpp
        src/server/uri_append.cpp
        src/server/uri_database.cpp
        src/server/uri_simple.cpp
        src/server/database.cpp
        src/server/database_map.cpp
        src/server/nabu_server.cpp
        src/server/uri_access.cpp
        src/server/uri_branch.cpp
        src/server/uri_iop.cpp
        src/server/uri_tag.cpp
)
target_include_directories(nabu_server PRIVATE ${FCGI_INCLUDE_DIR})
target_link_libraries(nabu_server PRIVATE
        nabulib
        mfcgi
        nabu_client
        mcor
        ${_myapp_jsoncpp_target}
        CURL::libcurl
        unofficial::UUID::uuid
)

foreach(_myapp_target nabu nabu_server)
    if(MSVC)
        target_compile_options(${_myapp_target} PRIVATE /W4)
    else()
        target_compile_options(${_myapp_target} PRIVATE -Wall )
    endif()
endforeach()

# -----------------------------------------------------------------------
# Examples
# -----------------------------------------------------------------------

if(MYAPP_BUILD_EXAMPLES)
    add_subdirectory(src/examples)
endif()

# -----------------------------------------------------------------------
# Tests
# -----------------------------------------------------------------------

if(MYAPP_BUILD_TESTS)
    enable_testing()
    add_subdirectory(tests)
endif()

# -----------------------------------------------------------------------
# Stress tests
# -----------------------------------------------------------------------

if(MYAPP_BUILD_STRESS_TESTS)
    add_subdirectory(stress_tests)
endif()
