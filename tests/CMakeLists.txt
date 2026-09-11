# -----------------------------------------------------------------------
# Unit tests (Catch2 v3)
#
# One executable, `unit_tests`, that compiles every  *_test.cpp  found
# anywhere under this directory.  To add coverage for a source module or
# class, drop a file next to its peers, e.g.
#
#     tests/mcor/big_number_test.cpp
#     tests/nabu/version_test.cpp
#
# and rebuild -- CONFIGURE_DEPENDS makes CMake re-glob, so the new file is
# picked up and its TEST_CASE()s are registered with CTest automatically.
# No edits to this file are needed for new test sources.
#
# Run with:  ctest --test-dir build/<preset>        (or: ./build/<preset>/tests/unit_tests)
# -----------------------------------------------------------------------

find_package(Catch2 3 CONFIG REQUIRED)

file(GLOB_RECURSE _unit_test_sources CONFIGURE_DEPENDS
        "${CMAKE_CURRENT_SOURCE_DIR}/*_test.cpp")

if(NOT _unit_test_sources)
    message(WARNING "MYAPP_BUILD_TESTS is ON but no *_test.cpp files exist under tests/ -- skipping unit_tests target")
    return()
endif()

add_executable(unit_tests ${_unit_test_sources})

target_include_directories(unit_tests PRIVATE ${CMAKE_SOURCE_DIR}/src)

# Link every project library so a test can exercise any module.  A static
# archive only contributes the objects a test actually references, so this
# stays cheap for small test binaries.  Order matters for static libs:
# dependents before dependencies, so mcor (which nabulib/nabu_client use)
# comes last -- matching the nabu executable's link line.
target_link_libraries(unit_tests PRIVATE
        Catch2::Catch2WithMain
        nabu_client
        nabulib
        mcor
        CURL::libcurl
)
if(NOT WIN32)
    target_link_libraries(unit_tests PRIVATE unofficial::UUID::uuid)
endif()

if(MSVC)
    target_compile_options(unit_tests PRIVATE /W4)
else()
    target_compile_options(unit_tests PRIVATE -Wall)
endif()

# Register the Catch2 TEST_CASEs with CTest.
include(Catch)
if(CMAKE_CROSSCOMPILING)
    # The build host can't run a target-arch binary to enumerate cases,
    # so register the whole executable as a single CTest entry instead.
    add_test(NAME unit_tests COMMAND unit_tests)
else()
    catch_discover_tests(unit_tests)
endif()
