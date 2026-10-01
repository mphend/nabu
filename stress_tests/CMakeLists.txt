# -----------------------------------------------------------------------
# Stress tests: standalone programs that load a live database heavily
# (concurrent readers/writers, long durations) looking for corruption,
# orphans, missing files, crashes, or deadlocks caused by synchronization
# bugs. These are NOT unit tests: they are not registered with CTest, are
# not run by a plain `ctest`, and are expected to take anywhere from
# seconds to minutes depending on the flags passed on their command line.
# Run them manually, e.g.:
#
#     ./build/stress_tests/concurrent_rw_stress /tmp/stress_db --duration 30
#
# Drop a new .cpp file directly in this directory and it becomes its own
# executable, named after the file (foo.cpp -> foo); re-run cmake's
# configure step (CONFIGURE_DEPENDS re-globs automatically on most
# generators, including the Ninja generator this project uses, but not
# on every generator) if a newly added file isn't picked up.
#
# common/ holds stress_common, the data-generation/verification policy and
# reader/writer thread bodies shared by every stress test here (see
# common/stress_common.h for the rationale behind that policy). Every
# program below is linked against it automatically -- a new stress test
# should build on it unless it has a specific reason to roll its own.
# -----------------------------------------------------------------------

find_package(Threads REQUIRED)

add_library(stress_common STATIC common/stress_common.cpp)
target_include_directories(stress_common PUBLIC "${CMAKE_CURRENT_SOURCE_DIR}/common")
target_link_libraries(stress_common PUBLIC
        nabulib
        mcor
        ${_myapp_jsoncpp_target}
        Threads::Threads
)

file(GLOB _nabu_stress_test_sources CONFIGURE_DEPENDS "${CMAKE_CURRENT_SOURCE_DIR}/*.cpp")

foreach(_nabu_stress_test_source ${_nabu_stress_test_sources})
    get_filename_component(_nabu_stress_test_name ${_nabu_stress_test_source} NAME_WE)

    add_executable(${_nabu_stress_test_name} ${_nabu_stress_test_source})
    target_link_libraries(${_nabu_stress_test_name} PRIVATE
            stress_common
            nabulib
            mcor
            CLI11::CLI11
            ${_myapp_jsoncpp_target}
            unofficial::UUID::uuid
            Threads::Threads
    )
endforeach()

unset(_nabu_stress_test_sources)
unset(_nabu_stress_test_source)
unset(_nabu_stress_test_name)
