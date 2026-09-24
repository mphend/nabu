# -----------------------------------------------------------------------
# Examples: small, one-source-file programs that exercise libnabu
# directly (creating a database, appending data, reading it back, etc.),
# parsing arguments the same CLI11-based way src/utilities/nabu does.
#
# Drop a new .cpp file directly in this directory and it becomes its own
# executable, named after the file (foo.cpp -> foo); re-run cmake's
# configure step (CONFIGURE_DEPENDS re-globs automatically on most
# generators, including the Ninja generator this project uses, but not
# on every generator) if a newly added file isn't picked up.
#
# This only links libnabu (nabulib) directly -- not nabu_client. An
# example that talks to a remote database through nabu_client instead
# would need its own linking, and belongs in its own subdirectory with
# its own CMakeLists.txt (added below via add_subdirectory()), rather
# than being swept up by the glob here.
# -----------------------------------------------------------------------

file(GLOB _nabu_example_sources CONFIGURE_DEPENDS "${CMAKE_CURRENT_SOURCE_DIR}/*.cpp")

foreach(_nabu_example_source ${_nabu_example_sources})
    get_filename_component(_nabu_example_name ${_nabu_example_source} NAME_WE)

    add_executable(${_nabu_example_name} ${_nabu_example_source})
    target_link_libraries(${_nabu_example_name} PRIVATE
            nabulib
            mcor
            CLI11::CLI11
            ${_myapp_jsoncpp_target}
            unofficial::UUID::uuid
    )
endforeach()

unset(_nabu_example_sources)
unset(_nabu_example_source)
unset(_nabu_example_name)

# a future subdirectory of examples that links nabu_client (and thus
# CURL) instead would be added here, e.g.:
#   add_subdirectory(client)
