# Cross-compilation toolchain: Linux arm64 (aarch64), from an x86_64 host.
#
# Requires the cross toolchain to be installed on the host, e.g. on
# Debian/Ubuntu:
#   sudo apt-get install gcc-aarch64-linux-gnu g++-aarch64-linux-gnu
#
# Used as a vcpkg "chainload" toolchain: vcpkg's own toolchain file sets
# CMAKE_TOOLCHAIN_FILE, and forwards to this one via
# VCPKG_CHAINLOAD_TOOLCHAIN_FILE so both the compiler selection below and
# vcpkg's dependency resolution agree on the target platform. See the
# "linux-arm64-cross" preset in CMakePresets.json.

set(CMAKE_SYSTEM_NAME Linux)
set(CMAKE_SYSTEM_PROCESSOR aarch64)

set(CMAKE_C_COMPILER aarch64-linux-gnu-gcc)
set(CMAKE_CXX_COMPILER aarch64-linux-gnu-g++)

# Only look for libraries/headers/packages in the target sysroot; still
# allow finding host-installed programs (e.g. for code generators).
set(CMAKE_FIND_ROOT_PATH_MODE_PROGRAM NEVER)
set(CMAKE_FIND_ROOT_PATH_MODE_LIBRARY ONLY)
set(CMAKE_FIND_ROOT_PATH_MODE_INCLUDE ONLY)
set(CMAKE_FIND_ROOT_PATH_MODE_PACKAGE ONLY)
