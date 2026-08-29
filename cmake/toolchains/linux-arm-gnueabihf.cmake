# Cross-compilation toolchain: Linux arm32 / armhf (armv7, hard-float),
# from an x86_64 host.
#
# Requires the cross toolchain to be installed on the host, e.g. on
# Debian/Ubuntu:
#   sudo apt-get install gcc-arm-linux-gnueabihf g++-arm-linux-gnueabihf
#
# Used as a vcpkg "chainload" toolchain — see linux-aarch64.cmake for how
# this fits together with vcpkg, and the "linux-arm32-cross" preset in
# CMakePresets.json.

set(CMAKE_SYSTEM_NAME Linux)
set(CMAKE_SYSTEM_PROCESSOR arm)

set(CMAKE_C_COMPILER arm-linux-gnueabihf-gcc)
set(CMAKE_CXX_COMPILER arm-linux-gnueabihf-g++)

set(CMAKE_FIND_ROOT_PATH_MODE_PROGRAM NEVER)
set(CMAKE_FIND_ROOT_PATH_MODE_LIBRARY ONLY)
set(CMAKE_FIND_ROOT_PATH_MODE_INCLUDE ONLY)
set(CMAKE_FIND_ROOT_PATH_MODE_PACKAGE ONLY)
