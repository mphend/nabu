# nabu

Nabu is a database for storing time-indexed binary data which can be run as a standalone server or embedded into applications as a library.

Some features of Nabu that are noteworthy:
- **Nabu presents a coherent view of data** All accesses to Nabu are coherent, meaning they return a state of the data that existed after a write access completed. In-flight data changes are never observed by concurrent users, no matter how much data is accessed.
- **Data versions can be tagged and branched without duplication** Nabu offers a version-control view of data with tags (snapshots) and branches. Data and metadata are de-duplicated globally, allowing labels to be low-cost.
- **Nabu is distributed** Clones of one Nabu database can synchronize with it or other clones in both directions, sending only the differences.
- **Nabu operation speed is constant or linear** The amount of data held in the database has no effect on operations. Sparse data (data with gaps in it) causes no loss of efficiency.

### Some things to consider when deciding if Nabu is right for your project:
- **Nabu needs fairly consistent density data** It is no problem to have holes in the data, or to collect data at random times, but the density of the data needs to be known and consistent for Nabu to work well. It does not like, for intance, 1Hz data mixed with 100Hz data in the same database.
- **Nabu only handles time-indexed data in one dimension** The data itself can be multi-dimensional, but Nabu currently only handles strictly one dimension of indexing (time). That means it does not store data for (latitude, longitude) pairs, for instance.

## Deliverables
- **The Nabu static library**, libnabu.a
- **The Nabu server**, nabu_server, presenting a REST API and connecting to the backend of web server like apache or nginx through the fastcgi protocol.
- **The nabu command-line tool**, which allows management and inspection of a local or remote database


## License

[MIT](LICENSE) — free to use, modify, and distribute.

## Prerequisites

**Both platforms:** [CMake](https://cmake.org/) ≥ 3.21, Git, and
[vcpkg](https://github.com/microsoft/vcpkg) cloned somewhere with
`VCPKG_ROOT` pointing at it:

```bash
git clone https://github.com/microsoft/vcpkg
./vcpkg/bootstrap-vcpkg.sh   # or bootstrap-vcpkg.bat on Windows
export VCPKG_ROOT=$(pwd)/vcpkg   # setx VCPKG_ROOT ... on Windows
```

**Linux:** Ninja (`sudo apt install ninja-build`). For cross-compiling to
arm64/arm32 from an x86_64 machine, also install the matching cross
toolchain:

```bash
sudo apt install gcc-aarch64-linux-gnu g++-aarch64-linux-gnu      # arm64
sudo apt install gcc-arm-linux-gnueabihf g++-arm-linux-gnueabihf  # arm32
```

**Windows:** Visual Studio 2022 with the "Desktop development with C++"
workload, plus the "C++ ARM64 build tools" optional component if you're
targeting arm64.

## Building



```bash
cmake --list-presets
cmake --preset linux-x64
cmake --build --preset linux-x64
ctest --preset linux-x64 --output-on-failure
```

Available presets:

| Preset | What it does | Runs where you built it? |
|---|---|---|
| `linux-x64` | native Linux x86_64 | yes |
| `linux-arm64` | native Linux arm64 — run **on** an arm64 host/runner | yes |
| `linux-arm64-cross` | Linux arm64, cross-compiled from x86_64 | no — deploy to test |
| `linux-arm32-cross` | Linux armhf, cross-compiled from x86_64 | no — deploy to test |
| `windows-x64` | native Windows x86_64 | yes |
| `windows-arm64` | Windows arm64, cross-compiled via MSVC | no — deploy to test |

The three "cross" configurations build fine on an ordinary x86_64
machine but produce a binary that can only run on the target
architecture — that's why the test presets below only cover the three
native ones.


## Packaging

Not included here, but the natural next step once the build is stable is
[CPack](https://cmake.org/cmake/help/latest/module/CPack.html) for
producing `.deb`/`.rpm`/`.msi`/zip artifacts per platform — ask if you'd
like that wired in.
