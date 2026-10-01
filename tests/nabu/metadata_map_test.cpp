//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//
// Tests for nabu/metadata_map -- persistence of MetaDataMapImp (a
// Chunk-keyed map of MetaData) to and from a file.

#include <cstring>
#include <fstream>
#include <string>

#include <catch2/catch_test_macros.hpp>

#include <nabu/chunk_path.h>
#include <nabu/metadata.h>
#include <nabu/metadata_map.h>
#include <nabu/version.h>

#include <mcor/mexception.h>
#include <mcor/mfile.h>
#include <mcor/muuid.h>

using nabu::Chunk;
using nabu::ChunkRow;
using nabu::MetaData;
using nabu::MetaDataMapImp;
using nabu::Version;

namespace {

// deletes the file it names on destruction, so a test's temp file is
// cleaned up even if an assertion fails partway through
struct TempFile {
    std::string mPath;
    TempFile() : mPath("/tmp/nabu_metadata_map_test_" + muuid::uuid::random().string() + ".met") {}
    ~TempFile() { cor::filesystem::remove(mPath); }
};

Version randomVersion() {
    return Version(muuid::uuid::random());
}

}


TEST_CASE("MetaDataMapImp::persist() / load() round-trips entries through a file", "[metadata_map]") {
    TempFile f;

    // the on-disk format holds only (chunk key, version) per entry --
    // mPath is deliberately not persisted here; MetaDataTableImp::load()
    // reconstructs it afterward from each entry's position in the tree --
    // so only mVersion is expected to survive the round trip
    MetaDataMapImp written;
    for (Chunk c = 0; c < 10; c++)
        written[c] = MetaData(ChunkRow(), randomVersion());

    written.persist(f.mPath);

    MetaDataMapImp read;
    read.load(f.mPath);

    REQUIRE(read.size() == written.size());
    for (Chunk c = 0; c < 10; c++) {
        auto i = read.find(c);
        REQUIRE(i != read.end());
        CHECK(i->second.mVersion == written[c].mVersion);
    }
}


TEST_CASE("MetaDataMapImp::persist() / load() round-trips an empty map", "[metadata_map]") {
    TempFile f;

    MetaDataMapImp written;
    written.persist(f.mPath);

    MetaDataMapImp read;
    read.load(f.mPath);

    CHECK(read.size() == 0);
}


TEST_CASE("MetaDataMapImp persists a format version of 1", "[metadata_map]") {
    TempFile f;

    MetaDataMapImp written;
    written[1] = MetaData(ChunkRow(), randomVersion());
    written.persist(f.mPath);

    std::ifstream ifs(f.mPath);
    std::string magic;
    int version = -1;
    ifs >> magic >> version;

    REQUIRE(ifs.good());
    CHECK(magic == "aeieo");
    CHECK(version == 1);
}


TEST_CASE("MetaDataMapImp::load() detects a corrupted checksum", "[metadata_map]") {
    TempFile f;

    MetaDataMapImp written;
    written[1] = MetaData(ChunkRow(), randomVersion());
    written[2] = MetaData(ChunkRow(), randomVersion());
    written.persist(f.mPath);

    // mutate the final hex digit of the trailing MD5 checksum line to
    // invalidate it without changing the file's length or structure
    {
        std::fstream fs(f.mPath, std::ios::in | std::ios::out | std::ios::binary);
        fs.seekg(-2, std::ios::end); // -1 is the trailing newline
        char c;
        fs.get(c);
        // cycle through the 16 valid hex digits so the result always
        // differs from the original, regardless of what it was
        const char hexDigits[] = "0123456789abcdef";
        const char *where = strchr(hexDigits, c);
        REQUIRE(where != nullptr);
        char replacement = hexDigits[(where - hexDigits + 1) % 16];
        fs.seekp(-2, std::ios::end);
        fs.put(replacement);
    }

    MetaDataMapImp strict;
    CHECK_THROWS_AS(strict.load(f.mPath), cor::Exception);

    MetaDataMapImp permissive;
    CHECK_NOTHROW(permissive.loadPermissive(f.mPath));
    CHECK(permissive.size() == 2);
}


TEST_CASE("MetaDataMapImp::loadDocument() / persistDocument() round-trip a string", "[metadata_map]") {
    MetaDataMapImp written;
    written[5] = MetaData(ChunkRow(), randomVersion());
    written[7] = MetaData(ChunkRow(), randomVersion());

    std::string document;
    written.persistDocument(document);

    MetaDataMapImp read;
    read.loadDocument(document);

    REQUIRE(read.size() == written.size());
    CHECK(read[5] == written[5]);
    CHECK(read[7] == written[7]);
}
