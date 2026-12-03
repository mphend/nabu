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

    written.persist(f.mPath, 3, 1, "");

    MetaDataMapImp read;
    read.load(f.mPath, 3, 1, "");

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
    written.persist(f.mPath, 0, 1, "");

    MetaDataMapImp read;
    read.load(f.mPath, 0, 1, "");

    CHECK(read.size() == 0);
}


TEST_CASE("MetaDataMapImp persists a format version of 1", "[metadata_map]") {
    TempFile f;

    MetaDataMapImp written;
    written[1] = MetaData(ChunkRow(), randomVersion());
    written.persist(f.mPath, 0, 1, "");

    std::ifstream ifs(f.mPath);
    std::string magic;
    int version = -1;
    ifs >> magic >> version;

    REQUIRE(ifs.good());
    CHECK(magic == "aeieo");
    CHECK(version == 1);
}


TEST_CASE("MetaDataMapImp::load() rejects a depth that doesn't match what was persisted", "[metadata_map]") {
    TempFile f;

    // an empty table at depth 2 and an empty table at depth 5 are the
    // degenerate case the depth field exists to tell apart -- same
    // (empty) content, different chains/roots. Without folding depth into
    // the hash/checksum, these would be indistinguishable, which is
    // exactly the bug this field fixes (see metadata_map.cpp's hash()).
    MetaDataMapImp written;
    written.persist(f.mPath, 2, 1, "");

    MetaDataMapImp read;
    CHECK_THROWS_AS(read.load(f.mPath, 5, 1, ""), cor::Exception);

    MetaDataMapImp readOk;
    CHECK_NOTHROW(readOk.load(f.mPath, 2, 1, ""));
}


TEST_CASE("MetaDataMapImp::load() rejects a kind that doesn't match what was persisted", "[metadata_map]") {
    TempFile f;

    // an empty generic node and an empty directory leaf at the same depth
    // are the degenerate case the kind field exists to tell apart -- same
    // (empty) content, same depth, different (incompatible) formats.
    MetaDataMapImp written;
    written.persist(f.mPath, 2, 1, "");

    MetaDataMapImp read;
    CHECK_THROWS_AS(read.load(f.mPath, 2, 2, ""), cor::Exception);

    MetaDataMapImp readOk;
    CHECK_NOTHROW(readOk.load(f.mPath, 2, 1, ""));
}


TEST_CASE("MetaDataMapImp::load() rejects a column that doesn't match what was persisted", "[metadata_map]") {
    TempFile f;

    // two different columns' nodes, empty, at the same depth, are the
    // degenerate case the column field exists to tell apart now that
    // FileNamer no longer segregates files by column (see
    // NodeAddress::getColumn()'s comment).
    MetaDataMapImp written;
    written.persist(f.mPath, 2, 1, "columnA");

    MetaDataMapImp read;
    CHECK_THROWS_AS(read.load(f.mPath, 2, 1, "columnB"), cor::Exception);

    MetaDataMapImp readOk;
    CHECK_NOTHROW(readOk.load(f.mPath, 2, 1, "columnA"));
}


TEST_CASE("MetaDataMapImp::load() detects a corrupted checksum", "[metadata_map]") {
    TempFile f;

    MetaDataMapImp written;
    written[1] = MetaData(ChunkRow(), randomVersion());
    written[2] = MetaData(ChunkRow(), randomVersion());
    written.persist(f.mPath, 4, 1, "");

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
    CHECK_THROWS_AS(strict.load(f.mPath, 4, 1, ""), cor::Exception);

    MetaDataMapImp permissive;
    size_t recoveredDepth = 0;
    size_t recoveredKind = 0;
    std::string recoveredColumn;
    CHECK_NOTHROW(permissive.loadPermissive(f.mPath, recoveredDepth, recoveredKind, recoveredColumn));
    CHECK(permissive.size() == 2);
    CHECK(recoveredDepth == 4);
    CHECK(recoveredKind == 1);
    CHECK(recoveredColumn.empty());
}


TEST_CASE("MetaDataMapImp::loadDocument() / persistDocument() round-trip a string", "[metadata_map]") {
    MetaDataMapImp written;
    written[5] = MetaData(ChunkRow(), randomVersion());
    written[7] = MetaData(ChunkRow(), randomVersion());

    std::string document;
    written.persistDocument(document, 1, 1, "");

    MetaDataMapImp read;
    read.loadDocument(document, 1, 1, "");

    REQUIRE(read.size() == written.size());
    CHECK(read[5] == written[5]);
    CHECK(read[7] == written[7]);
}
