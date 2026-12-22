//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//
// Tests for nabu/column_hash_map's DirectoryImp/DirectoryEntry -- the
// unified hash-keyed directory leaf format shared by the column-hash
// layers and the label-hash layers (M4's collapse of ColumnDirectoryImp and
// ColumnHashMapImp into one format).

#include <cstring>
#include <fstream>
#include <string>

#include <catch2/catch_test_macros.hpp>

#include <nabu/column_hash_map.h>
#include <nabu/metadata_map.h>
#include <nabu/version.h>

#include <mcor/hash_md5.h>
#include <mcor/mexception.h>
#include <mcor/mfile.h>
#include <mcor/muuid.h>
#include <openssl/evp.h>

using nabu::DirectoryEntry;
using nabu::DirectoryImp;
using nabu::MetaDataMapImp;
using nabu::Version;

namespace {

struct TempFile {
    std::string mPath;
    TempFile() : mPath("/tmp/nabu_directory_test_" + muuid::uuid::random().string() + ".met") {}
    ~TempFile() { cor::filesystem::remove(mPath); }
};

Version randomVersion() {
    return Version(muuid::uuid::random());
}

cor::HashValue hashOf(const std::string &s) {
    return cor::Hash::of(s);
}

DirectoryEntry makeEntry(const std::string &name) {
    DirectoryEntry e;
    e.mName = name;
    e.mVersion = randomVersion();
    e.mPolicy["kind"] = "test";
    return e;
}

}


TEST_CASE("DirectoryImp::persist() / load() round-trips entries through a file", "[directory]") {
    TempFile f;

    DirectoryImp written;
    written[hashOf("alpha")] = makeEntry("alpha");
    written[hashOf("beta")] = makeEntry("beta");

    written.persist(f.mPath, 0, 2);

    DirectoryImp read;
    read.load(f.mPath, 0, 2);

    REQUIRE(read.size() == written.size());
    CHECK(read[hashOf("alpha")].mName == "alpha");
    CHECK(read[hashOf("alpha")].mVersion == written[hashOf("alpha")].mVersion);
    CHECK(read[hashOf("alpha")].mPolicy["kind"].asString() == "test");
}


TEST_CASE("DirectoryImp::load() rejects a kind that doesn't match what was persisted", "[directory]") {
    TempFile f;

    // an empty generic (MetaDataMapImp) node and an empty directory leaf
    // at the same depth are exactly the degenerate case the kind field
    // exists to tell apart -- same (empty) content, different,
    // incompatible formats.
    DirectoryImp written;
    written.persist(f.mPath, 3, 2);

    DirectoryImp read;
    CHECK_THROWS_AS(read.load(f.mPath, 3, 1), cor::Exception);

    DirectoryImp readOk;
    CHECK_NOTHROW(readOk.load(f.mPath, 3, 2));
}


TEST_CASE("DirectoryImp::load() rejects a depth that doesn't match what was persisted", "[directory]") {
    TempFile f;

    DirectoryImp written;
    written.persist(f.mPath, 2, 2);

    DirectoryImp read;
    CHECK_THROWS_AS(read.load(f.mPath, 5, 2), cor::Exception);
}


TEST_CASE("an empty generic node and an empty directory leaf at the same depth hash differently",
          "[directory]") {
    // this is the exact degenerate case NodeAddress::AddressKind exists
    // to tell apart: MetaDataMapImp (eGeneric) and DirectoryImp
    // (eDirectory), both still empty, at the same depth -- without kind
    // folded into the hash, these would produce the same Version and
    // collide in Cache and on disk, despite being incompatible formats.
    MetaDataMapImp genericNode;
    DirectoryImp directoryNode;

    unsigned char genericHash[EVP_MAX_MD_SIZE];
    unsigned char directoryHash[EVP_MAX_MD_SIZE];
    genericNode.hash(&genericHash, 2, 1, "");
    directoryNode.hash(&directoryHash, 2, 2);

    CHECK(memcmp(genericHash, directoryHash, EVP_MAX_MD_SIZE) != 0);
}


TEST_CASE("DirectoryImp::loadDocument() / persistDocument() round-trip a string", "[directory]") {
    DirectoryImp written;
    written[hashOf("gamma")] = makeEntry("gamma");

    std::string document;
    written.persistDocument(document, 1, 2);

    DirectoryImp read;
    read.loadDocument(document, 1, 2);

    REQUIRE(read.size() == written.size());
    CHECK(read[hashOf("gamma")].mName == "gamma");
}
