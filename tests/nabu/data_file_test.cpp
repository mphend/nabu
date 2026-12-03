//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//
// Tests for nabu/data_file -- persistence of DataFile (the on-disk record
// container) to and from a file.

#include <cstdio>
#include <string>

#include <catch2/catch_test_macros.hpp>

#include <nabu/data_file.h>
#include <nabu/record.h>

#include <mcor/big_number.h>
#include <mcor/binary.h>
#include <mcor/mexception.h>
#include <mcor/mfile.h>
#include <mcor/mtime.h>
#include <mcor/muuid.h>

using nabu::CompressionType;
using nabu::DataFile;
using nabu::NodeAddress;
using nabu::eIterateBackwards;
using nabu::eIterateForwards;
using nabu::eNoCompression;
using nabu::eZlibCompression;
using nabu::Record;
using nabu::RecordVector;

namespace {

// deletes the file it names on destruction, so a test's temp file is
// cleaned up even if an assertion fails partway through
struct TempFile {
    std::string mPath;
    TempFile() : mPath("/tmp/nabu_data_file_test_" + muuid::uuid::random().string() + ".dat") {}
    ~TempFile() { cor::filesystem::remove(mPath); }
};

RecordVector makeRecords(size_t count, bool withJson = false) {
    RecordVector records(count);
    for (size_t i = 0; i < count; i++) {
        Record r;
        std::string payload = "payload-" + std::to_string(i);
        for (char c : payload)
            r.mData->push_back((unsigned char) c);
        r.setTime(BigNumber((int64_t) i, 0));
        if (withJson)
            r.mDataObject["index"] = (int) i;
        records[i] = r;
    }
    return records;
}

}


TEST_CASE("DataFile::write() / read() round-trips records through a file", "[data_file]") {
    TempFile f;

    SECTION("uncompressed, forward direction") {
        RecordVector written = makeRecords(5);

        DataFile out(f.mPath);
        out.write(written, eIterateForwards, NodeAddress(), eNoCompression);

        DataFile in(f.mPath);
        RecordVector readBack;
        in.read(readBack, eIterateForwards);

        REQUIRE(readBack.size() == written.size());
        for (size_t i = 0; i < written.size(); i++)
            CHECK(readBack[i] == written[i]);
    }

    SECTION("zlib compressed, forward direction") {
        RecordVector written = makeRecords(25, true);

        DataFile out(f.mPath);
        out.write(written, eIterateForwards, NodeAddress(), eZlibCompression);

        DataFile in(f.mPath);
        RecordVector readBack;
        in.read(readBack, eIterateForwards);

        REQUIRE(readBack.size() == written.size());
        for (size_t i = 0; i < written.size(); i++)
            CHECK(readBack[i] == written[i]);
    }

    SECTION("backwards direction: write and read both reversed") {
        RecordVector written = makeRecords(8);
        // write() expects records in the given direction's order; reverse
        // so they are still chronological on disk
        RecordVector reversed(written.size());
        for (size_t i = 0; i < written.size(); i++)
            reversed[i] = written[written.size() - 1 - i];

        DataFile out(f.mPath);
        out.write(reversed, eIterateBackwards, NodeAddress(), eZlibCompression);

        DataFile in(f.mPath);
        RecordVector readBack;
        in.read(readBack, eIterateBackwards);

        REQUIRE(readBack.size() == written.size());
        // read() in eIterateBackwards delivers records latest-first
        for (size_t i = 0; i < written.size(); i++)
            CHECK(readBack[i] == written[written.size() - 1 - i]);
    }

    SECTION("a single record") {
        RecordVector written = makeRecords(1);

        DataFile out(f.mPath);
        out.write(written, eIterateForwards, NodeAddress(), eZlibCompression);

        DataFile in(f.mPath);
        RecordVector readBack;
        in.read(readBack, eIterateForwards);

        REQUIRE(readBack.size() == 1);
        CHECK(readBack[0] == written[0]);
    }
}


TEST_CASE("DataFile persists header fields that readHeaderOnly() can recover without reading records",
         "[data_file]") {
    TempFile f;
    RecordVector written = makeRecords(10);

    DataFile out(f.mPath);
    out.write(written, eIterateForwards, NodeAddress(), eZlibCompression);

    DataFile in(f.mPath);
    in.readHeaderOnly();

    CHECK(in.size() == written.size());
    CHECK(in.getCompressionType() == eZlibCompression);
    CHECK(in.getTimeRange().first() == cor::Time(written.front().getTime()));
    CHECK(in.getTimeRange().final() == cor::Time(written.back().mTimeRange.final()));
}


TEST_CASE("DataFile::write() resets the stored format version to 2", "[data_file]") {
    TempFile f;
    RecordVector written = makeRecords(3);

    DataFile out(f.mPath);
    out.write(written, eIterateForwards, NodeAddress(), eNoCompression);
    CHECK(out.formatVersion() == 2);

    DataFile in(f.mPath);
    in.readHeaderOnly();
    CHECK(in.formatVersion() == 2);
}


TEST_CASE("DataFile::checkIntegrity() validates a freshly written file", "[data_file]") {
    TempFile f;
    RecordVector written = makeRecords(12, true);

    SECTION("uncompressed") {
        DataFile out(f.mPath);
        out.write(written, eIterateForwards, NodeAddress(), eNoCompression);

        DataFile in(f.mPath);
        std::string problem;
        CHECK(in.checkIntegrity(problem));
        CHECK(problem.empty());
    }

    SECTION("compressed") {
        DataFile out(f.mPath);
        out.write(written, eIterateForwards, NodeAddress(), eZlibCompression);

        DataFile in(f.mPath);
        std::string problem;
        CHECK(in.checkIntegrity(problem));
        CHECK(problem.empty());
    }
}


TEST_CASE("DataFile rejects a file whose stored version is not the current one", "[data_file]") {
    TempFile f;
    RecordVector written = makeRecords(2);

    DataFile out(f.mPath);
    out.write(written, eIterateForwards, NodeAddress(), eNoCompression);
    REQUIRE(out.formatVersion() == 2);

    // corrupt just the 2-byte VERSION field (immediately after the 4-byte
    // MAGIC) to a value no longer supported now that old-format support has
    // been removed; everything else in the file is left byte-for-byte valid
    {
        cor::File file(f.mPath, O_WRONLY);
        file.seek(4, SEEK_SET);
        unsigned char bogusVersion[2];
        cor::pack16(bogusVersion, 99);
        file.write((char *) bogusVersion, 2);
    }

    DataFile in(f.mPath);
    CHECK_THROWS_AS(in.readHeaderOnly(), cor::Exception);
}
