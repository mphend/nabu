//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//
// Tests for time-limited tags: each tag creator, given limits, tags its
// own source (a version, a tag, or a branch's head) with the data outside
// the (closed) limits removed, and leaves no temporary branch behind.

#include <filesystem>
#include <string>
#include <vector>

#include <catch2/catch_test_macros.hpp>

#include <nabu/access.h>
#include <nabu/address_resolver.h>
#include <nabu/cache.h>
#include <nabu/column_hash_map.h>
#include <nabu/column_name.h>
#include <nabu/database_imp.h>
#include <nabu/io_op.h>
#include <nabu/label.h>
#include <nabu/metadata_table.h>
#include <nabu/record.h>

#include <mcor/muuid.h>

using nabu::AccessPtr;
using nabu::AddressResolver;
using nabu::ColumnName;
using nabu::DatabaseImp;
using nabu::eRead;
using nabu::eWrite;
using nabu::IOOperationPtr;
using nabu::LabelPtr;
using nabu::RecordVector;

namespace {

struct TempDatabaseRoot {
    std::string mPath;
    TempDatabaseRoot() : mPath("/tmp/nabu_limited_tag_test_" + muuid::uuid::random().string()) {}
    ~TempDatabaseRoot() { std::filesystem::remove_all(mPath); }
};

// exposes every label, temporary ones included, both in memory and as
// persisted in the global root
struct TestDatabase : public DatabaseImp {
    using DatabaseImp::DatabaseImp;
    ~TestDatabase() { shutdown(); }

    std::vector<std::string> tableLabels() {
        cor::ObjectLocker ol(mLabelTableMutex, "tableLabels");
        std::vector<std::string> r;
        for (auto &kv : mLabelStateTable)
            r.push_back(kv.first);
        return r;
    }

    std::vector<std::string> globalRootLabels() {
        nabu::NodeAddress ta(nabu::ChunkRow(), mGlobalRootVersion);
        ta.setLayer(AddressResolver::globalRootLayer());
        ta.setKind(nabu::AddressKind::eGeneric);
        nabu::MetaDataTable root = nabu::Cache::get().find(*this, ta);
        std::vector<nabu::DirectoryEntry> entries;
        root->rootEnumerateLabels(*this, entries);
        std::vector<std::string> r;
        for (const nabu::DirectoryEntry &e : entries)
            r.push_back(e.mName);
        return r;
    }
};

const ColumnName kColumn("c");

// replaces all of 'branchName' with one record at each of 'times'
void writeTimes(DatabaseImp &db, const std::string &branchName, const std::vector<int> &times) {
    RecordVector records;
    for (int t : times) {
        records.emplace_back();
        records.back().setTime(t);
    }
    AccessPtr access = db.createAccess(branchName, cor::BigNumberRange::infinity(), eWrite);
    REQUIRE(access->open(5));
    IOOperationPtr iop = access.createIOOperation(cor::BigNumberRange::infinity());
    iop->write(kColumn, records);
    iop->commit();
}

std::vector<double> readTimes(AccessPtr access) {
    REQUIRE(access->open(5));
    IOOperationPtr iop = access.createIOOperation(cor::BigNumberRange::infinity());
    RecordVector records;
    iop->read(kColumn, records);
    std::vector<double> r;
    for (const nabu::Record &rec : records)
        r.push_back(double(rec.getTime()));
    return r;
}

std::vector<double> tagTimes(DatabaseImp &db, const std::string &tagName) {
    return readTimes(db.createTagAccess(tagName, cor::BigNumberRange::infinity()));
}

std::vector<double> branchTimes(DatabaseImp &db, const std::string &branchName) {
    return readTimes(db.createAccess(branchName, cor::BigNumberRange::infinity(), eRead));
}

cor::TimeRange limits(int first, int final) {
    return cor::TimeRange(cor::Time(BigNumber(double(first))), cor::Time(BigNumber(double(final))));
}

}


TEST_CASE("a time-limited tag of an earlier version holds that version within its limits", "[limited_tag]") {
    TempDatabaseRoot root;
    TestDatabase db(root.mPath);
    REQUIRE(db.tryCreateNew(AddressResolver::singleDimension({60, 60, 24})));

    writeTimes(db, nabu::mainBranchName(), {1, 2, 3, 4, 5, 6, 7, 8});
    REQUIRE(db.createTagOfBranchHead("before", nabu::mainBranchName(), false).second);
    // main moves on; the tag must be of 'before', not of main's head
    writeTimes(db, nabu::mainBranchName(), {100});

    auto [isNew, tag] = db.createTagFromTag("t", "before", false, limits(3, 6));
    REQUIRE(isNew);
    REQUIRE(tag);
    tag.reset();
    REQUIRE(db.deleteTag("before"));

    CHECK(tagTimes(db, "t") == std::vector<double>{3, 4, 5, 6});
    CHECK(branchTimes(db, nabu::mainBranchName()) == std::vector<double>{100});
    CHECK(db.tableLabels() == std::vector<std::string>{nabu::mainBranchName(), "t"});
    CHECK(db.globalRootLabels().size() == 2);
}


TEST_CASE("a time-limited tag of a branch's head holds that branch within its limits", "[limited_tag]") {
    TempDatabaseRoot root;
    TestDatabase db(root.mPath);
    REQUIRE(db.tryCreateNew(AddressResolver::singleDimension({60, 60, 24})));

    writeTimes(db, nabu::mainBranchName(), {100});
    REQUIRE(db.createOrReturnBranch("b"));
    writeTimes(db, "b", {1, 2, 3, 4, 5, 6, 7, 8});

    auto [isNew, tag] = db.createTagOfBranchHead("t", "b", false, limits(2, 5));
    REQUIRE(isNew);
    REQUIRE(tag);
    tag.reset();

    CHECK(tagTimes(db, "t") == std::vector<double>{2, 3, 4, 5});
    CHECK(branchTimes(db, "b") == std::vector<double>{1, 2, 3, 4, 5, 6, 7, 8});
    CHECK(db.tableLabels().size() == 3);
    CHECK(db.globalRootLabels().size() == 3);
}


TEST_CASE("a time-limited tag of a tag holds the source tag within open-ended limits", "[limited_tag]") {
    TempDatabaseRoot root;
    TestDatabase db(root.mPath);
    REQUIRE(db.tryCreateNew(AddressResolver::singleDimension({60, 60, 24})));

    writeTimes(db, nabu::mainBranchName(), {1, 2, 3, 4, 5, 6, 7, 8});
    REQUIRE(db.createTagOfBranchHead("source", nabu::mainBranchName(), false).second);

    cor::TimeRange fromFour(cor::Time(BigNumber(4.0)), cor::Time::positiveInf());
    auto [isNew, tag] = db.createTagFromTag("t", "source", false, fromFour);
    REQUIRE(isNew);
    REQUIRE(tag);
    tag.reset();

    CHECK(tagTimes(db, "t") == std::vector<double>{4, 5, 6, 7, 8});
    CHECK(tagTimes(db, "source") == std::vector<double>{1, 2, 3, 4, 5, 6, 7, 8});
    CHECK(db.tableLabels().size() == 3);
    CHECK(db.globalRootLabels().size() == 3);
}
