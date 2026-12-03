//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//
// Tests for the M3 column-hash chain directory: a column's name/id/scheme
// is discoverable from the tree alone (no on-disk ColumnTable glob), and
// survives a process restart; a new branch/tag created locally from
// another inherits its column directory without an explicit copy.

#include <filesystem>
#include <string>
#include <vector>

#include <catch2/catch_test_macros.hpp>

#include <nabu/access.h>
#include <nabu/address_resolver.h>
#include <nabu/column_name.h>
#include <nabu/database_imp.h>
#include <nabu/io_op.h>
#include <nabu/record.h>

#include <mcor/muuid.h>

using nabu::AccessPtr;
using nabu::AddressResolver;
using nabu::ColumnName;
using nabu::ColumnTable;
using nabu::DatabaseImp;
using nabu::eWrite;
using nabu::IOOperationPtr;
using nabu::RecordVector;

namespace {

struct TempDatabaseRoot {
    std::string mPath;
    TempDatabaseRoot() : mPath("/tmp/nabu_column_directory_test_" + muuid::uuid::random().string()) {}
    ~TempDatabaseRoot() { std::filesystem::remove_all(mPath); }
};

void writeOneRecord(DatabaseImp &db, const std::string &branchName, const ColumnName &column) {
    RecordVector written(1);
    written[0].setTime(0);
    AccessPtr access = db.createAccess(branchName, cor::BigNumberRange::infinity(), eWrite);
    REQUIRE(access->open(5));
    IOOperationPtr iop = access.createIOOperation(cor::BigNumberRange::infinity());
    iop->write(column, written);
    iop->commit();
}

}


TEST_CASE("a column's directory entry survives a process restart with no on-disk glob",
          "[database][column_directory]") {
    TempDatabaseRoot root;

    {
        DatabaseImp db(root.mPath);
        std::vector<unsigned int> periods = {60, 60, 24};
        REQUIRE(db.tryCreateNew(AddressResolver::singleDimension(periods)));

        writeOneRecord(db, nabu::mainBranchName(), ColumnName("alpha"));
        writeOneRecord(db, nabu::mainBranchName(), ColumnName("beta"));
    }

    // no on-disk column-alias JSON glob of any kind should exist anywhere
    // under the database root
    size_t jsonGlobCount = 0;
    for (const auto &entry : std::filesystem::recursive_directory_iterator(root.mPath)) {
        if (entry.path().extension() == ".json")
            jsonGlobCount++;
    }
    CHECK(jsonGlobCount == 0);

    // a brand-new DatabaseImp instance (simulating a process restart) must
    // rediscover both columns, with their schemes, purely from the tree
    DatabaseImp db2(root.mPath);
    db2.initialize();

    auto [isNew, main] = db2.getBranch(nabu::mainBranchName());
    REQUIRE(main);

    ColumnTable columns(nullptr);
    main->getColumns(columns);

    CHECK(columns.find(ColumnName("alpha")) != columns.end());
    CHECK(columns.find(ColumnName("beta")) != columns.end());
    REQUIRE(columns.size() == 2);
}


TEST_CASE("a branch created locally from another inherits its column directory",
          "[database][column_directory]") {
    TempDatabaseRoot root;
    DatabaseImp db(root.mPath);

    std::vector<unsigned int> periods = {60, 60, 24};
    REQUIRE(db.tryCreateNew(AddressResolver::singleDimension(periods)));

    writeOneRecord(db, nabu::mainBranchName(), ColumnName("gamma"));

    nabu::LabelPtr branchA = db.createOrReturnBranch("branchA");

    ColumnTable columns(nullptr);
    branchA->getColumns(columns);
    CHECK(columns.find(ColumnName("gamma")) != columns.end());
    REQUIRE(columns.size() == 1);
}
