//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//
// Tests for the M2 global root / label-hash chain: DatabaseImp's single,
// database-wide root resolves every label's name to its current head
// Version, and a deleted label's entry is cleared.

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
using nabu::DatabaseImp;
using nabu::eWrite;
using nabu::IOOperationPtr;
using nabu::Record;
using nabu::RecordVector;
using nabu::Version;

namespace {

// removes the directory tree it names on destruction, so a test's temp
// database is cleaned up even if an assertion fails partway through
struct TempDatabaseRoot {
    std::string mPath;
    TempDatabaseRoot() : mPath("/tmp/nabu_global_root_test_" + muuid::uuid::random().string()) {}
    ~TempDatabaseRoot() { std::filesystem::remove_all(mPath); }
};

}


TEST_CASE("DatabaseImp's global root resolves every label to its current head Version",
          "[database][global_root]") {
    TempDatabaseRoot root;
    DatabaseImp db(root.mPath);

    std::vector<unsigned int> periods = {60, 60, 24};
    REQUIRE(db.tryCreateNew(AddressResolver::singleDimension(periods)));

    // 'main' is created by tryCreateNew() itself
    auto [isNewMain, main] = db.getBranch(nabu::mainBranchName());
    REQUIRE(main);
    CHECK(db.lookupGlobalLabel(nabu::mainBranchName()) == main->getVersion());

    nabu::LabelPtr branchB = db.createOrReturnBranch("branchB");
    {
        // released before deleteBranch() below, which waits for every
        // open of the branch to close
        nabu::LabelPtr branchA = db.createOrReturnBranch("branchA");
        CHECK(db.lookupGlobalLabel("branchA") == branchA->getVersion());
    }
    CHECK(db.lookupGlobalLabel("branchB") == branchB->getVersion());

    // a name that was never created resolves to an invalid Version
    CHECK_FALSE(db.lookupGlobalLabel("no_such_label").valid());

    // deleting a branch clears its entry in the global root
    REQUIRE(db.deleteBranch("branchA"));
    CHECK_FALSE(db.lookupGlobalLabel("branchA").valid());

    // the untouched branch's entry is unaffected
    CHECK(db.lookupGlobalLabel("branchB") == branchB->getVersion());
}


TEST_CASE("DatabaseImp's global root resolves a tag to its current head Version",
          "[database][global_root]") {
    TempDatabaseRoot root;
    DatabaseImp db(root.mPath);

    std::vector<unsigned int> periods = {60, 60, 24};
    REQUIRE(db.tryCreateNew(AddressResolver::singleDimension(periods)));

    auto [isNewMain, main] = db.getBranch(nabu::mainBranchName());
    REQUIRE(main);

    // a tag of an empty branch is refused -- write a record first
    {
        RecordVector written(1);
        written[0].setTime(0);
        AccessPtr access = db.createAccess(nabu::mainBranchName(), cor::BigNumberRange::infinity(), eWrite);
        REQUIRE(access->open(5));
        IOOperationPtr iop = access.createIOOperation(cor::BigNumberRange::infinity());
        iop->write(ColumnName("col"), written);
        iop->commit();
    }

    {
        // released before deleteTag() below, which waits for every open
        // of the tag to close
        auto [isNewTag, tag] = db.createTagOfBranchHead("snap1", nabu::mainBranchName(), false);
        REQUIRE(tag);
        CHECK(db.lookupGlobalLabel("snap1") == tag->getVersion());
    }

    REQUIRE(db.deleteTag("snap1"));
    CHECK_FALSE(db.lookupGlobalLabel("snap1").valid());
}
