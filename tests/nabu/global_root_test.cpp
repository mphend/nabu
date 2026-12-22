//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//
// Tests for the M2 global root / label-hash layers: DatabaseImp's single,
// database-wide root resolves every label's name to its current head
// Version, and a deleted label's entry is cleared -- leaving no trace in
// the hash layers' files.

#include <filesystem>
#include <set>
#include <string>
#include <vector>

#include <catch2/catch_test_macros.hpp>

#include <nabu/access.h>
#include <nabu/address_resolver.h>
#include <nabu/column_name.h>
#include <nabu/database_imp.h>
#include <nabu/io_op.h>
#include <nabu/label.h>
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

void write(DatabaseImp &db, const std::string &column, int time) {
    RecordVector written(1);
    written[0].setTime(time);
    AccessPtr access = db.createAccess(nabu::mainBranchName(), cor::BigNumberRange::infinity(), eWrite);
    REQUIRE(access->open(5));
    IOOperationPtr iop = access.createIOOperation(cor::BigNumberRange::infinity());
    iop->write(ColumnName(column), written);
    iop->commit();
}

// the database's files, outside .nabu, with what root.head points to
std::set<std::string> files(const std::string &path) {
    std::set<std::string> r;
    for (const auto &entry : std::filesystem::recursive_directory_iterator(path)) {
        const std::string p = entry.path().string();
        if ((p.find("/.nabu") != std::string::npos) || entry.is_directory())
            continue;
        if (entry.path().filename() == "root.head")
            r.insert("root.head -> " + std::filesystem::read_symlink(entry.path()).string());
        else
            r.insert(entry.path().filename().string());
    }
    return r;
}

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


// A removed label or column leaves no empty bucket behind in its hash
// layers, so their files depend only on what they hold now: removing
// what was added restores the very files there were before. Each is done
// twice, once with the collector run between the add and the remove (so
// the earlier files are deleted, then written again) and once without
// (so they are queued, then back in use).
TEST_CASE("removing a label or column restores the files from before it was added",
          "[database][global_root]") {
    TempDatabaseRoot root;
    DatabaseImp db(root.mPath);
    REQUIRE(db.tryCreateNew(AddressResolver::singleDimension({60, 60, 24})));
    write(db, "a", 0);
    db.getGarbage().emptyAll();
    const std::set<std::string> before = files(root.mPath);
    const Version mainBefore = db.lookupGlobalLabel(nabu::mainBranchName());

    for (bool collectBetween : {true, false}) {
        db.createOrReturnBranch("gone");
        if (collectBetween)
            db.getGarbage().emptyAll();
        REQUIRE(db.deleteBranch("gone"));
        db.getGarbage().emptyAll();
        CHECK(files(root.mPath) == before);

        write(db, "b", 0);
        if (collectBetween)
            db.getGarbage().emptyAll();
        {
            nabu::LabelPtr main = db.openLabel(nabu::mainBranchName(), nabu::eWrite, 0);
            main->deleteColumn(ColumnName("b"));
        }
        db.getGarbage().emptyAll();
        CHECK(db.lookupGlobalLabel(nabu::mainBranchName()) == mainBefore);
        CHECK(files(root.mPath) == before);
    }
}
