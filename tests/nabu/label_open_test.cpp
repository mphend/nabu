//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//
// Tests for M6's opened Labels: each open of a label is its own Label
// object with its own handle, holding the label's existence lock in its
// open mode (read: shared; write: exclusive) for its lifetime. Accesses
// are children of the open they were created from, and a removed label
// is erased only when its write open is destroyed.

#include <atomic>
#include <chrono>
#include <filesystem>
#include <set>
#include <string>
#include <thread>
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
#include <mcor/resource_cache.h>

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

// removes the directory tree it names on destruction, so a test's temp
// database is cleaned up even if an assertion fails partway through
struct TempDatabaseRoot {
    std::string mPath;
    TempDatabaseRoot() : mPath("/tmp/nabu_label_open_test_" + muuid::uuid::random().string()) {}
    ~TempDatabaseRoot() { std::filesystem::remove_all(mPath); }
};

void createDatabase(DatabaseImp& db) {
    std::vector<unsigned int> periods = {60, 60, 24};
    REQUIRE(db.tryCreateNew(AddressResolver::singleDimension(periods)));
}

// writes one record to 'column' of 'branchName', creating the column
void writeRecord(DatabaseImp& db, const std::string& branchName, const std::string& column) {
    RecordVector written(1);
    written[0].setTime(0);
    AccessPtr access = db.createAccess(branchName, cor::BigNumberRange::infinity(), eWrite);
    REQUIRE(access);
    REQUIRE(access->open(5));
    IOOperationPtr iop = access.createIOOperation(cor::BigNumberRange::infinity());
    iop->write(ColumnName(column), written);
    iop->commit();
}

// non-blocking timeout, per the cor::RWLock::writeLock(int) convention
const int kNoWait = -1;

}


TEST_CASE("each open of a label has its own handle, and read opens coexist", "[label_open]") {
    TempDatabaseRoot root;
    DatabaseImp db(root.mPath);
    createDatabase(db);
    db.createOrReturnBranch("b");

    LabelPtr first = db.openLabel("b", eRead, kNoWait);
    LabelPtr second = db.openLabel("b", eRead, kNoWait);
    REQUIRE(first);
    REQUIRE(second);
    CHECK(first->getHandle().string() != second->getHandle().string());
    CHECK(first->getMode() == eRead);
    CHECK_FALSE(first->isWriteOpen());

    CHECK_FALSE(db.openLabel("no_such_label", eRead, kNoWait));
}


TEST_CASE("a write open excludes every other open, read or write", "[label_open]") {
    TempDatabaseRoot root;
    DatabaseImp db(root.mPath);
    createDatabase(db);
    db.createOrReturnBranch("b");

    {
        LabelPtr reader = db.openLabel("b", eRead, kNoWait);
        REQUIRE(reader);
        CHECK_FALSE(db.openLabel("b", eWrite, kNoWait));
        // a positive timeout waits, then gives up
        CHECK_FALSE(db.openLabel("b", eWrite, 1));
    }

    LabelPtr writer = db.openLabel("b", eWrite, kNoWait);
    REQUIRE(writer);
    CHECK(writer->isWriteOpen());
    CHECK_FALSE(db.openLabel("b", eRead, kNoWait));
    CHECK_FALSE(db.openLabel("b", eWrite, kNoWait));

    writer.reset();
    CHECK(db.openLabel("b", eRead, kNoWait));
}


TEST_CASE("deleting a label that is held open times out and leaves it intact", "[label_open]") {
    TempDatabaseRoot root;
    DatabaseImp db(root.mPath);
    createDatabase(db);

    {
        LabelPtr held = db.createOrReturnBranch("b");
        REQUIRE(held);
        CHECK_FALSE(db.deleteBranch("b", kNoWait));
        CHECK_FALSE(db.deleteBranch("b", 1));
        CHECK(held->getLiteral() == "b");
    }
    auto [isNew, stillThere] = db.getBranch("b");
    CHECK(stillThere);
    stillThere.reset();

    CHECK(db.deleteBranch("b", kNoWait));
    auto [isNew2, gone] = db.getBranch("b");
    CHECK_FALSE(gone);
}


TEST_CASE("remove() needs a write open, and erases the label when that open is destroyed",
          "[label_open]") {
    TempDatabaseRoot root;
    DatabaseImp db(root.mPath);
    createDatabase(db);
    db.createOrReturnBranch("b");

    {
        LabelPtr reader = db.openLabel("b", eRead);
        REQUIRE(reader);
        CHECK_THROWS(reader->remove());
    }

    LabelPtr writer = db.openLabel("b", eWrite);
    REQUIRE(writer);
    writer->remove();

    // nothing is erased yet: the write open still exists
    std::set<std::string> branches;
    db.getBranches(branches);
    CHECK(branches.count("b") == 1);

    writer.reset();

    db.getBranches(branches);
    CHECK(branches.count("b") == 0);
    CHECK_FALSE(db.lookupGlobalLabel("b").valid());
    CHECK_FALSE(db.openLabel("b", eRead, kNoWait));

    // the name is free for a brand-new label
    LabelPtr recreated = db.createOrReturnBranch("b");
    CHECK(recreated);
}


TEST_CASE("a failed creation leaves no trace of the label", "[label_open]") {
    TempDatabaseRoot root;
    DatabaseImp db(root.mPath);
    createDatabase(db);

    CHECK_THROWS(db.createOrReturnBranch("b", "no_such_origin"));
    CHECK_FALSE(db.openLabel("b", eRead, kNoWait));
    CHECK_FALSE(db.lookupGlobalLabel("b").valid());
    std::set<std::string> branches;
    db.getBranches(branches);
    CHECK(branches.count("b") == 0);

    CHECK_THROWS(db.createBranchFromTag("c", "no_such_tag"));
    CHECK_FALSE(db.openLabel("c", eRead, kNoWait));

    // a branch can't be its own origin (and must not wait on itself)
    CHECK_THROWS(db.createOrReturnBranch("d", "d"));
    CHECK_FALSE(db.openLabel("d", eRead, kNoWait));

    // the names are free for brand-new labels
    CHECK(db.createOrReturnBranch("b"));
    CHECK(db.openLabel("b", eRead, kNoWait));
}


// Nothing but the collector's lockout, which a sync holds, keeps a
// version given by number from being deleted while a label is moved or
// tagged to it.
TEST_CASE("moving a branch or tagging a version by number needs collection disabled", "[label_open]") {
    TempDatabaseRoot root;
    DatabaseImp db(root.mPath);
    createDatabase(db);
    writeRecord(db, nabu::mainBranchName(), "col");
    nabu::Version version = db.openLabel(nabu::mainBranchName())->getVersion();
    REQUIRE(version.valid());
    db.createOrReturnBranch("b");

    {
        LabelPtr b = db.openLabel("b", eRead, kNoWait);
        REQUIRE(b);
        CHECK_THROWS(b->moveHead(version));
    }
    CHECK_THROWS(db.createTagAtVersion("t", version, false));
    CHECK_FALSE(db.openLabel("t"));

    db.getGarbage().lock("test");
    {
        LabelPtr b = db.openLabel("b", eRead, kNoWait);
        REQUIRE(b);
        b->moveHead(version);
    }
    CHECK(db.createTagAtVersion("t", version, false).first);
    db.getGarbage().unlock("test");

    CHECK(db.openLabel("b")->getVersion() == version);
    CHECK(db.openLabel("t")->getVersion() == version);
}


TEST_CASE("the main branch cannot be removed", "[label_open]") {
    TempDatabaseRoot root;
    DatabaseImp db(root.mPath);
    createDatabase(db);

    LabelPtr main = db.openLabel(nabu::mainBranchName(), eWrite);
    REQUIRE(main);
    CHECK_THROWS(main->remove());
}


TEST_CASE("an Access keeps the open it was created from alive", "[label_open]") {
    TempDatabaseRoot root;
    DatabaseImp db(root.mPath);
    createDatabase(db);
    db.createOrReturnBranch("b");

    LabelPtr writer = db.openLabel("b", eWrite);
    REQUIRE(writer);
    writer->remove();
    AccessPtr access = writer->createAccess(cor::BigNumberRange::infinity(), eRead);
    REQUIRE(access);

    // the caller's own reference is gone, but the Access still holds the
    // open -- so the label is neither erased nor openable by anyone else
    writer.reset();
    std::set<std::string> branches;
    db.getBranches(branches);
    CHECK(branches.count("b") == 1);
    CHECK_FALSE(db.openLabel("b", eRead, kNoWait));

    access.reset();
    db.getBranches(branches);
    CHECK(branches.count("b") == 0);
}


TEST_CASE("an open's child keys are the handles of its live Accesses", "[label_open]") {
    TempDatabaseRoot root;
    DatabaseImp db(root.mPath);
    createDatabase(db);

    LabelPtr main = db.openLabel(nabu::mainBranchName());
    REQUIRE(main);

    AccessPtr a1 = main->createAccess(cor::BigNumberRange::infinity(), eRead);
    AccessPtr a2 = main->createAccess(cor::BigNumberRange::infinity(), eRead);

    std::set<std::string> keys;
    main->getChildKeys(keys);
    CHECK(keys == std::set<std::string>{a1->getHandle().string(), a2->getHandle().string()});

    a1.reset();
    keys.clear();
    main->getChildKeys(keys);
    CHECK(keys == std::set<std::string>{a2->getHandle().string()});
}


TEST_CASE("deleteColumn() needs a write open", "[label_open]") {
    TempDatabaseRoot root;
    DatabaseImp db(root.mPath);
    createDatabase(db);
    writeRecord(db, nabu::mainBranchName(), "col");

    LabelPtr reader = db.openLabel(nabu::mainBranchName(), eRead);
    REQUIRE(reader);
    CHECK(reader->hasColumn(ColumnName("col")));
    CHECK_THROWS(reader->deleteColumn(ColumnName("col")));
    CHECK(reader->hasColumn(ColumnName("col")));
}


TEST_CASE("deleteColumn() on a write open removes the column", "[label_open]") {
    TempDatabaseRoot root;
    DatabaseImp db(root.mPath);
    createDatabase(db);
    writeRecord(db, nabu::mainBranchName(), "col");
    writeRecord(db, nabu::mainBranchName(), "other");

    LabelPtr writer = db.openLabel(nabu::mainBranchName(), eWrite);
    REQUIRE(writer);
    writer->deleteColumn(ColumnName("col"));
    CHECK_FALSE(writer->hasColumn(ColumnName("col")));
    CHECK(writer->hasColumn(ColumnName("other")));
}


TEST_CASE("a tag access must be read-only", "[label_open]") {
    TempDatabaseRoot root;
    DatabaseImp db(root.mPath);
    createDatabase(db);
    writeRecord(db, nabu::mainBranchName(), "col");

    auto [isNew, tag] = db.createTagOfBranchHead("t", nabu::mainBranchName(), false);
    REQUIRE(tag);
    CHECK(tag->isTag());
    CHECK_THROWS(tag->createAccess(cor::BigNumberRange::infinity(), eWrite));
    CHECK(tag->createAccess(cor::BigNumberRange::infinity(), eRead));
}


// the server's arrangement: opens cached by handle, as the parent of the
// cache holding their Accesses
TEST_CASE("evicting a cached open removes its Accesses and releases its lock", "[label_open]") {
    TempDatabaseRoot root;
    DatabaseImp db(root.mPath);
    createDatabase(db);
    db.createOrReturnBranch("b");

    cor::ResourceCache<LabelPtr> labelCache("Label", 60);
    cor::ResourceCache<AccessPtr> accessCache("Access", 60);

    std::string labelHandle;
    std::string accessHandle;
    {
        LabelPtr label = db.openLabel("b", eRead);
        REQUIRE(label);
        labelHandle = label->getHandle().string();
        labelCache.put(labelHandle, label, "", nullptr, &accessCache);

        AccessPtr access = label->createAccess(cor::BigNumberRange::infinity(), eRead);
        accessHandle = access->getHandle().string();
        accessCache.put(accessHandle, access, labelHandle, &labelCache, nullptr);
    }

    std::vector<cor::ResourceAccessor<AccessPtr>> cachedAccesses;
    accessCache.getAll(cachedAccesses);
    CHECK(cachedAccesses.size() == 1);
    cachedAccesses.clear();
    CHECK_FALSE(db.openLabel("b", eWrite, kNoWait));

    labelCache.remove(labelHandle);

    accessCache.getAll(cachedAccesses);
    CHECK(cachedAccesses.empty());
    CHECK(db.openLabel("b", eWrite, kNoWait));
}


// Each round has several threads create the same tag at once, through all
// three tag creators. The losers of the race to claim the name must open
// the winner's tag rather than throw.
TEST_CASE("concurrent creators of the same tag all get the one tag", "[label_open]") {
    TempDatabaseRoot root;
    DatabaseImp db(root.mPath);
    createDatabase(db);
    writeRecord(db, nabu::mainBranchName(), "c");

    LabelPtr source = db.createTagOfBranchHead("source", nabu::mainBranchName(), false).second;
    REQUIRE(source);
    const nabu::Version version = source->getVersion();

    // createTagAtVersion() is for a sync, which holds collection off
    db.getGarbage().lock("test");

    const int kThreads = 8;
    const int kRounds = 20;
    for (int round = 0; round < kRounds; round++) {
        for (int creator = 0; creator < 3; creator++) {
            const std::string tagName = "t" + std::to_string(round) + "_" + std::to_string(creator);

            std::atomic<int> created{0};
            std::atomic<int> failures{0};
            std::vector<LabelPtr> results(kThreads);
            std::vector<std::thread> threads;
            for (int t = 0; t < kThreads; t++) {
                threads.emplace_back([&, t]() {
                    try {
                        std::pair<bool, LabelPtr> r;
                        if (creator == 0)
                            r = db.createTagOfBranchHead(tagName, nabu::mainBranchName(), false);
                        else if (creator == 1)
                            r = db.createTagAtVersion(tagName, version, false);
                        else
                            r = db.createTagFromTag(tagName, "source", false);
                        if (r.first)
                            created++;
                        results[t] = r.second;
                    } catch (const std::exception& err) {
                        printf("creator %d of '%s' threw: %s\n", t, tagName.c_str(), err.what());
                        failures++;
                    }
                });
            }
            for (std::thread& t : threads)
                t.join();

            INFO("tag " << tagName);
            REQUIRE(failures == 0);
            REQUIRE(created == 1);
            for (const LabelPtr& r : results) {
                REQUIRE(r);
                REQUIRE(r->isTag());
                REQUIRE(r->getVersion() == version);
            }
        }
    }
    db.getGarbage().unlock("test");
}


// The branch counterpart of the test above: losers of the race to claim
// the name open the winner's branch, once it is built.
TEST_CASE("concurrent creators of the same branch all get the one branch", "[label_open]") {
    TempDatabaseRoot root;
    DatabaseImp db(root.mPath);
    createDatabase(db);
    writeRecord(db, nabu::mainBranchName(), "c");

    LabelPtr source = db.createTagOfBranchHead("source", nabu::mainBranchName(), false).second;
    REQUIRE(source);
    const nabu::Version version = source->getVersion();

    const int kThreads = 8;
    const int kRounds = 20;
    for (int round = 0; round < kRounds; round++) {
        for (int creator = 0; creator < 2; creator++) {
            const std::string branchName = "b" + std::to_string(round) + "_" + std::to_string(creator);

            std::atomic<int> failures{0};
            std::vector<LabelPtr> results(kThreads);
            std::vector<std::thread> threads;
            for (int t = 0; t < kThreads; t++) {
                threads.emplace_back([&, t]() {
                    try {
                        if (creator == 0)
                            results[t] = db.createOrReturnBranch(branchName);
                        else
                            results[t] = db.createBranchFromTag(branchName, "source");
                    } catch (const std::exception& err) {
                        printf("creator %d of '%s' threw: %s\n", t, branchName.c_str(), err.what());
                        failures++;
                    }
                });
            }
            for (std::thread& t : threads)
                t.join();

            INFO("branch " << branchName);
            REQUIRE(failures == 0);
            for (const LabelPtr& r : results) {
                REQUIRE(r);
                REQUIRE(r->isBranch());
                REQUIRE(r->getVersion() == version);
            }
        }
    }
}


// Each branch creator persists the new branch into the global root, so it
// survives a restart at the version it was created at.
TEST_CASE("a branch made by any creator survives a restart", "[label_open]") {
    TempDatabaseRoot root;
    nabu::Version version;
    {
        DatabaseImp db(root.mPath);
        createDatabase(db);
        writeRecord(db, nabu::mainBranchName(), "c");

        LabelPtr tag = db.createTagOfBranchHead("t", nabu::mainBranchName(), false).second;
        REQUIRE(tag);
        version = tag->getVersion();

        REQUIRE(db.createOrReturnBranch("fromMain"));
        REQUIRE(db.createBranchFromTag("fromTag", "t"));
    }

    DatabaseImp db(root.mPath);
    db.initialize();
    for (const std::string name : {"fromMain", "fromTag"}) {
        INFO("branch " << name);
        CHECK(db.lookupGlobalLabel(name) == version);
        LabelPtr branch = db.openLabel(name);
        REQUIRE(branch);
        CHECK(branch->isBranch());
        CHECK(branch->getVersion() == version);
    }
}
