//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//
// Tests that the garbage collector, fed only by garbage intents, deletes
// every file nothing uses while the process runs: cleanOrphans() finds
// nothing left over. (crash_recovery_test.cpp covers a process dying.)

#include <unistd.h>

#include <atomic>
#include <chrono>
#include <filesystem>
#include <fstream>
#include <memory>
#include <string>
#include <thread>
#include <vector>

#include <catch2/catch_test_macros.hpp>

#include <nabu/access.h>
#include <nabu/address_resolver.h>
#include <nabu/database_imp.h>
#include <nabu/filenamer.h>
#include <nabu/garbage.h>
#include <nabu/garbage_intent.h>
#include <nabu/io_op.h>
#include <nabu/label.h>
#include <nabu/label_imp.h>
#include <nabu/label_state.h>
#include <nabu/metadata_table.h>
#include <nabu/record.h>

#include <mcor/muuid.h>

using nabu::AccessPtr;
using nabu::AddressResolver;
using nabu::ColumnName;
using nabu::DatabaseImp;
using nabu::eWrite;
using nabu::IOOperationPtr;
using nabu::RecordVector;

namespace fs = std::filesystem;

namespace {

struct TempDatabaseRoot {
    std::string mPath;
    TempDatabaseRoot() : mPath("/tmp/nabu_garbage_intent_test_" + muuid::uuid::random().string()) {}
    ~TempDatabaseRoot() { fs::remove_all(mPath); }
};

struct TestDatabase : public DatabaseImp {
    using DatabaseImp::DatabaseImp;
    ~TestDatabase() { shutdown(); }

    size_t orphans() {
        cleanOrphans();
        nabu::AsyncStatus status;
        while (percentDoneAsynchronous(status) < 100)
            usleep(1000);
        return status.count();
    }

    size_t missing() {
        countMissing();
        nabu::AsyncStatus status;
        while (percentDoneAsynchronous(status) < 100)
            usleep(1000);
        return status.count();
    }

    bool intentsLeft() {
        const std::string dir = getFileNamer().intentDirectory();
        return fs::exists(dir) && !fs::is_empty(dir);
    }
};

RecordVector records(const std::vector<int> &times) {
    RecordVector r;
    for (int t : times) {
        r.emplace_back();
        r.back().setTime(t);
    }
    return r;
}

}


// Each rewrite of part of a leaf writes a new file for the whole leaf,
// with the old records outside the write's range stitched back in, and
// leaves the old file unused.
TEST_CASE("rewriting part of a leaf leaves no unused file", "[garbage_intent]") {
    TempDatabaseRoot root;
    TestDatabase db(root.mPath);
    REQUIRE(db.tryCreateNew(AddressResolver::singleDimension({60, 60, 24})));

    const cor::TimeRange everything(cor::Time(0), cor::Time(100000));
    {
        AccessPtr access = db.createAccess(nabu::mainBranchName(), everything, eWrite);
        REQUIRE(access->open(5));
        IOOperationPtr op = access.createIOOperation(everything);
        op->write(ColumnName("a"), records({1, 10, 20, 30, 40, 50, 70, 130}));
        op->commit();
    }

    // [15, 45] cuts leaf [0, 60) on both sides
    const cor::TimeRange inside(cor::Time(15), cor::Time(45));
    for (int i = 0; i < 3; i++) {
        AccessPtr access = db.createAccess(nabu::mainBranchName(), inside, eWrite);
        REQUIRE(access->open(5));
        IOOperationPtr op = access.createIOOperation(inside);
        op->write(ColumnName("a"), records({16 + i, 25 + i}));
        op->commit();
    }

    db.getGarbage().emptyAll();
    CHECK(db.orphans() == 0);
    CHECK_FALSE(db.intentsLeft());
}


// A sync copies files in while the collector is locked out; a copy the
// sync never puts to use (here, nothing does) is deleted once it is
// unlocked.
TEST_CASE("a file copied in but never used is deleted", "[garbage_intent]") {
    TempDatabaseRoot root;
    TestDatabase db(root.mPath);
    REQUIRE(db.tryCreateNew(AddressResolver::singleDimension({60, 60, 24})));

    const std::vector<unsigned char> content = {'n', 'o', 't', 'h', 'i', 'n', 'g'};
    nabu::NodeAddress ta(nabu::ChunkRow(), nabu::Version().newVersion());
    ta.setColumn(ColumnName("a"));
    const std::string file = db.getFileNamer().nameOf(ta, nabu::FileType::eData);

    // only a sync may copy a file in
    CHECK_THROWS(db.writeFile(content, ta, nabu::FileType::eData));
    CHECK_FALSE(fs::exists(file));

    db.getGarbage().lock("test");
    db.writeFile(content, ta, nabu::FileType::eData);
    db.getGarbage().emptyAll();
    CHECK(fs::exists(file));
    db.getGarbage().unlock("test");

    db.getGarbage().emptyAll();
    CHECK_FALSE(fs::exists(file));
    CHECK(db.orphans() == 0);
}


// Every operation's intent is gone once the collector has dealt with it.
TEST_CASE("intents are removed once dealt with", "[garbage_intent]") {
    TempDatabaseRoot root;
    {
        TestDatabase db(root.mPath);
        REQUIRE(db.tryCreateNew(AddressResolver::singleDimension({60, 60, 24})));

        const cor::TimeRange everything(cor::Time(0), cor::Time(100000));
        for (int i = 0; i < 3; i++) {
            AccessPtr access = db.createAccess(nabu::mainBranchName(), everything, eWrite);
            REQUIRE(access->open(5));
            IOOperationPtr op = access.createIOOperation(everything);
            op->write(ColumnName("a"), records({1 + i, 100 + i}));
            op->commit();
        }
        REQUIRE(db.createTagOfBranchHead("t", nabu::mainBranchName(), false).second);
        REQUIRE(db.deleteTag("t"));

        // queued but not dealt with: left for the next startup
        CHECK(db.intentsLeft());
    }

    TestDatabase db(root.mPath);
    db.initialize();
    db.getGarbage().emptyAll();
    CHECK_FALSE(db.intentsLeft());
    CHECK(db.orphans() == 0);
}


// A file an operation has written, under a name the collector may be
// deleting an old file of, is kept by every check until the operation's
// commit is published, and by any check under way when it was.
TEST_CASE("a claimed file is kept by the collector", "[garbage_intent]") {
    TempDatabaseRoot root;
    TestDatabase db(root.mPath);
    REQUIRE(db.tryCreateNew(AddressResolver::singleDimension({60, 60, 24})));

    nabu::NodeAddress ta(nabu::ChunkRow(), nabu::Version().newVersion());
    ta.setColumn(ColumnName("a"));
    const nabu::Garbage::Entry entry(ta, nabu::FileType::eData);
    const std::string file = db.getFileNamer().nameOf(ta, nabu::FileType::eData);
    auto create = [&] {
        fs::create_directories(fs::path(file).parent_path());
        std::ofstream(file) << "x";
    };
    create();

    nabu::GarbageIntentPtr intent = db.getGarbage().newIntent();
    {
        nabu::GarbageCheck before(db.getGarbage());
        intent->recordNew(entry);
        nabu::GarbageCheck during(db.getGarbage());

        // claimed after the check began, or before
        CHECK_FALSE(before.remove(ta, nabu::FileType::eData));
        CHECK_FALSE(during.remove(ta, nabu::FileType::eData));

        // released while the checks are under way: the head now using it
        // may have been published after they read it
        intent->finish();
        CHECK_FALSE(before.remove(ta, nabu::FileType::eData));
        CHECK_FALSE(during.remove(ta, nabu::FileType::eData));
        CHECK(fs::exists(file));
    }

    // released before the check began
    {
        nabu::GarbageCheck after(db.getGarbage());
        CHECK(after.remove(ta, nabu::FileType::eData));
        CHECK_FALSE(fs::exists(file));
    }

    // an aborted operation's file is not kept
    create();
    nabu::GarbageIntentPtr aborted = db.getGarbage().newIntent();
    aborted->recordNew(entry);
    {
        nabu::GarbageCheck check(db.getGarbage());
        CHECK_FALSE(check.remove(ta, nabu::FileType::eData));
    }
    aborted->aborted();
    {
        nabu::GarbageCheck check(db.getGarbage());
        CHECK(check.remove(ta, nabu::FileType::eData));
    }
    db.getGarbage().emptyAll();
}


// A label taking a branch's head uses its files without writing them:
// until it is in the label table with that head, a check under way may
// have read it before it had the head, and read the branch after the
// branch moved on, so the head is pending meanwhile.
TEST_CASE("a file under a head being taken by a new label is kept", "[garbage_intent]") {
    TempDatabaseRoot root;
    TestDatabase db(root.mPath);
    const AddressResolver resolver = AddressResolver::singleDimension({60, 60, 24});
    REQUIRE(db.tryCreateNew(resolver));

    const cor::TimeRange everything(cor::Time(0), cor::Time(100000));
    auto write = [&](const std::vector<int> &times) {
        AccessPtr access = db.createAccess(nabu::mainBranchName(), everything, eWrite);
        REQUIRE(access->open(5));
        IOOperationPtr op = access.createIOOperation(everything);
        op->write(ColumnName("a"), records(times));
        op->commit();
    };
    write({10});

    // main's data file for the leaf holding time 10
    nabu::Version head;
    nabu::NodeAddress ta(resolver.resolveRow(0, cor::Time(10)), nabu::Version());
    ta.setColumn(ColumnName("a"));
    {
        nabu::LabelPtr main = db.openLabel(nabu::mainBranchName());
        head = main->getVersion();
        ta.setVersion(db.lookupInHead(main->getImp().getState().getHead(), ta));
    }
    REQUIRE(ta.getVersion().valid());
    const std::string file = db.getFileNamer().nameOf(ta, nabu::FileType::eData);
    REQUIRE(fs::exists(file));

    db.getGarbage().lock("test"); // the collector thread stays out of this

    // nor does cleanOrphans() run while collection is disabled
    CHECK_THROWS(db.cleanOrphans());
    {
        nabu::GarbageCheck during(db.getGarbage());
        {
            nabu::PendingHead pending(db.getGarbage(), head);
            // main moves on: nothing in the label table uses the file now
            write({11});
            CHECK_FALSE(db.versionInUse(ta));
            CHECK_FALSE(during.remove(ta, nabu::FileType::eData));
        }
        // taken: still kept by the check under way when it was
        CHECK_FALSE(during.remove(ta, nabu::FileType::eData));
        CHECK(fs::exists(file));
    }
    {
        nabu::GarbageCheck after(db.getGarbage());
        CHECK(after.remove(ta, nabu::FileType::eData));
        CHECK_FALSE(fs::exists(file));
    }
    db.getGarbage().unlock("test");
}


// A sync takes the lockout and then relies on nothing being deleted
// until it releases it. A check under way when the lockout is taken --
// a root's walk, say -- goes on deleting files, so taking the lockout
// waits for it to end.
TEST_CASE("taking the collector's lockout waits for a check under way", "[garbage_intent]") {
    TempDatabaseRoot root;
    TestDatabase db(root.mPath);
    REQUIRE(db.tryCreateNew(AddressResolver::singleDimension({60, 60, 24})));

    // a file nothing uses
    nabu::NodeAddress ta(nabu::ChunkRow(), nabu::Version().newVersion());
    ta.setColumn(ColumnName("a"));
    const std::string file = db.getFileNamer().nameOf(ta, nabu::FileType::eData);
    fs::create_directories(fs::path(file).parent_path());
    std::ofstream(file) << "unused";

    std::atomic<bool> locked(false);
    std::thread locker;
    {
        // a check under way, as a root's walk would be
        nabu::GarbageCheck check(db.getGarbage());
        locker = std::thread([&] {
            db.getGarbage().lock("test");
            locked = true;
        });
        std::this_thread::sleep_for(std::chrono::milliseconds(200));
        CHECK_FALSE(locked);

        // the walk goes on until it is done
        CHECK(check.remove(ta, nabu::FileType::eData));
        CHECK_FALSE(locked);
    }
    locker.join();
    CHECK(locked);
    CHECK_FALSE(fs::exists(file));
    db.getGarbage().unlock("test");
}


// A database destroyed while its collector works through a long queue
// stops the collector before anything it uses is gone; what it had not
// dealt with is still in the intents, and is deleted after the next
// startup.
TEST_CASE("destroying a database while its collector works loses nothing", "[garbage_intent]") {
    TempDatabaseRoot root;
    const cor::TimeRange everything(cor::Time(0), cor::Time(100000));
    {
        auto db = std::make_unique<TestDatabase>(root.mPath);
        REQUIRE(db->tryCreateNew(AddressResolver::singleDimension({60, 60, 24})));

        // a long queue: each rewrite leaves its old leaves and its old root
        db->getGarbage().lock("test");
        for (int i = 0; i < 100; i++) {
            AccessPtr access = db->createAccess(nabu::mainBranchName(), everything, eWrite);
            REQUIRE(access->open(5));
            IOOperationPtr op = access.createIOOperation(everything);
            std::vector<int> times;
            for (int t = 0; t < 50; t++)
                times.push_back(t * 97 + i);
            op->write(ColumnName("a"), records(times));
            op->commit();
        }
        REQUIRE(db->getGarbage().size() > 0);

        db->getGarbage().start();
        db->getGarbage().unlock("test");
        usleep(2000); // part way through the queue
    }

    TestDatabase db(root.mPath);
    db.initialize();
    db.getGarbage().emptyAll();
    CHECK(db.missing() == 0);
    CHECK(db.orphans() == 0);
    CHECK_FALSE(db.intentsLeft());
}
