//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//
// Tests that a process dying at any point leaves a database that the next
// startup recovers completely: no file the saved database uses is gone,
// and every file it doesn't use is deleted -- by the garbage collector,
// from the intents left on disk, without cleanOrphans().
//
// A scenario of writes, label changes, deletes, a pull and collections is
// run in a child process that is made to die at its n'th crash point
// (see crash_point.h), for every n until the scenario finishes. Each time,
// a second child opens what is left and checks it. Every database is used
// only in child processes, so this process's cache never holds anything
// from one of them.

#include <sys/wait.h>
#include <unistd.h>

#include <climits>
#include <cstdio>
#include <filesystem>
#include <functional>
#include <string>
#include <vector>

#include <catch2/catch_test_macros.hpp>

#include <nabu/access.h>
#include <nabu/address_resolver.h>
#include <nabu/crash_point.h>
#include <nabu/database_imp.h>
#include <nabu/io_op.h>
#include <nabu/label.h>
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

namespace fs = std::filesystem;

namespace {

struct TempDirectory {
    std::string mPath;
    TempDirectory() : mPath("/tmp/nabu_crash_recovery_test_" + muuid::uuid::random().string()) {
        fs::create_directories(mPath);
    }
    ~TempDirectory() { fs::remove_all(mPath); }
};

struct TestDatabase : public DatabaseImp {
    using DatabaseImp::DatabaseImp;
    ~TestDatabase() { shutdown(); }

    // the synchronous forms poll every 250ms; this polls every 1ms
    size_t waitForCount() {
        nabu::AsyncStatus status;
        while (percentDoneAsynchronous(status) < 100)
            usleep(1000);
        return status.count();
    }

    size_t orphans() {
        cleanOrphans();
        return waitForCount();
    }

    size_t missing() {
        countMissing();
        return waitForCount();
    }
};

// writes 'times' to each column, over 'range' (which the write replaces)
void write(DatabaseImp &db, const std::string &branchName, const cor::TimeRange &range,
           const std::vector<std::pair<std::string, std::vector<int>>> &columns) {
    AccessPtr access = db.createAccess(branchName, range, eWrite);
    if (!access->open(5))
        throw cor::Exception("could not open '%s' for write", branchName.c_str());
    IOOperationPtr op = access.createIOOperation(range);
    for (const auto &[column, times] : columns) {
        RecordVector records;
        for (int t : times) {
            records.emplace_back();
            records.back().setTime(t);
        }
        op->write(ColumnName(column), records);
    }
    op->commit();
}

cor::TimeRange span(int first, int final) {
    return cor::TimeRange(cor::Time(first), cor::Time(final));
}

// Runs 'body' in a child process, returning its exit status (or -1 if
// it did not exit). An exception in the child is reported, and exits 1.
int inChild(const std::function<void()> &body) {
    fflush(stdout);
    fflush(stderr);
    pid_t pid = fork();
    if (pid == 0) {
        int code = 0;
        try {
            body();
        } catch (const std::exception &err) {
            printf("child: %s\n", err.what());
            code = 1;
        }
        fflush(stdout);
        fflush(stderr);
        _exit(code);
    }
    int status = 0;
    waitpid(pid, &status, 0);
    return WIFEXITED(status) ? WEXITSTATUS(status) : -1;
}

void copyDatabase(const std::string &from, const std::string &to) {
    fs::remove_all(to);
    fs::copy(from, to, fs::copy_options::recursive | fs::copy_options::copy_symlinks);
}

// main (two columns, data across several leaves), a branch b1 with data
// of its own, and a tag t1 of an earlier main
void buildBase(const std::string &path) {
    TestDatabase db(path);
    if (!db.tryCreateNew(AddressResolver::singleDimension({60, 60, 24})))
        throw cor::Exception("could not create '%s'", path.c_str());

    write(db, nabu::mainBranchName(), span(0, 100000),
          {{"a", {1, 2, 3, 5, 8, 100, 101, 4000, 90000}}, {"b", {7, 70, 7000}}});
    db.createOrReturnBranch("b1", nabu::mainBranchName());
    write(db, "b1", span(250, 350), {{"a", {300}}});
    db.createTagOfBranchHead("t1", nabu::mainBranchName(), false);
    write(db, nabu::mainBranchName(), span(10, 30), {{"a", {20, 21}}});
    db.getGarbage().emptyAll();
}

// the base, with more data on main
void buildSource(const std::string &path) {
    TestDatabase db(path);
    db.initialize();
    write(db, nabu::mainBranchName(), span(150, 8000), {{"a", {200, 201, 7000}}});
    db.getGarbage().emptyAll();
}

void scenario(const std::string &path, const std::string &sourcePath) {
    TestDatabase db(path);
    db.initialize();
    auto collect = [&] { db.getGarbage().emptyAll(); };

    // one operation over two columns, replacing some of each
    write(db, nabu::mainBranchName(), span(4, 100),
          {{"a", {5, 6, 7, 70, 71}}, {"b", {9, 10}}});
    collect();

    db.createTagOfBranchHead("t2", nabu::mainBranchName(), false);
    db.createOrReturnBranch("b2", nabu::mainBranchName());
    write(db, "b2", span(400, 600), {{"a", {500}}});
    collect();

    // move an existing branch, as a sync does: with collection held off
    {
        db.getGarbage().lock("scenario");
        LabelPtr b1 = db.openLabel("b1", eRead, 0);
        b1->moveHead(db.getTag("t1")->getVersion());
        b1.reset();
        db.getGarbage().unlock("scenario");
    }
    collect();

    db.createTagOfBranchHead("t3", nabu::mainBranchName(), false, span(0, 50));
    collect();

    {
        LabelPtr main = db.openLabel(nabu::mainBranchName(), eWrite, 0);
        main->deleteColumn(ColumnName("b"));
    }
    collect();

    db.deleteTag("t1");
    db.deleteBranch("b2");
    collect();

    // the pulled files are queued as they arrive; with collection held
    // off, main moves on before the collector gets to them, so that some
    // (the pulled column top, the root) are unused by then
    {
        std::shared_ptr<TestDatabase> source = std::make_shared<TestDatabase>(sourcePath);
        source->initialize();
        db.getGarbage().lock("scenario");
        db.pull(source, nabu::mainBranchName());
        write(db, nabu::mainBranchName(), span(150, 8000), {{"a", {202}}});
        db.getGarbage().unlock("scenario");
        source->getGarbage().emptyAll();
    }
    collect();

    // run through, it leaves nothing for a next startup: the collector
    // dealt with every entry
    const std::string intents = db.getFileNamer().intentDirectory();
    if (fs::exists(intents) && !fs::is_empty(intents))
        throw cor::Exception("intents left in %s", intents.c_str());
}

// Exits 0 if the database at 'path' recovers completely, else 1 after
// saying why.
void verify(const std::string &path) {
    TestDatabase db(path);
    db.initialize();
    db.getGarbage().emptyAll();

    bool ok = true;
    auto fail = [&](const std::string &why) {
        printf("verify: %s\n", why.c_str());
        ok = false;
    };

    // every file outside .nabu is a node, root.head, or a journal
    for (const fs::directory_entry &entry : fs::recursive_directory_iterator(path)) {
        const std::string p = entry.path().string();
        if ((p.find("/.nabu/") != std::string::npos) || entry.is_directory())
            continue;
        if (entry.path().filename() == "root.head")
            continue;
        nabu::NodeAddress ta;
        nabu::FileType type;
        if (!db.getFileNamer().parse(p, ta, type))
            fail("stray file " + p);
    }

    for (const std::string &dir : {db.getFileNamer().intentDirectory(), db.getFileNamer().temporaryDirectory()}) {
        if (fs::exists(dir) && !fs::is_empty(dir))
            fail("left in " + dir);
    }

    size_t missing = db.missing();
    if (missing != 0)
        fail(std::to_string(missing) + " missing");

    size_t orphans = db.orphans();
    if (orphans != 0)
        fail(std::to_string(orphans) + " orphans");

    // main stays readable
    AccessPtr access = db.createAccess(nabu::mainBranchName(), cor::BigNumberRange::infinity(), eRead);
    if (!access->open(5)) {
        fail("main can't be opened");
    } else {
        IOOperationPtr op = access.createIOOperation(cor::BigNumberRange::infinity());
        RecordVector records;
        op->read(ColumnName("a"), records);
        if (records.empty())
            fail("main has no data");
    }

    if (!ok)
        throw cor::Exception("database at %s did not recover", path.c_str());
}

}


TEST_CASE("a process dying at any point leaves nothing for cleanOrphans() to find", "[crash_recovery]") {
    TempDirectory root;
    const std::string base = root.mPath + "/base";
    const std::string source = root.mPath + "/source";
    const std::string work = root.mPath + "/work";
    const std::string workSource = root.mPath + "/work_source";

    REQUIRE(inChild([&] { buildBase(base); }) == 0);
    copyDatabase(base, source);
    REQUIRE(inChild([&] { buildSource(source); }) == 0);

    // the scenario itself, run through, and how many crash points it has
    copyDatabase(base, work);
    copyDatabase(source, workSource);
    long points = 0;
    REQUIRE(inChild([&] {
        nabu::crashCountdown = LONG_MAX;
        scenario(work, workSource);
        printf("crash points: %ld\n", LONG_MAX - nabu::crashCountdown.load());
        if (LONG_MAX - nabu::crashCountdown.load() < 50)
            throw cor::Exception("too few crash points");
    }) == 0);
    REQUIRE(inChild([&] { verify(work); }) == 0);

    std::vector<long> failures;
    for (long n = 1;; n++) {
        copyDatabase(base, work);
        copyDatabase(source, workSource);

        int code = inChild([&] {
            nabu::crashCountdown = n;
            scenario(work, workSource);
        });
        if (code == 0)
            break; // finished before reaching crash point n
        REQUIRE(code == nabu::kCrashExitCode);
        points = n;

        if (inChild([&] { verify(work); }) != 0) {
            printf("... after dying at crash point %ld\n", n);
            failures.push_back(n);
        }
    }

    INFO("crash points: " << points);
    CHECK(points > 50);
    CHECK(failures.empty());
}
