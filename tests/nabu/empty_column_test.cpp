//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//
// Tests for the representation of a column that exists but holds no
// data: a column-hash directory entry whose version is invalid, with no
// top table. The entry, and the resolver fixed at the column's creation,
// remain when the column's data is all removed.

#include <atomic>
#include <filesystem>
#include <thread>
#include <string>
#include <vector>

#include <catch2/catch_test_macros.hpp>

#include <nabu/access.h>
#include <nabu/address_resolver.h>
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
using nabu::DirectoryEntry;
using nabu::eRead;
using nabu::eWrite;
using nabu::IOOperationPtr;
using nabu::LabelPtr;
using nabu::MetaDataTable;
using nabu::RecordVector;

namespace {

struct TempDatabaseRoot {
    std::string mPath;
    TempDatabaseRoot() : mPath("/tmp/nabu_empty_column_test_" + muuid::uuid::random().string()) {}
    ~TempDatabaseRoot() { std::filesystem::remove_all(mPath); }
};

const std::vector<unsigned int> kDefaultPeriods = {60, 60, 24};

void createDatabase(DatabaseImp &db) {
    REQUIRE(db.tryCreateNew(AddressResolver::singleDimension(kDefaultPeriods)));
}

// writes 'records' over all time to 'column' of main -- so an empty
// 'records' removes all of the column's data
void writeAll(DatabaseImp &db, const ColumnName &column, const RecordVector &records,
              const AddressResolver *templateResolver = nullptr) {
    AccessPtr access = db.createAccess(nabu::mainBranchName(), cor::BigNumberRange::infinity(), eWrite);
    REQUIRE(access->open(5));
    IOOperationPtr iop = access.createIOOperation(cor::BigNumberRange::infinity());
    iop->write(column, records, templateResolver);
    iop->commit();
}

RecordVector records(std::initializer_list<int> times) {
    RecordVector r;
    for (int t : times) {
        r.emplace_back();
        r.back().setTime(t);
    }
    return r;
}

RecordVector readAll(DatabaseImp &db, const ColumnName &column) {
    AccessPtr access = db.createAccess(nabu::mainBranchName(), cor::BigNumberRange::infinity(), eRead);
    REQUIRE(access->open(5));
    IOOperationPtr iop = access.createIOOperation(cor::BigNumberRange::infinity());
    RecordVector r;
    iop->read(column, r);
    return r;
}

// a recorded policy in the canonical form AddressResolver::toJson()
// writes (one read back from disk holds signed integers instead)
Json::Value canonicalPolicy(const Json::Value &policy) {
    AddressResolver resolver;
    resolver.fromJson(policy);
    Json::Value r;
    resolver.toJson(r);
    return r;
}

DirectoryEntry directoryEntry(DatabaseImp &db, const ColumnName &column) {
    LabelPtr main = db.openLabel(nabu::mainBranchName());
    REQUIRE(main);
    return main->getHead()->lookupColumnEntry(db, column);
}

}


TEST_CASE("removing all of a column's data leaves it existing, empty", "[empty_column]") {
    TempDatabaseRoot root;
    {
        DatabaseImp db(root.mPath);
        createDatabase(db);

        writeAll(db, ColumnName("col"), records({1, 2, 3}));
        CHECK(directoryEntry(db, ColumnName("col")).mVersion.valid());

        writeAll(db, ColumnName("col"), RecordVector());

        DirectoryEntry entry = directoryEntry(db, ColumnName("col"));
        CHECK(entry.mName == "col");
        CHECK_FALSE(entry.mVersion.valid());
        CHECK(readAll(db, ColumnName("col")).empty());

        // and it can be written again
        writeAll(db, ColumnName("col"), records({7}));
        RecordVector back = readAll(db, ColumnName("col"));
        REQUIRE(back.size() == 1);
        CHECK(back[0].getTime() == BigNumber(7));

        writeAll(db, ColumnName("col"), RecordVector());
    }

    // the empty column is still there after a restart
    DatabaseImp db2(root.mPath);
    db2.initialize();
    DirectoryEntry entry = directoryEntry(db2, ColumnName("col"));
    CHECK(entry.mName == "col");
    CHECK_FALSE(entry.mVersion.valid());
    LabelPtr main = db2.openLabel(nabu::mainBranchName());
    CHECK(main->hasColumn(ColumnName("col")));
    CHECK(readAll(db2, ColumnName("col")).empty());
}


TEST_CASE("a new column written with nothing exists, empty", "[empty_column]") {
    TempDatabaseRoot root;
    DatabaseImp db(root.mPath);
    createDatabase(db);

    writeAll(db, ColumnName("never"), RecordVector());

    DirectoryEntry entry = directoryEntry(db, ColumnName("never"));
    CHECK(entry.mName == "never");
    CHECK_FALSE(entry.mVersion.valid());
    CHECK(readAll(db, ColumnName("never")).empty());
}


TEST_CASE("an emptied column keeps the resolver it was created with", "[empty_column]") {
    TempDatabaseRoot root;
    std::vector<unsigned int> otherPeriods = {10, 10, 10, 10};
    AddressResolver other = AddressResolver::singleDimension(otherPeriods);
    Json::Value otherJson;
    other.toJson(otherJson);
    {
        DatabaseImp db(root.mPath);
        createDatabase(db);

        writeAll(db, ColumnName("col"), records({1, 2}), &other);
        writeAll(db, ColumnName("col"), RecordVector());
        CHECK(canonicalPolicy(directoryEntry(db, ColumnName("col")).mPolicy) == otherJson);
    }

    // after a restart the column is rediscovered with its own resolver, so
    // new data is laid out with it rather than the database default
    DatabaseImp db2(root.mPath);
    db2.initialize();
    writeAll(db2, ColumnName("col"), records({5, 6}));
    CHECK(canonicalPolicy(directoryEntry(db2, ColumnName("col")).mPolicy) == otherJson);
    RecordVector back = readAll(db2, ColumnName("col"));
    REQUIRE(back.size() == 2);
    CHECK(back[1].getTime() == BigNumber(6));
}


TEST_CASE("an emptied column does not disturb its neighbours", "[empty_column]") {
    TempDatabaseRoot root;
    DatabaseImp db(root.mPath);
    createDatabase(db);

    writeAll(db, ColumnName("a"), records({1, 2}));
    writeAll(db, ColumnName("b"), records({3, 4}));
    writeAll(db, ColumnName("a"), RecordVector());

    CHECK(readAll(db, ColumnName("a")).empty());
    CHECK(readAll(db, ColumnName("b")).size() == 2);
}


// ---- column creation on first write, and removal


TEST_CASE("a column is created in the head by its first write, before any commit", "[empty_column]") {
    TempDatabaseRoot root;
    DatabaseImp db(root.mPath);
    createDatabase(db);

    {
        AccessPtr access = db.createAccess(nabu::mainBranchName(), cor::BigNumberRange::infinity(), eWrite);
        REQUIRE(access->open(5));
        IOOperationPtr iop = access.createIOOperation(cor::BigNumberRange::infinity());
        iop->write(ColumnName("col"), records({1, 2}));

        DirectoryEntry entry = directoryEntry(db, ColumnName("col"));
        CHECK(entry.mName == "col");
        CHECK_FALSE(entry.mVersion.valid());
        // never committed: the IOOperation is discarded
    }

    // the creation stands; the column simply has no data
    DirectoryEntry entry = directoryEntry(db, ColumnName("col"));
    CHECK(entry.mName == "col");
    CHECK_FALSE(entry.mVersion.valid());
    CHECK(readAll(db, ColumnName("col")).empty());
}


TEST_CASE("a second creator of a column adopts the first one's resolver", "[empty_column]") {
    TempDatabaseRoot root;
    DatabaseImp db(root.mPath);
    createDatabase(db);

    std::vector<unsigned int> periodsA = {10, 10, 10, 10};
    std::vector<unsigned int> periodsB = {100, 100};
    AddressResolver a = AddressResolver::singleDimension(periodsA);
    AddressResolver b = AddressResolver::singleDimension(periodsB);
    Json::Value aJson;
    a.toJson(aJson);

    {
        // two write Accesses can be open together only over disjoint ranges
        cor::BigNumberRange first(BigNumber(0), BigNumber(99));
        cor::BigNumberRange second(BigNumber(1000), BigNumber(1099));
        AccessPtr access1 = db.createAccess(nabu::mainBranchName(), first, eWrite);
        AccessPtr access2 = db.createAccess(nabu::mainBranchName(), second, eWrite);
        REQUIRE(access1->open(5));
        REQUIRE(access2->open(5));
        IOOperationPtr iop1 = access1.createIOOperation(first);
        IOOperationPtr iop2 = access2.createIOOperation(second);

        // both write before either commits
        iop1->write(ColumnName("col"), records({1, 2}), &a);
        iop2->write(ColumnName("col"), records({1001, 1002}), &b);
        iop1->commit();
        iop2->commit();
    }

    CHECK(canonicalPolicy(directoryEntry(db, ColumnName("col")).mPolicy) == aJson);
    CHECK(readAll(db, ColumnName("col")).size() == 4);
}


TEST_CASE("concurrent first writes to one new column agree on its resolver", "[empty_column]") {
    TempDatabaseRoot root;
    DatabaseImp db(root.mPath);
    createDatabase(db);

    const int kThreads = 8;
    std::vector<AddressResolver> resolvers;
    for (int t = 0; t < kThreads; t++) {
        std::vector<unsigned int> periods = {unsigned(10 + t), 10, 10, 10};
        resolvers.push_back(AddressResolver::singleDimension(periods));
    }

    std::atomic<int> failures(0);
    std::vector<std::thread> threads;
    for (int t = 0; t < kThreads; t++) {
        threads.emplace_back([&, t] {
            try {
                // disjoint time ranges, so no two writers share a leaf
                int base = t * 10000;
                cor::BigNumberRange range(BigNumber(base), BigNumber(base + 999));
                AccessPtr access = db.createAccess(nabu::mainBranchName(), range, eWrite);
                if (!access->open(30)) {
                    failures++;
                    return;
                }
                IOOperationPtr iop = access.createIOOperation(range);
                iop->write(ColumnName("shared"), records({base + 1, base + 2, base + 3}), &resolvers[t]);
                iop->commit();
            } catch (const std::exception &err) {
                printf("writer %d: %s\n", t, err.what());
                failures++;
            }
        });
    }
    for (std::thread &thread : threads)
        thread.join();

    CHECK(failures == 0);
    CHECK(readAll(db, ColumnName("shared")).size() == size_t(3 * kThreads));
}


TEST_CASE("deleteColumn() removes the column's directory entry", "[empty_column]") {
    TempDatabaseRoot root;
    std::vector<unsigned int> otherPeriods = {10, 10, 10, 10};
    AddressResolver other = AddressResolver::singleDimension(otherPeriods);
    {
        DatabaseImp db(root.mPath);
        createDatabase(db);
        writeAll(db, ColumnName("col"), records({1, 2}));
        writeAll(db, ColumnName("keep"), records({3}));

        LabelPtr writer = db.openLabel(nabu::mainBranchName(), eWrite);
        REQUIRE(writer);
        writer->deleteColumn(ColumnName("col"));
        CHECK(writer->getHead()->lookupColumnEntry(db, ColumnName("col")).mName.empty());
        CHECK_FALSE(writer->hasColumn(ColumnName("col")));

        // an empty column is removed too
        writer.reset();
        writeAll(db, ColumnName("empty"), RecordVector());
        writer = db.openLabel(nabu::mainBranchName(), eWrite);
        writer->deleteColumn(ColumnName("empty"));
        CHECK(writer->getHead()->lookupColumnEntry(db, ColumnName("empty")).mName.empty());
    }

    // still gone after a restart, and the name is free to be created anew,
    // with a different resolver
    DatabaseImp db2(root.mPath);
    db2.initialize();
    CHECK(directoryEntry(db2, ColumnName("col")).mName.empty());
    LabelPtr main = db2.openLabel(nabu::mainBranchName());
    CHECK_FALSE(main->hasColumn(ColumnName("col")));
    CHECK(main->hasColumn(ColumnName("keep")));
    main.reset();

    writeAll(db2, ColumnName("col"), records({9}), &other);
    Json::Value otherJson;
    other.toJson(otherJson);
    CHECK(canonicalPolicy(directoryEntry(db2, ColumnName("col")).mPolicy) == otherJson);
    CHECK(readAll(db2, ColumnName("col")).size() == 1);
}


TEST_CASE("a read sees a column created after its Access was opened", "[empty_column]") {
    TempDatabaseRoot root;
    DatabaseImp db(root.mPath);
    createDatabase(db);

    cor::BigNumberRange readRange(BigNumber(0), BigNumber(99));
    AccessPtr reader = db.createAccess(nabu::mainBranchName(), readRange, eRead);
    REQUIRE(reader->open(5));

    // created and written, outside the reader's range, after it opened
    {
        cor::BigNumberRange writeRange(BigNumber(1000), BigNumber(1099));
        AccessPtr writer = db.createAccess(nabu::mainBranchName(), writeRange, eWrite);
        REQUIRE(writer->open(5));
        IOOperationPtr iop = writer.createIOOperation(writeRange);
        iop->write(ColumnName("late"), records({1001, 1050}));
        iop->commit();
    }

    // the column is found (no data in this range, but no longer "no such
    // column": extents are reported from the head)
    IOOperationPtr iop = reader.createIOOperation(readRange);
    RecordVector r;
    iop->read(ColumnName("late"), r);
    CHECK(r.empty());
    LabelPtr main = db.openLabel(nabu::mainBranchName());
    CHECK(main->extents(ColumnName("late"), nabu::Label::eReadable).valid());
}


TEST_CASE("deleting a column discards its journal", "[empty_column]") {
    TempDatabaseRoot root;
    DatabaseImp db(root.mPath);
    createDatabase(db);

    {
        LabelPtr main = db.openLabel(nabu::mainBranchName());
        REQUIRE(main->append(ColumnName("journaled"), records({1, 2, 3})) == 3);
        CHECK(directoryEntry(db, ColumnName("journaled")).mName == "journaled");
    }

    {
        LabelPtr writer = db.openLabel(nabu::mainBranchName(), eWrite);
        REQUIRE(writer);
        writer->deleteColumn(ColumnName("journaled"));
    }

    CHECK_NOTHROW(db.flushJournals());
    CHECK(directoryEntry(db, ColumnName("journaled")).mName.empty());
}



// ---- garbage collection resolves each label's column by its own entry

namespace {

void writeBranch(DatabaseImp &db, const std::string &branch, const ColumnName &column, const RecordVector &records,
                 const AddressResolver *templateResolver = nullptr) {
    AccessPtr access = db.createAccess(branch, cor::BigNumberRange::infinity(), eWrite);
    REQUIRE(access->open(5));
    IOOperationPtr iop = access.createIOOperation(cor::BigNumberRange::infinity());
    iop->write(column, records, templateResolver);
    iop->commit();
}

RecordVector readBranch(DatabaseImp &db, const std::string &branch, const ColumnName &column) {
    AccessPtr access = db.createAccess(branch, cor::BigNumberRange::infinity(), eRead);
    REQUIRE(access->open(5));
    IOOperationPtr iop = access.createIOOperation(cor::BigNumberRange::infinity());
    RecordVector r;
    iop->read(column, r);
    return r;
}

}


TEST_CASE("garbage collection keeps same-named columns with different resolvers in two labels",
          "[empty_column]") {
    TempDatabaseRoot root;
    DatabaseImp db(root.mPath);
    createDatabase(db);
    db.createOrReturnBranch("a");
    db.createOrReturnBranch("b");

    std::vector<unsigned int> periodsA = {10, 10, 10, 10};
    std::vector<unsigned int> periodsB = {1000, 1000};
    AddressResolver a = AddressResolver::singleDimension(periodsA);
    AddressResolver b = AddressResolver::singleDimension(periodsB);

    writeBranch(db, "a", ColumnName("col"), records({1, 100, 5000}), &a);
    writeBranch(db, "b", ColumnName("col"), records({2, 200, 6000}), &b);
    // rewrite both, so their earlier versions become garbage to sweep
    writeBranch(db, "a", ColumnName("col"), records({3, 300, 7000}));
    writeBranch(db, "b", ColumnName("col"), records({4, 400, 8000}));

    db.getGarbage().emptyAll();

    RecordVector inA = readBranch(db, "a", ColumnName("col"));
    RecordVector inB = readBranch(db, "b", ColumnName("col"));
    REQUIRE(inA.size() == 3);
    REQUIRE(inB.size() == 3);
    CHECK(inA[2].getTime() == BigNumber(7000));
    CHECK(inB[2].getTime() == BigNumber(8000));
}


TEST_CASE("a deleted column's files are collected", "[empty_column]") {
    TempDatabaseRoot root;
    DatabaseImp db(root.mPath);
    createDatabase(db);

    std::vector<int> times = {1, 100, 5000, 90000};
    writeAll(db, ColumnName("gone"), records({1, 100, 5000, 90000}));
    writeAll(db, ColumnName("kept"), records({1, 2}));

    // the files holding the column's data, and its top table, found
    // through the head
    std::vector<std::string> files;
    {
        LabelPtr main = db.openLabel(nabu::mainBranchName());
        MetaDataTable head = main->getHead();
        DirectoryEntry entry = head->lookupColumnEntry(db, ColumnName("gone"));
        REQUIRE(entry.mVersion.valid());
        AddressResolver resolver;
        resolver.fromJson(entry.mPolicy);

        for (int t : times) {
            nabu::ChunkRow path = resolver.resolveRow(0, BigNumber(t));
            nabu::Version v = head->lookupVersion(db, ColumnName("gone"), resolver, path);
            REQUIRE(v.valid());
            nabu::NodeAddress leaf(path, v);
            leaf.setColumn(ColumnName("gone"));
            files.push_back(db.getFileNamer().nameOf(leaf, nabu::FileType::eData));
        }
        nabu::NodeAddress top(nabu::ChunkRow(), entry.mVersion);
        top.setColumn(ColumnName("gone"));
        top.setLayer(resolver.layerCount(0));
        files.push_back(db.getFileNamer().nameOf(top, nabu::FileType::eMetaData));
    }
    for (const std::string &f : files)
        REQUIRE(std::filesystem::exists(f));

    {
        LabelPtr writer = db.openLabel(nabu::mainBranchName(), eWrite);
        REQUIRE(writer);
        writer->deleteColumn(ColumnName("gone"));
    }
    db.getGarbage().emptyAll();

    for (const std::string &f : files)
        CHECK_FALSE(std::filesystem::exists(f));
    CHECK(readAll(db, ColumnName("kept")).size() == 2);
}



// Reads and writes over all time reach data before the origin (negative
// times) as well as after it, in both directions, and a column holding
// only such data can be emptied and deleted.
TEST_CASE("data before the origin is reached over all time", "[empty_column]") {
    TempDatabaseRoot root;
    DatabaseImp db(root.mPath);
    createDatabase(db);
    writeAll(db, ColumnName("col"), records({-5001, -3, 5}));

    for (nabu::IterationDirection direction : {nabu::eIterateForwards, nabu::eIterateBackwards}) {
        AccessPtr access = db.createAccess(nabu::mainBranchName(), cor::BigNumberRange::infinity(), eRead);
        REQUIRE(access->open(5));
        IOOperationPtr iop = access.createIOOperation(cor::BigNumberRange::infinity(), direction);
        RecordVector r;
        iop->read(ColumnName("col"), r);
        CHECK(r.size() == 3);
    }

    // a write of nothing over all time empties the column completely
    writeAll(db, ColumnName("col"), RecordVector());
    CHECK(readAll(db, ColumnName("col")).empty());
    CHECK_FALSE(directoryEntry(db, ColumnName("col")).mVersion.valid());

    // and a column with data only before the origin can be deleted
    writeAll(db, ColumnName("before"), records({-5001, -3}));
    {
        LabelPtr writer = db.openLabel(nabu::mainBranchName(), eWrite);
        REQUIRE(writer);
        writer->deleteColumn(ColumnName("before"));
    }
    CHECK(directoryEntry(db, ColumnName("before")).mName.empty());
}

