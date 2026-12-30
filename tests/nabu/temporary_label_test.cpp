//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//
// Tests that temporary labels (sync's temporary tags, the temporary
// branches made for limited tags) do not survive a restart: any found at
// startup were left by a process that died, and are deleted, along with
// the files only they used.

#include <algorithm>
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
#include <nabu/label_imp.h>
#include <nabu/label_state.h>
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
    TempDatabaseRoot() : mPath("/tmp/nabu_temporary_label_test_" + muuid::uuid::random().string()) {}
    ~TempDatabaseRoot() { std::filesystem::remove_all(mPath); }
};

// exposes every label, temporary ones included, and makes a temporary
// branch the way createLimitedTag() does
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
        std::sort(r.begin(), r.end());
        return r;
    }

    void createTemporaryBranch(const std::string &name, const nabu::Version &version) {
        nabu::LabelStatePtr existing;
        nabu::LabelImpPtr creator = claimLabel(std::make_shared<nabu::LabelState>(*this,
                                                                                 name,
                                                                                 nabu::eBranch,
                                                                                 nabu::eTemporary),
                                               existing);
        REQUIRE(creator);
        creator->getState().moveHead(version);
        REQUIRE(finishCreate(creator));
    }
};

const ColumnName kColumn("c");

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

// the data file holding time 't' of kColumn, as found through the label's head
std::string dataFile(DatabaseImp &db, const std::string &labelName, int t) {
    LabelPtr label = db.openLabel(labelName);
    REQUIRE(label);
    nabu::MetaDataTable head = label->getHead();
    nabu::DirectoryEntry entry = head->lookupColumnEntry(db, kColumn);
    REQUIRE(entry.mVersion.valid());
    AddressResolver resolver;
    resolver.fromJson(entry.mPolicy);
    nabu::ChunkRow path = resolver.resolveRow(0, BigNumber(t));
    nabu::Version v = head->lookupVersion(db, kColumn, resolver, path);
    REQUIRE(v.valid());
    nabu::NodeAddress leaf(path, v);
    leaf.setColumn(kColumn);
    return db.getFileNamer().nameOf(leaf, nabu::FileType::eData);
}

}


TEST_CASE("temporary labels left by a previous process are deleted at startup", "[temporary_label]") {
    TempDatabaseRoot root;
    const std::vector<std::string> permanent = {"keep", nabu::mainBranchName()};

    std::string mainFile;
    std::string temporaryFile;
    {
        TestDatabase db(root.mPath);
        REQUIRE(db.tryCreateNew(AddressResolver::singleDimension({60, 60, 24})));

        writeTimes(db, nabu::mainBranchName(), {1, 2});
        nabu::Version mainVersion = db.openLabel(nabu::mainBranchName())->getVersion();

        REQUIRE(db.createTagOfBranchHead("keep", nabu::mainBranchName(), false).second);
        REQUIRE(db.createTagOfBranchHead("tmptag", nabu::mainBranchName(), true).second);

        // a temporary branch with data of its own, in a file nothing else uses
        db.createTemporaryBranch("tmpbranch", mainVersion);
        writeTimes(db, "tmpbranch", {1, 2, 5000});

        mainFile = dataFile(db, nabu::mainBranchName(), 1);
        temporaryFile = dataFile(db, "tmpbranch", 5000);
        REQUIRE(mainFile != temporaryFile);

        // the process "dies" with both temporary labels still in place
        CHECK(db.globalRootLabels().size() == 4);
    }
    REQUIRE(std::filesystem::exists(temporaryFile));

    {
        TestDatabase db(root.mPath);
        db.initialize();

        std::vector<std::string> labels = db.tableLabels();
        std::sort(labels.begin(), labels.end());
        CHECK(labels == permanent);
        CHECK(db.globalRootLabels() == permanent);

        db.getGarbage().emptyAll();
        CHECK_FALSE(std::filesystem::exists(temporaryFile));
        CHECK(std::filesystem::exists(mainFile));

        CHECK(readTimes(db.createAccess(nabu::mainBranchName(), cor::BigNumberRange::infinity(), eRead)) ==
              std::vector<double>{1, 2});
        CHECK(readTimes(db.createTagAccess("keep", cor::BigNumberRange::infinity())) ==
              std::vector<double>{1, 2});
    }

    // and they stay gone
    TestDatabase db(root.mPath);
    db.initialize();
    CHECK(db.globalRootLabels() == permanent);
}
