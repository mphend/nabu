//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//
// Tests that Cache::find() never stands in an empty table for a real
// version whose file is missing. The Cache is shared by every database in
// the process and keyed without the database, so such a table would be
// handed to another database that still holds the same node intact.

#include <filesystem>
#include <string>

#include <catch2/catch_test_macros.hpp>

#include <nabu/access.h>
#include <nabu/address_resolver.h>
#include <nabu/cache.h>
#include <nabu/column_name.h>
#include <nabu/database_imp.h>
#include <nabu/exception.h>
#include <nabu/io_op.h>
#include <nabu/label.h>
#include <nabu/metadata_table.h>
#include <nabu/record.h>

#include <mcor/muuid.h>

using nabu::AccessPtr;
using nabu::AddressResolver;
using nabu::Cache;
using nabu::ColumnName;
using nabu::DatabaseImp;
using nabu::IOOperationPtr;
using nabu::MetaDataTable;
using nabu::NodeAddress;
using nabu::RecordVector;

namespace {

struct TempDatabaseRoot {
    std::string mPath;
    TempDatabaseRoot() : mPath("/tmp/nabu_cache_test_" + muuid::uuid::random().string()) {}
    ~TempDatabaseRoot() { std::filesystem::remove_all(mPath); }
};

const ColumnName kColumn("c");

// the address of kColumn's top table in the main branch's head
NodeAddress columnTop(DatabaseImp &db) {
    MetaDataTable head = db.openLabel(nabu::mainBranchName())->getHead();
    nabu::DirectoryEntry entry = head->lookupColumnEntry(db, kColumn);
    REQUIRE(entry.mVersion.valid());
    AddressResolver resolver;
    resolver.fromJson(entry.mPolicy);

    NodeAddress ta(nabu::ChunkRow(), entry.mVersion);
    ta.setColumn(kColumn);
    ta.setLayer(resolver.layerCount(0));
    ta.setKind(nabu::AddressKind::eGeneric);
    return ta;
}

}


TEST_CASE("a table missing from one database is not handed to another as empty", "[cache]") {
    TempDatabaseRoot original;
    TempDatabaseRoot copy;

    {
        DatabaseImp db(original.mPath);
        REQUIRE(db.tryCreateNew(AddressResolver::singleDimension({60, 60, 24})));

        RecordVector records(1);
        records.back().setTime(1);
        AccessPtr access = db.createAccess(nabu::mainBranchName(), cor::BigNumberRange::infinity(), nabu::eWrite);
        REQUIRE(access->open(5));
        IOOperationPtr iop = access.createIOOperation(cor::BigNumberRange::infinity());
        iop->write(kColumn, records);
        iop->commit();
    }
    std::filesystem::copy(original.mPath, copy.mPath, std::filesystem::copy_options::recursive |
                                                      std::filesystem::copy_options::copy_symlinks);

    DatabaseImp a(original.mPath);
    a.initialize();
    DatabaseImp b(copy.mPath);
    b.initialize();

    // the same node, by the same address, in both databases
    const NodeAddress ta = columnTop(a);
    REQUIRE(columnTop(b) == ta);

    // the node is collected from 'a' only
    Cache::get().remove(Cache::get().findAndAssert(a, ta));
    const std::string file = a.getFileNamer().nameOf(ta, nabu::FileType::eMetaData);
    REQUIRE(std::filesystem::remove(file));

    CHECK_FALSE(Cache::get().find(a, ta));
    CHECK_THROWS_AS(Cache::get().findAndAssert(a, ta), nabu::FatalException);

    MetaDataTable fromCopy = Cache::get().find(b, ta);
    REQUIRE(fromCopy);
    CHECK_FALSE(fromCopy->empty());

    // put the file back, so that 'a' is intact when it closes
    std::filesystem::copy_file(b.getFileNamer().nameOf(ta, nabu::FileType::eMetaData), file);
}


TEST_CASE("a nil version makes a new, uncached table each time", "[cache]") {
    TempDatabaseRoot root;
    DatabaseImp db(root.mPath);
    REQUIRE(db.tryCreateNew(AddressResolver::singleDimension({60, 60, 24})));

    NodeAddress ta(nabu::ChunkRow({7}), nabu::Version());
    ta.setColumn(kColumn);
    ta.setLayer(1);
    ta.setKind(nabu::AddressKind::eGeneric);

    MetaDataTable first = Cache::get().find(db, ta);
    REQUIRE(first);
    CHECK(first->empty());
    MetaDataTable second = Cache::get().find(db, ta);
    REQUIRE(second);
    CHECK(first.get() != second.get());

    // at() never makes a table
    CHECK_FALSE(Cache::get().at(db, ta));
}
