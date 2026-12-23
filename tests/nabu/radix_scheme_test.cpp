//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//
// Tests that data written to columns with various radix schemes reads back
// completely in both directions.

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
using nabu::eRead;
using nabu::eWrite;
using nabu::IOOperationPtr;
using nabu::RecordVector;

namespace {

struct TempDatabaseRoot {
    std::string mPath;
    TempDatabaseRoot() : mPath("/tmp/nabu_radix_scheme_test_" + muuid::uuid::random().string()) {}
    ~TempDatabaseRoot() { std::filesystem::remove_all(mPath); }
};

void write(DatabaseImp &db, const ColumnName &column, const cor::BigNumberRange &range,
           const std::vector<BigNumber> &times, const AddressResolver &resolver) {
    RecordVector records;
    for (const BigNumber &t : times) {
        records.emplace_back();
        records.back().setTime(t);
    }
    AccessPtr access = db.createAccess(nabu::mainBranchName(), range, eWrite);
    REQUIRE(access->open(5));
    IOOperationPtr iop = access.createIOOperation(range);
    iop->write(column, records, &resolver);
    iop->commit();
}

std::vector<BigNumber> read(DatabaseImp &db, const ColumnName &column, const cor::BigNumberRange &range,
                            nabu::IterationDirection direction) {
    AccessPtr access = db.createAccess(nabu::mainBranchName(), range, eRead);
    REQUIRE(access->open(5));
    IOOperationPtr iop = access.createIOOperation(range, direction);
    RecordVector records;
    iop->read(column, records);
    std::vector<BigNumber> r;
    for (const nabu::Record &record : records)
        r.push_back(record.getTime());
    return r;
}

}


// Moving back to the previous day, a backward read starts from that day's
// last hour, not from the hour it started at.
TEST_CASE("a backward read reaches every hour of an earlier day", "[radix_scheme]") {
    TempDatabaseRoot root;
    DatabaseImp db(root.mPath);
    const AddressResolver resolver = AddressResolver::singleDimension({60, 60, 24});
    REQUIRE(db.tryCreateNew(resolver));

    const ColumnName column("col");
    // 23:00:05 on day 0, and 05:00:00 on day 1
    write(db, column, cor::BigNumberRange::infinity(), {BigNumber(82805, 0), BigNumber(97200, 0)}, resolver);

    // starting at 03:00 on day 1, before everything that day
    std::vector<BigNumber> back = read(db, column, cor::BigNumberRange(BigNumber(0, 0), BigNumber(97200 - 7200, 0)),
                                       nabu::eIterateBackwards);
    REQUIRE(back.size() == 1);
    CHECK(back[0] == BigNumber(82805, 0));
}



// A day before the origin has a root chunk of -1, which the tree orders
// before day 0. A search from a day with no data reaches the day on the
// other side of the origin, starting at its first hour going forwards and
// at its last hour going backwards.
TEST_CASE("a search crosses the origin in both directions", "[radix_scheme]") {
    TempDatabaseRoot root;
    DatabaseImp db(root.mPath);
    const AddressResolver resolver = AddressResolver::singleDimension({60, 60, 24});
    REQUIRE(db.tryCreateNew(resolver));

    const ColumnName column("col");
    // 22:00 on day -1, 05:00 on day 0, and 05:00 on day 2
    write(db, column, cor::BigNumberRange::infinity(),
          {BigNumber(-7200, 0), BigNumber(18000, 0), BigNumber(2 * 86400 + 18000, 0)}, resolver);

    // forwards from 23:00 on day -1, after everything that day
    std::vector<BigNumber> forward = read(db, column, cor::BigNumberRange(BigNumber(-3600, 0), BigNumber(86400, 0)),
                                          nabu::eIterateForwards);
    REQUIRE(forward.size() == 1);
    CHECK(forward[0] == BigNumber(18000, 0));

    // backwards from 03:00 on day 1, which holds nothing, back past day 0
    // to day -1's last hours
    std::vector<BigNumber> backward = read(db, column,
                                           cor::BigNumberRange(BigNumber(-86400, 0), BigNumber(86400 + 10800, 0)),
                                           nabu::eIterateBackwards);
    REQUIRE(backward.size() == 2);
    CHECK(backward[0] == BigNumber(18000, 0));
    CHECK(backward[1] == BigNumber(-7200, 0));

    // and backwards from 03:00 on day 0, before everything that day
    backward = read(db, column, cor::BigNumberRange(BigNumber(-86400, 0), BigNumber(10800, 0)),
                    nabu::eIterateBackwards);
    REQUIRE(backward.size() == 1);
    CHECK(backward[0] == BigNumber(-7200, 0));

    // backwards from 03:20 on day 0, which holds nothing, into day -1,
    // where hour 3 holds 03:30 and then hour 2 holds 02:00: the search
    // must start from the end of day -1, and come back down through it
    // under day -1's root, not day 0's
    const ColumnName other("other");
    write(db, other, cor::BigNumberRange::infinity(), {BigNumber(-79200, 0), BigNumber(-73800, 0)}, resolver);
    backward = read(db, other, cor::BigNumberRange(BigNumber(-86400, 0), BigNumber(12000, 0)),
                    nabu::eIterateBackwards);
    REQUIRE(backward.size() == 2);
    CHECK(backward[0] == BigNumber(-73800, 0));
    CHECK(backward[1] == BigNumber(-79200, 0));
}

