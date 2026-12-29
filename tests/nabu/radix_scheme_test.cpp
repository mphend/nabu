//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//
// Tests that data written to columns with various radix schemes, including
// fractional-second layers, reads back completely in both directions.

#include <algorithm>
#include <filesystem>
#include <map>
#include <random>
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

const int64_t kAttosPerSecond = 1000000000000000000ll;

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


// A backward read that finds nothing in one node moves to the previous
// node and starts from its last chunk at every finer layer. Under
// {24, 60, 60} the finest chunk counts 24-second leaves within a 1440-
// second bucket, so it runs to 59, not to 23.
TEST_CASE("a backward read reaches every leaf of an earlier node", "[radix_scheme]") {
    TempDatabaseRoot root;
    DatabaseImp db(root.mPath);
    REQUIRE(db.tryCreateNew(AddressResolver::singleDimension({60, 60, 24})));

    const AddressResolver resolver = AddressResolver::singleDimension({24, 60, 60});
    const ColumnName column("col");
    // 1416 is the last leaf (chunk 59) of the first 1440-second bucket;
    // 1680 is leaf 10 of the second
    write(db, column, cor::BigNumberRange::infinity(), {BigNumber(1416, 0), BigNumber(1680, 0)}, resolver);

    // starting at leaf 5 of the second bucket, below everything in it
    std::vector<BigNumber> back = read(db, column, cor::BigNumberRange(BigNumber(0, 0), BigNumber(1560, 0)),
                                       nabu::eIterateBackwards);
    REQUIRE(back.size() == 1);
    CHECK(back[0] == BigNumber(1416, 0));
}



// The same, one layer up: moving back to the previous day, a backward read
// starts from that day's last hour, not from the hour it started at.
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


namespace {

const int64_t kMs = kAttosPerSecond / 1000;

// {10, 10, 10} divides each second into millisecond leaves, under whole
// seconds, minutes and hours
AddressResolver millisecondResolver() {
    AddressResolver r(1);
    for (unsigned int p : {10u, 10u, 10u})
        r.pushFractionalRadix(0, p);
    for (unsigned int p : {1u, 60u, 60u})
        r.pushIntegerRadix(0, p);
    return r;
}

// moments on both sides of the origin, several sharing a millisecond leaf,
// a second, or a fraction with a moment in another second; ascending
const std::vector<BigNumber> kFractionalTimes = {
    BigNumber(-3601, 250 * kMs),
    BigNumber(-1, 500 * kMs),
    BigNumber(-1, 999 * kMs + 1),
    BigNumber(0, 0),
    BigNumber(0, 1),
    BigNumber(0, kMs / 2),
    BigNumber(0, kMs),
    BigNumber(0, 999 * kMs),
    BigNumber(1, 0),
    BigNumber(1, 500 * kMs),
    BigNumber(2, 500 * kMs),
    BigNumber(59, 999 * kMs + kMs - 1),
    BigNumber(60, 0),
    BigNumber(3600, 250 * kMs),
};

void prepare(DatabaseImp &db, const ColumnName &column) {
    REQUIRE(db.tryCreateNew(AddressResolver::singleDimension({60, 60, 24})));
    write(db, column, cor::BigNumberRange::infinity(), kFractionalTimes, millisecondResolver());
}

}


TEST_CASE("fractional times read back completely in both directions", "[radix_scheme]") {
    TempDatabaseRoot root;
    DatabaseImp db(root.mPath);
    const ColumnName column("col");
    prepare(db, column);

    CHECK(read(db, column, cor::BigNumberRange::infinity(), nabu::eIterateForwards) == kFractionalTimes);

    std::vector<BigNumber> reversed(kFractionalTimes.rbegin(), kFractionalTimes.rend());
    CHECK(read(db, column, cor::BigNumberRange::infinity(), nabu::eIterateBackwards) == reversed);
}


TEST_CASE("a read over part of a second returns only that part", "[radix_scheme]") {
    TempDatabaseRoot root;
    DatabaseImp db(root.mPath);
    const ColumnName column("col");
    prepare(db, column);

    // from half a millisecond to the last attosecond of the second
    const cor::BigNumberRange range(BigNumber(0, kMs / 2), BigNumber(0, kAttosPerSecond - 1));
    const std::vector<BigNumber> expected = {BigNumber(0, kMs / 2), BigNumber(0, kMs), BigNumber(0, 999 * kMs)};
    CHECK(read(db, column, range, nabu::eIterateForwards) == expected);

    std::vector<BigNumber> reversed(expected.rbegin(), expected.rend());
    CHECK(read(db, column, range, nabu::eIterateBackwards) == reversed);
}


// A write's range is the full content for that span, so a write over part
// of a second replaces only what lies in that part, even where it shares a
// millisecond leaf with a moment outside it.
TEST_CASE("a write over part of a second replaces only that part", "[radix_scheme]") {
    TempDatabaseRoot root;
    DatabaseImp db(root.mPath);
    const ColumnName column("col");
    prepare(db, column);

    const cor::BigNumberRange range(BigNumber(0, 1), BigNumber(0, kMs));
    write(db, column, range, {BigNumber(0, 7)}, millisecondResolver());

    std::vector<BigNumber> expected;
    for (const BigNumber &t : kFractionalTimes) {
        if (!range.in(t))
            expected.push_back(t);
    }
    expected.insert(expected.begin() + 4, BigNumber(0, 7));
    CHECK(read(db, column, cor::BigNumberRange::infinity(), nabu::eIterateForwards) == expected);
}



// Writes random batches, as the stress tests do: each record at a random
// quarter millisecond of its own second, each range starting and ending
// partway through a second, on both sides of the origin. After every
// write, reads over all time in both directions, and over a random range,
// must match a model of what the writes leave behind.
TEST_CASE("random fractional writes read back as written", "[radix_scheme]") {
    TempDatabaseRoot root;
    DatabaseImp db(root.mPath);
    REQUIRE(db.tryCreateNew(AddressResolver::singleDimension({60, 60, 24})));

    AddressResolver resolver(1);
    SECTION("quarter-millisecond leaves") {
        resolver.pushFractionalRadix(0, 4);
        resolver.pushFractionalRadix(0, 1000);
        resolver.pushIntegerRadix(0, 1);
        resolver.pushIntegerRadix(0, 60);
    }
    SECTION("millisecond leaves under days") {
        resolver.pushFractionalRadix(0, 1000);
        for (unsigned int p : {1u, 60u, 60u, 24u})
            resolver.pushIntegerRadix(0, p);
    }
    SECTION("millisecond leaves in three decimal layers") {
        for (unsigned int p : {10u, 10u, 10u})
            resolver.pushFractionalRadix(0, p);
        resolver.pushIntegerRadix(0, 1);
        resolver.pushIntegerRadix(0, 100);
    }
    SECTION("100-second leaves") {
        resolver.pushIntegerRadix(0, 100);
    }
    SECTION("minute leaves") {
        for (unsigned int p : {60u, 60u, 24u})
            resolver.pushIntegerRadix(0, p);
    }
    SECTION("24-second leaves") {
        for (unsigned int p : {24u, 60u, 60u})
            resolver.pushIntegerRadix(0, p);
    }

    const ColumnName column("col");
    const int64_t steps = 4000;
    const int64_t step = kAttosPerSecond / steps;
    const int batchSize = 5;
    std::mt19937 rng(1);
    auto pick = [&](int64_t low, int64_t high) { return std::uniform_int_distribution<int64_t>(low, high)(rng); };
    auto partway = [&](int64_t second, int64_t lowStep, int64_t highStep) {
        return BigNumber(second, std::min(pick(lowStep, highStep) * step, kAttosPerSecond - 1));
    };

    std::vector<BigNumber> model; // ascending
    for (int iteration = 0; iteration < 200; iteration++) {
        const int64_t start = pick(-150, 150);
        std::vector<BigNumber> times;
        for (int i = 0; i < batchSize; i++)
            times.push_back(BigNumber(start + i, pick(0, steps - 1) * step));
        const cor::BigNumberRange range(partway(start, 0, times.front().fractionalPart() / step),
                                        partway(start + batchSize - 1, times.back().fractionalPart() / step, steps));
        INFO("iteration " << iteration << ", write over " << range.print());
        write(db, column, range, times, resolver);

        model.erase(std::remove_if(model.begin(), model.end(), [&](const BigNumber &t) { return range.in(t); }),
                    model.end());
        model.insert(model.end(), times.begin(), times.end());
        std::sort(model.begin(), model.end());

        CHECK(read(db, column, cor::BigNumberRange::infinity(), nabu::eIterateForwards) == model);
        std::vector<BigNumber> reversed(model.rbegin(), model.rend());
        CHECK(read(db, column, cor::BigNumberRange::infinity(), nabu::eIterateBackwards) == reversed);

        const int64_t from = pick(-160, 160);
        const cor::BigNumberRange span(partway(from, 0, steps - 1), partway(from + pick(1, 20), 0, steps));
        INFO("read over " << span.print());
        std::vector<BigNumber> within;
        for (const BigNumber &t : model) {
            if (span.in(t))
                within.push_back(t);
        }
        CHECK(read(db, column, span, nabu::eIterateForwards) == within);
        std::reverse(within.begin(), within.end());
        CHECK(read(db, column, span, nabu::eIterateBackwards) == within);
    }
}
