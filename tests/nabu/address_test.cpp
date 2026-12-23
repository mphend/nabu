//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//
// Tests for nabu/address -- the multi-dimensional addressing types:
// Coordinate, PhysicalAddress, AddressResolver.

#include <iostream>
#include <limits>
#include <string>

#include <catch2/catch_test_macros.hpp>
#include <catch2/catch_tostring.hpp>

#include <nabu/address.h>
#include <nabu/address_resolver.h>

#include <mcor/big_number.h>
#include <mcor/mexception.h>

using nabu::AddressResolver;
using nabu::Coordinate;
using nabu::PhysicalAddress;


// ---------------------------------------------------------------------------
// Coordinate
// ---------------------------------------------------------------------------

TEST_CASE("Coordinate construction", "[address][coordinate]") {
    SECTION("default is empty") {
        Coordinate c;
        CHECK(c.empty());
        CHECK(c.size() == 0);
    }
    SECTION("single value -> one dimension") {
        Coordinate c(BigNumber(5, 0));
        REQUIRE(c.size() == 1);
        CHECK(c[0] == BigNumber(5, 0));
    }
    SECTION("pair -> two dimensions") {
        Coordinate c(BigNumber(3, 0), BigNumber(7, 0));
        REQUIRE(c.size() == 2);
        CHECK(c[0] == BigNumber(3, 0));
        CHECK(c[1] == BigNumber(7, 0));
    }
    SECTION("sized -> N zero-valued dimensions") {
        Coordinate c(4);
        REQUIRE(c.size() == 4);
        for (size_t i = 0; i < c.size(); i++)
            CHECK(c[i] == BigNumber(0, 0));
    }
}


TEST_CASE("Coordinate printing", "[address][coordinate]") {
    SECTION("empty prints as an empty string") {
        CHECK(Coordinate().print().empty());
        CHECK(Coordinate().printHex().empty());
    }
    SECTION("one dimension prints the bare value") {
        CHECK(Coordinate(BigNumber(5, 0)).print() == "5");
        CHECK_FALSE(Coordinate(BigNumber(5, 0)).printHex().empty());
    }
    SECTION("multiple dimensions print as a < ... > tuple") {
        std::string s = Coordinate(BigNumber(3, 0), BigNumber(7, 0)).print();
        CHECK(s.rfind("< ", 0) == 0);
        CHECK(s.find(" >") != std::string::npos);
        CHECK(s.find('3') != std::string::npos);
        CHECK(s.find('7') != std::string::npos);
    }
}


// ---------------------------------------------------------------------------
// PhysicalAddress
// ---------------------------------------------------------------------------

TEST_CASE("PhysicalAddress construction", "[address][physicaladdress]") {
    SECTION("default") {
        PhysicalAddress pa;
        CHECK(pa.mColumn.empty());
        CHECK(pa.mCoordinate.empty());
    }
    SECTION("from a column and a coordinate") {
        nabu::ColumnName col("mycolumn");
        PhysicalAddress pa(col, Coordinate(BigNumber(42, 0)));

        CHECK(pa.mCoordinate.size() == 1);
        CHECK(pa.mCoordinate[0] == BigNumber(42, 0));
    }
}


TEST_CASE("PhysicalAddress printing", "[address][physicaladdress]") {
    nabu::ColumnName col("mycolumn");
    PhysicalAddress pa(col, Coordinate(BigNumber(42, 0)));

    std::string s = pa.print();
    CHECK(s.find(col.getLiteral()) != std::string::npos);
    CHECK(s.find("42") != std::string::npos);
}


// ---------------------------------------------------------------------------
// AddressResolver
// ---------------------------------------------------------------------------

TEST_CASE("AddressResolver starts empty", "[address][resolver]") {
    AddressResolver ar;
    CHECK(ar.print().empty());
}


TEST_CASE("a default-constructed AddressResolver is unusable except for print()", "[address][resolver]") {
    AddressResolver ar;

    CHECK_THROWS_AS(ar.pushIntegerRadix({10}), cor::Exception);
    CHECK_THROWS_AS(ar.pushFractionalRadix({10}), cor::Exception);

    CHECK_THROWS_AS(ar.resolve(Coordinate(BigNumber(0, 0))), cor::Exception);

    CHECK_NOTHROW(ar.print());
}


TEST_CASE("AddressResolver::pushIntegerRadix / pushFractionalRadix", "[address][resolver]") {
    SECTION("a first period is accepted") {
        AddressResolver ar(1);
        CHECK_NOTHROW(ar.pushIntegerRadix({10}));
    }

    SECTION("a periods vector of the wrong size is rejected") {
        AddressResolver ar(2);
        CHECK_THROWS_AS(ar.pushIntegerRadix({10}), cor::Exception);
        CHECK_THROWS_AS(ar.pushIntegerRadix({10, 10, 10}), cor::Exception);
        CHECK_THROWS_AS(ar.pushFractionalRadix({10}), cor::Exception);
    }

    SECTION("a period of zero is rejected") {
        AddressResolver ar(1);
        CHECK_THROWS_AS(ar.pushIntegerRadix({0}), cor::Exception);
        CHECK_THROWS_AS(ar.pushFractionalRadix({0}), cor::Exception);
    }

    SECTION("a period of zero in just one dimension is rejected") {
        AddressResolver ar(2);
        CHECK_THROWS_AS(ar.pushIntegerRadix({10, 0}), cor::Exception);
    }

    SECTION("pushIntegerRadix(dimension, period) claims only that dimension") {
        AddressResolver ar(2);
        ar.pushIntegerRadix(0, 10);
        ar.pushIntegerRadix(0, 3);
        // dimension 1: untouched

        Coordinate c(BigNumber(35, 0), BigNumber(35, 0));
        nabu::ChunkPath location = ar.resolve(c);

        REQUIRE(location.size() == 2);
        REQUIRE(location[0].size() == 2);
        REQUIRE(location[1].size() == 0); // nothing pushed to dimension 1
    }

    SECTION("pushIntegerRadix(dimension, period) rejects an out-of-range dimension") {
        AddressResolver ar(2);
        CHECK_THROWS_AS(ar.pushIntegerRadix(2, 10), cor::Exception);
        CHECK_THROWS_AS(ar.pushFractionalRadix(2, 10), cor::Exception);
    }

    SECTION("pushIntegerRadix(dimension, period) rejects a zero period") {
        AddressResolver ar(2);
        CHECK_THROWS_AS(ar.pushIntegerRadix(0, 0), cor::Exception);
    }

    SECTION("integer and fractional chains are independent") {
        AddressResolver ar(1);
        ar.pushIntegerRadix({1});
        ar.pushFractionalRadix({10});
        ar.pushFractionalRadix({10});

        // one dimension; fractional chain has 2 layers, integer chain has 1
        Coordinate c(BigNumber(5, 250000000000000000ll, false));
        nabu::ChunkPath location = ar.resolve(c);

        REQUIRE(location.size() == 1);
        CHECK(location[0].size() == 3); // 2 fractional + 1 integer
    }
}


TEST_CASE("AddressResolver::resolve decomposes a mixed-radix integer chain correctly", "[address][resolver]") {
    // periods = {10, 3, 2}: leaf bucket is 10 units wide, 3 leaves per
    // middle bucket, 2 middle buckets per (unbounded) root bucket.
    // Expected chunks below were hand-computed from that definition.
    std::vector<unsigned int> periods = {10, 3, 2};

    AddressResolver ar(1);
    for (unsigned int p : periods)
        ar.pushIntegerRadix(0, p);

    struct Case { int64_t value; nabu::Chunk expected[3]; };
    const Case cases[] = {
        {0,     {0, 0, 0}},
        {1,     {0, 0, 0}},
        {9,     {0, 0, 0}},
        {10,    {1, 0, 0}},
        {29,    {2, 0, 0}},
        {30,    {0, 1, 0}},
        {59,    {2, 1, 0}},
        {60,    {0, 0, 1}},
        {12345, {1, 1, 205}},
    };

    for (const Case &c : cases) {
        nabu::ChunkPath cp = ar.resolve(Coordinate(BigNumber(c.value, 0)));

        REQUIRE(cp.size() == 1);
        REQUIRE(cp[0].size() == 3);
        CHECK(cp[0][0] == c.expected[0]);
        CHECK(cp[0][1] == c.expected[1]);
        CHECK(cp[0][2] == c.expected[2]);
    }
}


TEST_CASE("AddressResolver::reconstruct inverts resolve() to the leaf bucket's range", "[address][resolver]") {
    std::vector<unsigned int> periods = {10, 3, 2};

    AddressResolver ar(1);
    for (unsigned int p : periods)
        ar.pushIntegerRadix(0, p);

    struct Case { int64_t value; int64_t first, final; };
    const Case cases[] = {
        {0,      0,    9},
        {1,      0,    9},
        {9,      0,    9},
        {10,    10,   19},
        {29,    20,   29},
        {30,    30,   39},
        {59,    50,   59},
        {60,    60,   69},
        {12345, 12340, 12349},
    };

    // no fractional chain was pushed, so reconstruct() maximizes precision
    // at the end of the bucket, exactly as UtcTimeScheme::getTime() did
    const int64_t maxAttoseconds = 999999999999999999ll;

    for (const Case &c : cases) {
        nabu::ChunkPath cp = ar.resolve(Coordinate(BigNumber(c.value, 0)));
        cor::BigNumberRange actual = ar.reconstruct(0, cp[0]);

        CHECK(actual.first() == BigNumber(c.first, 0));
        CHECK(actual.final() == BigNumber(c.final, maxAttoseconds));
    }
}


TEST_CASE("AddressResolver::resolve", "[address][resolver]") {
    SECTION("no radixes pushed resolves to an empty row") {
        AddressResolver ar(1);
        nabu::ChunkPath location = ar.resolve(Coordinate(BigNumber(5, 0)));

        REQUIRE(location.size() == 1);
        CHECK(location[0].empty());
    }

    SECTION("an unusable (default-constructed) resolver throws") {
        AddressResolver ar;
        CHECK_THROWS_AS(ar.resolve(Coordinate(BigNumber(0, 0))), cor::Exception);
    }

    SECTION("a coordinate of the wrong dimension count throws") {
        AddressResolver ar(1);
        ar.pushIntegerRadix({10});

        CHECK_THROWS_AS(ar.resolve(Coordinate(BigNumber(1, 0), BigNumber(2, 0))), cor::Exception);
    }

    SECTION("a dimension with no explicit radixes resolves to an empty row") {
        AddressResolver ar(2);
        ar.pushIntegerRadix(0, 10);
        ar.pushIntegerRadix(0, 3);
        // dimension 1: nothing explicitly pushed

        Coordinate coordinate(BigNumber(35, 0), BigNumber(99, 0));
        nabu::ChunkPath location = ar.resolve(coordinate);

        REQUIRE(location.size() == 2);
        CHECK(location[0].size() == 2);
        CHECK(location[1].size() == 0);
    }
}


// ---------------------------------------------------------------------------
// AddressResolver::resolveColumnRow / columnHashDepth
// ---------------------------------------------------------------------------

TEST_CASE("AddressResolver::resolveColumnRow", "[address][resolver]") {
    SECTION("resolves to a row of columnHashDepth() Chunks") {
        nabu::ColumnName col("mycolumn");
        nabu::ChunkRow row = AddressResolver::resolveColumnRow(col);

        REQUIRE(row.size() == AddressResolver::columnHashDepth());
    }

    SECTION("is deterministic for the same column") {
        nabu::ColumnName col("mycolumn");
        CHECK(AddressResolver::resolveColumnRow(col).getLiteral() ==
              AddressResolver::resolveColumnRow(col).getLiteral());
    }
}


// Each set of hash layers has its own depth and width: a row has one
// Chunk per layer, each below 2^width.
TEST_CASE("column and label hash rows use their own depth and width", "[address][resolver]") {
    for (int i = 0; i < 200; i++) {
        const std::string name = "name" + std::to_string(i);

        nabu::ChunkRow column = AddressResolver::resolveColumnRow(nabu::ColumnName(name));
        REQUIRE(column.size() == AddressResolver::columnHashDepth());
        for (size_t l = 0; l < column.size(); l++)
            CHECK(column.at(l) < (nabu::Chunk(1) << AddressResolver::columnHashBits()));

        nabu::ChunkRow label = AddressResolver::resolveLabelRow(name);
        REQUIRE(label.size() == AddressResolver::labelHashDepth());
        for (size_t l = 0; l < label.size(); l++)
            CHECK(label.at(l) < (nabu::Chunk(1) << AddressResolver::labelHashBits()));
    }
}


// The tree orders a row's root chunk as a signed value, so each infinity
// must resolve beyond every real value, before the origin as well as after.
TEST_CASE("AddressResolver resolves infinities beyond every real value", "[address][resolver]") {
    AddressResolver r = AddressResolver::singleDimension({60, 60, 24});
    auto root = [&](const BigNumber &v) {
        nabu::ChunkRow row = r.resolveRow(0, v);
        return (int32_t) row.at(row.size() - 1);
    };
    const int32_t negative = root(BigNumber::maxNegative());
    const int32_t positive = root(BigNumber::maxPositive());
    for (int64_t t : {(int64_t) -1000000000, (int64_t) -86401, (int64_t) -1, (int64_t) 0, (int64_t) 86400,
                      (int64_t) 1000000000}) {
        CHECK(negative < root(BigNumber(t, 0)));
        CHECK(positive > root(BigNumber(t, 0)));
    }
}


// Fractional periods are fan-outs dividing one whole second, finest first:
// {10, 10, 10} splits a second into tenths, each tenth into hundredths, and
// each hundredth into millisecond leaves. The integer chain starts at one
// second, so {1, 60} holds the second within its minute, then the minute.
TEST_CASE("AddressResolver resolves a fractional chain within its second", "[address][resolver]") {
    AddressResolver ar(1);
    ar.pushFractionalRadix(0, 10);
    ar.pushFractionalRadix(0, 10);
    ar.pushFractionalRadix(0, 10);
    ar.pushIntegerRadix(0, 1);
    ar.pushIntegerRadix(0, 60);

    const int64_t ms = 1000000000000000ll;
    struct Case { int64_t seconds, attos; nabu::Chunk expected[5]; };
    const Case cases[] = {
        {0, 0, {0, 0, 0, 0, 0}},
        {5, 123 * ms, {3, 2, 1, 5, 0}},
        {5, 123 * ms + ms - 1, {3, 2, 1, 5, 0}},
        {5, 124 * ms, {4, 2, 1, 5, 0}},
        {6, 123 * ms, {3, 2, 1, 6, 0}},
        {65, 999 * ms, {9, 9, 9, 5, 1}},
        {-1, 500 * ms, {0, 0, 5, 59, (nabu::Chunk) -1}},
    };

    for (const Case &c : cases) {
        nabu::ChunkRow row = ar.resolveRow(0, BigNumber(c.seconds, c.attos));
        REQUIRE(row.size() == 5);
        for (size_t i = 0; i < 5; i++)
            CHECK(row[i] == c.expected[i]);

        // and each row spans exactly its own millisecond
        int64_t leaf = c.attos / ms * ms;
        cor::BigNumberRange span = ar.reconstruct(0, row);
        CHECK(span.first() == BigNumber(c.seconds, leaf));
        CHECK(span.final() == BigNumber(c.seconds, leaf + ms - 1));
    }
}


TEST_CASE("AddressResolver rejects fractional chains that do not divide a second", "[address][resolver]") {
    SECTION("a product of fractional periods must divide 10^18") {
        AddressResolver ar(1);
        CHECK_THROWS_AS(ar.pushFractionalRadix(0, 3), cor::Exception);
        ar.pushFractionalRadix(0, 1000000000);
        ar.pushFractionalRadix(0, 1000000000);
        CHECK_THROWS_AS(ar.pushFractionalRadix(0, 10), cor::Exception);
        CHECK_THROWS_AS(ar.pushFractionalRadix({2}), cor::Exception);
    }

    SECTION("the integer chain above a fractional chain must start at one second") {
        AddressResolver ar(1);
        ar.pushFractionalRadix(0, 1000);
        CHECK_THROWS_AS(ar.resolveRow(0, BigNumber(5, 0)), cor::Exception);
        ar.pushIntegerRadix(0, 60);
        CHECK_THROWS_AS(ar.resolveRow(0, BigNumber(5, 0)), cor::Exception);
        CHECK_THROWS_AS(ar.reconstruct(0, nabu::ChunkRow(2)), cor::Exception);

        Json::Value v;
        ar.toJson(v);
        AddressResolver loaded;
        CHECK_THROWS_AS(loaded.fromJson(v), cor::Exception);
    }

    SECTION("a fractional period that does not divide a second is rejected from JSON") {
        AddressResolver ar(1);
        ar.pushIntegerRadix(0, 1);
        Json::Value v;
        ar.toJson(v);
        v[0]["fractional"].append(7);
        AddressResolver loaded;
        CHECK_THROWS_AS(loaded.fromJson(v), cor::Exception);
    }
}


// An integer period is the size of its layer's buckets, so a layer's
// chunks run up to the next coarser period; a fractional period is a
// fan-out, so its chunks run up to the period itself.
TEST_CASE("AddressResolver::lastChunk is the largest chunk each layer holds", "[address][resolver]") {
    AddressResolver integer = AddressResolver::singleDimension({24, 60, 60});
    CHECK(integer.lastChunk(0, 0) == 59);
    CHECK(integer.lastChunk(0, 1) == 59);
    CHECK((int32_t) integer.lastChunk(0, 2) == std::numeric_limits<int32_t>::max());
    CHECK_THROWS_AS(integer.lastChunk(0, 3), cor::Exception);

    AddressResolver mixed(1);
    mixed.pushFractionalRadix(0, 10);
    mixed.pushFractionalRadix(0, 100);
    mixed.pushIntegerRadix(0, 1);
    mixed.pushIntegerRadix(0, 60);
    mixed.pushIntegerRadix(0, 24);
    CHECK(mixed.lastChunk(0, 0) == 9);
    CHECK(mixed.lastChunk(0, 1) == 99);
    CHECK(mixed.lastChunk(0, 2) == 59);
    CHECK(mixed.lastChunk(0, 3) == 23);
    CHECK((int32_t) mixed.lastChunk(0, 4) == std::numeric_limits<int32_t>::max());

    // every real moment lies within the last chunks
    nabu::ChunkRow row = mixed.resolveRow(0, BigNumber(86399, 999999999999999999ll));
    for (size_t i = 0; i + 1 < row.size(); i++)
        CHECK(row[i] == mixed.lastChunk(0, i));
}
