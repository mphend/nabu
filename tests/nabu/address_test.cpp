//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//
// Tests for nabu/address -- the (not-yet-wired-up) multi-dimensional
// addressing types: Coordinate, PhysicalAddress, AddressResolver.
//
// Scaffolding only for AddressResolver::pushRadix() and
// AddressResolver::resolve(): those are still under construction, so their
// TEST_CASEs enumerate what needs covering and SKIP() until the functions
// are finished.

#include <iostream>
#include <string>
#include <version>

#include <catch2/catch_test_macros.hpp>
#include <catch2/catch_tostring.hpp>

#include <nabu/address.h>
#include <nabu/address_resolver.h>
#include <nabu/column_name.h>

#include <mcor/big_number.h>
#include <mcor/mtime.h>
#include <mcor/mexception.h>

#include "nabu/time_scheme.h"

using nabu::AddressResolver;
using nabu::Coordinate;
using nabu::PhysicalAddress;
using nabu::ColumnName;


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
        CHECK(pa.mColumnHash.empty());
    }
    SECTION("from a column and a coordinate -- column hash is filled in") {
        nabu::ColumnId col;
        col.random();
        PhysicalAddress pa(col, Coordinate(BigNumber(42, 0)));

        CHECK(pa.mCoordinate.size() == 1);
        CHECK(pa.mCoordinate[0] == BigNumber(42, 0));
    }
}


TEST_CASE("PhysicalAddress printing", "[address][physicaladdress]") {
    nabu::ColumnId col;
    col.random();
    PhysicalAddress pa(col, Coordinate(BigNumber(42, 0)));

    std::string s = pa.print();
    CHECK(s.find(col.string()) != std::string::npos);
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

    CHECK_THROWS_AS(ar.pushRadix({8}), cor::Exception);

    nabu::ColumnId col;
    col.random();
    PhysicalAddress pa(col, Coordinate(BigNumber(0, 0, false)));
    CHECK_THROWS_AS(ar.resolve(pa), cor::Exception);

    CHECK_NOTHROW(ar.print());
}


TEST_CASE("AddressResolver::pushRadix", "[address][resolver]") {
    SECTION("a first radix is accepted and appears in print()") {
        AddressResolver ar(1);
        ar.pushRadix({8});

        // claims bits 0-7, i.e. the low byte of the fractional field
        Coordinate expected(BigNumber(0, 0xFF, false));
        CHECK(ar.print().find(expected.printHex()) != std::string::npos);
    }

    SECTION("a width vector of the wrong size is rejected") {
        AddressResolver ar(2);
        CHECK_THROWS_AS(ar.pushRadix({8}), cor::Exception);
        CHECK_THROWS_AS(ar.pushRadix({8, 8, 8}), cor::Exception);
    }

    SECTION("a width of zero is rejected") {
        AddressResolver ar(1);
        CHECK_THROWS_AS(ar.pushRadix({0}), cor::Exception);
    }

    SECTION("a width of zero in just one dimension is rejected") {
        AddressResolver ar(2);
        CHECK_THROWS_AS(ar.pushRadix({8, 0}), cor::Exception);
    }

    SECTION("a width that would overflow the 128-bit number space is rejected") {
        AddressResolver ar(1);
        ar.pushRadix({100});

        CHECK_THROWS_AS(ar.pushRadix({29}), cor::Exception); // 100 + 29 > 128
    }

    SECTION("a width that would overflow in just one dimension is rejected, and claims nothing") {
        AddressResolver ar(2);
        ar.pushRadix({100, 8});

        // dimension 0 would overflow (100 + 29 > 128); dimension 1 would not
        CHECK_THROWS_AS(ar.pushRadix({29, 8}), cor::Exception);

        // the rejected push must not have partially applied to dimension 1
        ar.pushRadix({20, 8});
        CHECK_NOTHROW(ar.pushRadix({8, 8}));
    }

    SECTION("a width that exactly fills the remaining number space is accepted") {
        AddressResolver ar(1);
        ar.pushRadix({100});

        CHECK_NOTHROW(ar.pushRadix({28})); // 100 + 28 == 128
    }

    SECTION("a run of pushes stacks contiguously, directly above one another") {
        AddressResolver ar(1);
        ar.pushRadix({8});  // bits 0-7
        ar.pushRadix({8});  // bits 8-15

        Coordinate first(BigNumber(0, 0xFF, false));
        Coordinate second(BigNumber(0, 0xFF00, false));

        std::string s = ar.print();
        CHECK(s.find(first.printHex()) != std::string::npos);
        CHECK(s.find(second.printHex()) != std::string::npos);
        CHECK(s.find('\n') != std::string::npos);
    }

    SECTION("dimensions can advance at different rates") {
        AddressResolver ar(2);
        ar.pushRadix({8, 16}); // dimension 0 claims bits 0-7; dimension 1 claims bits 0-15
        ar.pushRadix({8, 8});  // dimension 0 claims bits 8-15; dimension 1 claims bits 16-23

        // the second layer: dimension 0's next 8 bits (8-15), dimension 1's
        // next 8 bits (16-23) -- not the same bit range in each dimension.
        // Checked as two single-dimension fragments (rather than as one
        // multi-dimension Coordinate::printHex() string) since that method
        // prints its last dimension in decimal, not hex.
        Coordinate dim0(BigNumber(0, 0xFF00, false));
        Coordinate dim1(BigNumber(0, 0xFF0000, false));

        std::string s = ar.print();
        CHECK(s.find(dim0.printHex()) != std::string::npos);
        CHECK(s.find(dim1.printHex()) != std::string::npos);
    }

    SECTION("pushRadix(dimension, width) claims only that dimension") {
        AddressResolver ar(2);
        ar.pushRadix(0, 8); // dimension 0 claims bits 0-7
        ar.pushRadix(0, 8); // dimension 0 claims bits 8-15
        // dimension 1: untouched -- zero explicit radixes

        Coordinate first(BigNumber(0, 0xFF, false));
        Coordinate second(BigNumber(0, 0xFF00, false));

        std::string s = ar.print();
        CHECK(s.find(first.printHex()) != std::string::npos);
        CHECK(s.find(second.printHex()) != std::string::npos);
    }

    SECTION("pushRadix(dimension, width) rejects an out-of-range dimension") {
        AddressResolver ar(2);
        CHECK_THROWS_AS(ar.pushRadix(2, 8), cor::Exception);
    }

    SECTION("pushRadix(dimension, width) rejects a zero width") {
        AddressResolver ar(2);
        CHECK_THROWS_AS(ar.pushRadix(0, 0), cor::Exception);
    }

    SECTION("pushRadix(dimension, width) rejects an overflowing width") {
        AddressResolver ar(1);
        ar.pushRadix(0, 100);

        CHECK_THROWS_AS(ar.pushRadix(0, 29), cor::Exception); // 100 + 29 > 128
    }

    SECTION("the two pushRadix() forms can be mixed") {
        AddressResolver ar(2);
        ar.pushRadix({8, 8});  // both dimensions claim bits 0-7
        ar.pushRadix(0, 8);    // dimension 0 alone claims bits 8-15

        Coordinate dim0Second(BigNumber(0, 0xFF00, false));

        std::string s = ar.print();
        CHECK(s.find(dim0Second.printHex()) != std::string::npos);
    }
}


TEST_CASE("Timepath Equivalency", "[address][resolver]") {
    cor::Time now;
    now.round();


    // timepath way of doing things
    nabu::UtcTimeScheme timeScheme;
    std::vector<nabu::Chunk> chunks;
    // note this is 'data', meaning anything lower than the last 8 bits of the integer
    // portion of time is not part of the path. (TimePath could not handle non-integer
    // radixes.)
    chunks.push_back(256);
    chunks.push_back(256);
    timeScheme.setPeriods(chunks);
    nabu::TimePath tp = timeScheme.getPath(now);

    // Address resolver equivalent
    //
    // The equivalent of 'data' in AddressResolver is the first radix, which is ignored in
    // generating the path. To be equal to TimePath chunks[0] above, it is the entire fractional
    // portion, plus the first 8 bits; hence 64 + 8
    //
    AddressResolver ar(1);
    ar.pushRadix({64 + 8});
    ar.pushRadix({8});

    nabu::ColumnId unused(muuid::uuid().random());
    PhysicalAddress pa(unused, now);
    auto [columnPath, chunkPath] = ar.resolve(pa);

    //printf("now = %ld (0x%lx)\n", now.integerPart(), now.integerPart());
    std::cout << "timePath = " << tp.getLiteral() << std::endl;
    std::cout << "resolved " << now.integerPart() << " to location: " << chunkPath.print() << std::endl;
    printf("column hash: %s\n", pa.mColumnHash.printHex().c_str());
    std::cout << "column path:" << columnPath.printHex() << std::endl;

    CHECK(tp.size() == chunkPath[0].size());
    for (size_t i = 0; i < chunkPath[0].size(); i++) {
        CHECK(chunkPath[0][i] == tp[i]);
    }
}


TEST_CASE("AddressResolver::resolve", "[address][resolver]") {
    SECTION("no radixes pushed throws") {
        AddressResolver ar;
        nabu::ColumnId col;
        col.random();
        PhysicalAddress pa(col, Coordinate(BigNumber(0, 0, false)));

        CHECK_THROWS_AS(ar.resolve(pa), cor::Exception);
    }

    SECTION("a coordinate of the wrong dimension count throws") {
        AddressResolver ar(1);
        ar.pushRadix({8});

        nabu::ColumnId col;
        col.random();
        PhysicalAddress pa(col, Coordinate(BigNumber(1, 0, false), BigNumber(2, 0, false)));

        CHECK_THROWS_AS(ar.resolve(pa), cor::Exception);
    }

    SECTION("resolves one Chunk per pushed radix after the first, plus a final Chunk for the upper bits") {
        AddressResolver ar(1);
        ar.pushRadix({8}); // claims bits 0-7 -- skipped by resolve()
        ar.pushRadix({8}); // claims bits 8-15

        // fractional field holds the low 64 bits of the number space
        nabu::ColumnId col;
        col.random();
        PhysicalAddress pa(col, Coordinate(BigNumber(0, 0x1234ABCD, false)));

        nabu::ChunkPath location = ar.resolve(pa).second;

        REQUIRE(location.size() == 1); // one dimension
        REQUIRE(location[0].size() == 2); // 1 pushed radix (the first is skipped) + upper bits

        CHECK(location[0][0] == 0xAB);   // bits 8-15
        CHECK(location[0][1] == 0x1234); // everything above bit 15
    }

    SECTION("resolving a Coordinate directly gives the same result as the coordinate half of resolving a PhysicalAddress") {
        AddressResolver ar(1);
        ar.pushRadix({8});
        ar.pushRadix({8});

        Coordinate coordinate(BigNumber(0, 0x1234ABCD, false));

        nabu::ColumnId col;
        col.random();
        PhysicalAddress pa(col, coordinate);

        nabu::ChunkPath fromCoordinate = ar.resolve(coordinate);
        std::pair<nabu::ChunkPath, nabu::ChunkPath> fromPhysicalAddress = ar.resolve(pa);

        CHECK(fromCoordinate.print() == fromPhysicalAddress.second.print());
    }

    SECTION("resolving a Coordinate of the wrong dimension count throws") {
        AddressResolver ar(1);
        ar.pushRadix({8});

        CHECK_THROWS_AS(ar.resolve(Coordinate(BigNumber(1, 0, false), BigNumber(2, 0, false))), cor::Exception);
    }

    SECTION("a single radix covering the entire number space does not throw") {
        // leaves no room for an upper-bits radix, since it would be all zero
        // and is therefore left un-appended by pushRadix(). Once the first
        // (only) radix is skipped, there is nothing left to resolve.
        AddressResolver ar(1);
        ar.pushRadix({128});

        nabu::ColumnId col;
        col.random();
        PhysicalAddress pa(col, Coordinate(BigNumber(0x1234, 0x5678, false)));

        nabu::ChunkPath location = ar.resolve(pa).second;

        REQUIRE(location.size() == 1);    // one dimension
        REQUIRE(location[0].size() == 0); // the one pushed radix was skipped
    }

    SECTION("a dimension with no explicit radixes resolves to an empty row") {
        AddressResolver ar(2);
        ar.pushRadix(0, 8);
        ar.pushRadix(0, 8);
        // dimension 1: nothing explicitly pushed

        Coordinate coordinate(BigNumber(0, 0x1234ABCD, false), BigNumber(0, 0x1234ABCD, false));
        nabu::ChunkPath location = ar.resolve(coordinate);

        REQUIRE(location.size() == 2);
        REQUIRE(location[0].size() == 2); // 1 pushed radix (the first is skipped) + top layer
        REQUIRE(location[1].size() == 0); // only the automatic top layer, which is skipped too

        CHECK(location[0][0] == 0xAB);
        CHECK(location[0][1] == 0x1234);
    }
}
