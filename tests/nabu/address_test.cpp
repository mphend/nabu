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

#include <string>

#include <catch2/catch_test_macros.hpp>
#include <catch2/catch_tostring.hpp>

#include <nabu/address.h>
#include <nabu/column_name.h>

#include <mcor/big_number.h>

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
        ColumnName col("dasi/boulder/raw");
        PhysicalAddress pa(col, Coordinate(BigNumber(42, 0)));

        CHECK(pa.mCoordinate.size() == 1);
        CHECK(pa.mCoordinate[0] == BigNumber(42, 0));
        REQUIRE(pa.mColumnHash.size() == 1);
        CHECK(pa.mColumnHash[0] == col.hash());
    }
}


TEST_CASE("PhysicalAddress printing", "[address][physicaladdress]") {
    ColumnName col("dasi/boulder/raw");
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


TEST_CASE("AddressResolver::pushRadix", "[address][resolver]") {
    // TODO: write once pushRadix() is finalized.  Coverage to add:
    //   - a first radix is accepted and appears in print()
    //   - a subsequent radix of a different dimension is rejected
    //   - a radix whose set bits are not contiguous is rejected
    //   - a radix that overlaps bits already claimed is rejected
    //   - a radix that is not contiguous with the previously pushed bits
    //     is rejected
    //   - a run of well-formed, non-overlapping, contiguous radixes stacks
    SKIP("AddressResolver::pushRadix() is not yet finalized");
}


TEST_CASE("AddressResolver::resolve", "[address][resolver]") {
    // TODO: write once resolve() is implemented.  Coverage to add:
    //   - resolving a layer >= the number of pushed radixes throws
    //   - a physical address resolves to the expected hierarchical Coordinate
    //     for each layer
    //   - the remainder Coordinate carries the unresolved low-order portion
    //   - round-trip: resolving every layer and recombining reproduces the
    //     original physical coordinate
    SKIP("AddressResolver::resolve() is not yet implemented");
}
