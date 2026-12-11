//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//
// Unit tests for cor's BigNumber -- the unit-agnostic fixed-point value that
// backs cor::Time.  Exercises construction, normalization, accessors, the
// arithmetic and comparison operators, the +/-infinity sentinels, and the
// string/hex formatting round-trips.

#include <cstdint>
#include <string>

#include <catch2/catch_test_macros.hpp>
#include <catch2/catch_approx.hpp>
#include <catch2/catch_tostring.hpp>

#include <mcor/big_number.h>
#include <mcor/json_time.h>
#include <mcor/mtime.h>
#include <mcor/timerange.h>
#include <mcor/mexception.h>

using Catch::Approx;

namespace {
// BigNumber's fractional field spans one integer unit; this is that scale
// (1e18), matching ATTOS_PER_INTEGER in big_number.cpp.
constexpr int64_t kUnit = 1000000000000000000LL;
}

// Make failing assertions readable instead of "{?} == {?}".
namespace Catch {
template <>
struct StringMaker<BigNumber> {
    static std::string convert(const BigNumber &n) { return n.print(); }
};
}


TEST_CASE("BigNumber default construction is zero", "[bignumber]") {
    BigNumber n;

    CHECK(n.integerPart() == 0);
    CHECK(n.fractionalPart() == 0);
    CHECK(static_cast<double>(n) == Approx(0.0));
    CHECK(n == BigNumber(0, 0));

    // no "unset" numeric value is meaningful, so a default-constructed
    // BigNumber is invalid until given an explicit value
    CHECK_FALSE(n.valid());
}


TEST_CASE("BigNumber accessors get and set the two fields", "[bignumber]") {
    BigNumber n(3, 250);
    CHECK(n.integerPart() == 3);
    CHECK(n.fractionalPart() == 250);

    n.integerPart(-7);
    CHECK(n.integerPart() == -7);

    n.fractionalPart(500);
    CHECK(n.fractionalPart() == 500);

    SECTION("the unnormalized constructor stores fields verbatim") {
        BigNumber raw(0, kUnit + 5, /*normalizeNow=*/false);
        CHECK(raw.integerPart() == 0);
        CHECK(raw.fractionalPart() == kUnit + 5);
    }
}


TEST_CASE("BigNumber normalizes carries and borrows", "[bignumber]") {
    SECTION("fractional overflow carries into the integer part") {
        BigNumber n(1, kUnit + 5);
        CHECK(n.integerPart() == 2);
        CHECK(n.fractionalPart() == 5);
    }

    SECTION("negative fractional borrows from the integer part") {
        BigNumber n(2, -3);
        CHECK(n.integerPart() == 1);
        CHECK(n.fractionalPart() == kUnit - 3);
    }

    SECTION("the fractionalPart setter re-normalizes") {
        BigNumber n(5, 0);
        n.fractionalPart(kUnit + 10);
        CHECK(n.integerPart() == 6);
        CHECK(n.fractionalPart() == 10);
    }

    SECTION("operators normalize their operands before comparing") {
        CHECK(BigNumber(0, kUnit, /*normalizeNow=*/false) == BigNumber(1, 0));
    }
}


TEST_CASE("BigNumber converts to and from double", "[bignumber]") {
    CHECK(static_cast<double>(BigNumber(1.5)) == Approx(1.5));
    CHECK(BigNumber(1.5).integerPart() == 1);
    CHECK(BigNumber(1.5).fractionalPart() == kUnit / 2);

    CHECK(static_cast<double>(BigNumber(-2.25)) == Approx(-2.25));

    const double d = 12345.6789;
    CHECK(static_cast<double>(BigNumber(d)) == Approx(d));
}


TEST_CASE("BigNumber addition and subtraction", "[bignumber]") {
    CHECK(BigNumber(1, 0) + BigNumber(2, 0) == BigNumber(3, 0));

    SECTION("fractional carry on add") {
        BigNumber sum = BigNumber(0, 6 * (kUnit / 10)) + BigNumber(0, 6 * (kUnit / 10));
        CHECK(sum == BigNumber(1, 2 * (kUnit / 10)));
    }

    SECTION("fractional borrow on subtract") {
        CHECK(BigNumber(3, 0) - BigNumber(0, kUnit / 4) == BigNumber(2, 3 * (kUnit / 4)));
    }

    SECTION("compound assignment") {
        BigNumber a(1, 0);
        a += BigNumber(0, kUnit / 2);
        CHECK(a == BigNumber(1, kUnit / 2));
        a -= BigNumber(1, 0);
        CHECK(a == BigNumber(0, kUnit / 2));
    }

    SECTION("addition is commutative and does not mutate operands") {
        BigNumber x(4, 100);
        BigNumber y(1, 900);
        CHECK(x + y == y + x);
        CHECK(x == BigNumber(4, 100));
        CHECK(y == BigNumber(1, 900));
    }
}


TEST_CASE("BigNumber comparison operators", "[bignumber]") {
    CHECK(BigNumber(1, 0) == BigNumber(1, 0));
    CHECK_FALSE(BigNumber(1, 0) == BigNumber(2, 0));

    SECTION("ordered by integer part") {
        CHECK(BigNumber(1, 0) < BigNumber(2, 0));
        CHECK(BigNumber(2, 0) > BigNumber(1, 0));
        CHECK(BigNumber(-1, 0) < BigNumber(0, 0));
    }

    SECTION("fractional part breaks ties") {
        CHECK(BigNumber(1, 100) < BigNumber(1, 200));
        CHECK(BigNumber(1, 200) >= BigNumber(1, 200));
        CHECK(BigNumber(1, 200) <= BigNumber(1, 200));
    }

    SECTION("non-strict relations hold on equal values") {
        CHECK(BigNumber(5, 5) <= BigNumber(5, 5));
        CHECK(BigNumber(5, 5) >= BigNumber(5, 5));
        CHECK_FALSE(BigNumber(5, 5) < BigNumber(5, 5));
        CHECK_FALSE(BigNumber(5, 5) > BigNumber(5, 5));
    }
}


TEST_CASE("BigNumber infinity sentinels", "[bignumber]") {
    CHECK(BigNumber::maxPositive().isMaxPositive());
    CHECK(BigNumber::maxNegative().isMaxNegative());

    CHECK_FALSE(BigNumber(0, 0).isMaxPositive());
    CHECK_FALSE(BigNumber(0, 0).isMaxNegative());
    CHECK_FALSE(BigNumber::maxPositive().isMaxNegative());
    CHECK_FALSE(BigNumber::maxNegative().isMaxPositive());

    // The sentinels are self-consistent under equality (this is all callers
    // rely on -- their normalized integer parts are deliberately not ordered).
    CHECK(BigNumber::maxPositive() == BigNumber::maxPositive());
    CHECK(BigNumber::maxNegative() == BigNumber::maxNegative());
    CHECK_FALSE(BigNumber::maxPositive() == BigNumber::maxNegative());
}


TEST_CASE("BigNumber validity", "[bignumber]") {
    SECTION("default construction and invalid() are invalid") {
        CHECK_FALSE(BigNumber().valid());
        CHECK_FALSE(BigNumber::invalid().valid());
        CHECK(BigNumber::invalid() == BigNumber());
    }

    SECTION("constructors given an explicit value are valid") {
        CHECK(BigNumber(3, 250).valid());
        CHECK(BigNumber(0, 0).valid());
        CHECK(BigNumber(2.5).valid());
        CHECK(BigNumber::maxPositive().valid());
        CHECK(BigNumber::maxNegative().valid());
    }

    SECTION("isInfinite()/isPositiveInfinite()/isNegativeInfinite() mirror isMaxPositive()/isMaxNegative()") {
        CHECK(BigNumber::maxPositive().isInfinite());
        CHECK(BigNumber::maxPositive().isPositiveInfinite());
        CHECK_FALSE(BigNumber::maxPositive().isNegativeInfinite());

        CHECK(BigNumber::maxNegative().isInfinite());
        CHECK(BigNumber::maxNegative().isNegativeInfinite());
        CHECK_FALSE(BigNumber::maxNegative().isPositiveInfinite());

        CHECK_FALSE(BigNumber(0, 0).isInfinite());
    }

    SECTION("isOrdinary() is valid and neither infinity") {
        CHECK(BigNumber(0, 0).isOrdinary());
        CHECK_FALSE(BigNumber().isOrdinary());               // invalid
        CHECK_FALSE(BigNumber::maxPositive().isOrdinary());   // infinite
        CHECK_FALSE(BigNumber::maxNegative().isOrdinary());   // infinite
    }
}


TEST_CASE("BigNumber decimal formatting", "[bignumber]") {
    CHECK(BigNumber(2, 0).print() == "2 sec, 0 asec");

    CHECK(BigNumber(5, 0).printFractional() == "5");
    CHECK(BigNumber(1, kUnit / 2).printFractional() == "1.5");
    CHECK(BigNumber(0, kUnit / 4).printFractional() == "0.25");
}


TEST_CASE("BigNumber hex formatting", "[bignumber]") {
    CHECK(BigNumber(255, 0).hexDump() == "0xff sec, 0x0 asec");
    CHECK(BigNumber(255, 0).printFractionalHex() ==
          "0x00000000000000ff 0x0000000000000000");

    SECTION("printUnifiedHex is 32 hex digits and round-trips through fromUnifiedHex") {
        BigNumber original(0x1234, 0x5678);
        std::string hex = original.printUnifiedHex();
        REQUIRE(hex.size() == 32);

        BigNumber restored;
        restored.fromUnifiedHex(hex);
        CHECK(restored == original);
    }

    SECTION("fromUnifiedHex rejects a string that is not 32 chars") {
        BigNumber n;
        CHECK_THROWS_AS(n.fromUnifiedHex("deadbeef"), cor::Exception);
    }
}


// a BigNumber is invalid until given a value; setting it through any
// path must make it valid, including when it is the base of a Time read
// back from JSON (e.g. a data file header) and then used as a BigNumber
TEST_CASE("setting a BigNumber's parts, or parsing it, makes it valid", "[big_number]") {
    BigNumber byParts;
    CHECK_FALSE(byParts.valid());
    byParts.integerPart(5);
    byParts.fractionalPart(0);
    CHECK(byParts.valid());

    BigNumber byFraction;
    byFraction.fractionalPart(7);
    CHECK(byFraction.valid());

    BigNumber byHex;
    byHex.fromUnifiedHex(BigNumber(3, 0).printUnifiedHex());
    CHECK(byHex.valid());
    CHECK(byHex == BigNumber(3, 0));

    Json::Value v;
    Json::timeToJson(cor::Time(12, 0), v);
    BigNumber fromJson = Json::timeFromJson(v);
    CHECK(fromJson.valid());

    Json::Value rv;
    Json::timeRangeToJson(cor::TimeRange(cor::Time(1), cor::Time(2)), rv);
    cor::BigNumberRange range = Json::timeRangeFromJson(rv);
    CHECK(range.valid());
}
