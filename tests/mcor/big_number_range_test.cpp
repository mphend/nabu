//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//
// Unit tests for cor::BigNumberRange -- the unit-agnostic closed interval
// [first, final] on the BigNumber number line, and the interval algebra
// (containment, overlap, adjacency, union/intersection, ordering) built on it.

#include <cstdint>
#include <sstream>
#include <string>
#include <vector>

#include <catch2/catch_test_macros.hpp>
#include <catch2/catch_tostring.hpp>

#include <mcor/big_number_range.h>
#include <mcor/mexception.h>

using cor::BigNumberRange;

namespace {
// convenience: a whole-number BigNumber
BigNumber bn(int64_t i) { return BigNumber(i, 0); }

// a range's endpoints as plain ints, for readable assertions/messages
struct Ends { long first; long final; };
Ends ends(const BigNumberRange &r) {
    return { (long) r.first().integerPart(), (long) r.final().integerPart() };
}
bool operator==(const Ends &a, const Ends &b) { return a.first == b.first && a.final == b.final; }
std::ostream &operator<<(std::ostream &os, const Ends &e) {
    return os << "[" << e.first << ", " << e.final << "]";
}
}

namespace Catch {
template <>
struct StringMaker<BigNumberRange> {
    static std::string convert(const BigNumberRange &r) { return r.printRaw(); }
};
}


TEST_CASE("BigNumberRange default construction is invalid", "[bignumberrange]") {
    BigNumberRange r;

    CHECK_FALSE(r.valid());
    CHECK_FALSE(static_cast<bool>(r));
    CHECK(r.print() == "invalid");
}


TEST_CASE("BigNumberRange two-endpoint construction", "[bignumberrange]") {
    BigNumberRange r(bn(10), bn(25));

    CHECK(r.valid());
    CHECK(static_cast<bool>(r));
    CHECK(r.first().integerPart() == 10);
    CHECK(r.final().integerPart() == 25);
}


TEST_CASE("BigNumberRange validity rules", "[bignumberrange]") {
    SECTION("first > final is invalid") {
        CHECK_FALSE(BigNumberRange(bn(20), bn(5)).valid());
    }
    SECTION("first == final is valid and degenerate") {
        BigNumberRange r(bn(7), bn(7));
        CHECK(r.valid());
        CHECK(r.isDegenerate());
    }
    SECTION("a non-degenerate range is not degenerate") {
        CHECK_FALSE(BigNumberRange(bn(0), bn(1)).isDegenerate());
    }
    SECTION("isDegenerate throws on an invalid range") {
        CHECK_THROWS_AS(BigNumberRange().isDegenerate(), cor::Exception);
    }
}


TEST_CASE("BigNumberRange length and midpoint", "[bignumberrange]") {
    BigNumberRange r(bn(10), bn(30));

    CHECK(r.length() == bn(20));
    CHECK(r.midpoint() == bn(20));

    CHECK_THROWS_AS(BigNumberRange().length(), cor::Exception);
    CHECK_THROWS_AS(BigNumberRange::infinity().length(), cor::Exception);
}


TEST_CASE("BigNumberRange containment: in() and within()", "[bignumberrange]") {
    BigNumberRange r(bn(0), bn(100));

    SECTION("in() is inclusive of both endpoints") {
        CHECK(r.in(bn(0)));
        CHECK(r.in(bn(50)));
        CHECK(r.in(bn(100)));
        CHECK_FALSE(r.in(bn(-1)));
        CHECK_FALSE(r.in(bn(101)));
    }
    SECTION("within()") {
        CHECK(BigNumberRange(bn(10), bn(20)).within(r));
        CHECK(r.within(r));
        CHECK_FALSE(r.within(BigNumberRange(bn(10), bn(20))));
        CHECK_FALSE(BigNumberRange(bn(50), bn(150)).within(r));
    }
}


TEST_CASE("BigNumberRange intersection and intersects", "[bignumberrange]") {
    BigNumberRange a(bn(0), bn(10));
    BigNumberRange b(bn(5), bn(20));

    SECTION("overlapping ranges") {
        CHECK(a.intersects(b));
        CHECK(a.intersection(b) == BigNumberRange(bn(5), bn(10)));
        CHECK(b.intersection(a) == BigNumberRange(bn(5), bn(10)));
    }
    SECTION("ranges that touch at a single point intersect in a degenerate range") {
        BigNumberRange c(bn(10), bn(20));
        CHECK(a.intersects(c));
        BigNumberRange i = a.intersection(c);
        CHECK(i.valid());
        CHECK(i.isDegenerate());
        CHECK(i == BigNumberRange(bn(10), bn(10)));
    }
    SECTION("disjoint ranges") {
        BigNumberRange d(bn(50), bn(60));
        CHECK_FALSE(a.intersects(d));
        CHECK_FALSE(a.intersection(d).valid());
    }
    SECTION("intersection with an invalid range is invalid") {
        CHECK_FALSE(a.intersection(BigNumberRange()).valid());
    }
}


TEST_CASE("BigNumberRange unionOf and superUnion", "[bignumberrange]") {
    BigNumberRange a(bn(0), bn(10));
    BigNumberRange b(bn(5), bn(20));
    BigNumberRange d(bn(50), bn(60));

    SECTION("unionOf requires an overlap") {
        CHECK(a.unionOf(b) == BigNumberRange(bn(0), bn(20)));
        CHECK_FALSE(a.unionOf(d).valid());
    }
    SECTION("superUnion spans the gap between disjoint ranges") {
        CHECK(a.superUnion(d) == BigNumberRange(bn(0), bn(60)));
    }
    SECTION("superUnion with an invalid range yields the valid one") {
        CHECK(BigNumberRange().superUnion(a) == a);
        CHECK(a.superUnion(BigNumberRange()) == a);
    }
    SECTION("superUnion of two invalid ranges is invalid") {
        CHECK_FALSE(BigNumberRange().superUnion(BigNumberRange()).valid());
    }
}


TEST_CASE("BigNumberRange adjacency: follows / precedes / isAdjacent", "[bignumberrange]") {
    BigNumberRange x(bn(0), bn(5));
    BigNumberRange y(bn(5), bn(9));

    CHECK(y.follows(x));
    CHECK(x.precedes(y));
    CHECK(x.isAdjacent(y));
    CHECK(y.isAdjacent(x));

    CHECK_FALSE(x.follows(y));
    CHECK_FALSE(x.isAdjacent(BigNumberRange(bn(100), bn(200))));

    CHECK_THROWS_AS(x.follows(BigNumberRange()), cor::Exception);
}


TEST_CASE("BigNumberRange shift operators += and -=", "[bignumberrange]") {
    BigNumberRange r(bn(0), bn(10));

    r += bn(5);
    CHECK(ends(r) == Ends{5, 15});
    r -= bn(3);
    CHECK(ends(r) == Ends{2, 12});

    CHECK_THROWS_AS(BigNumberRange() += bn(1), cor::Exception);

    SECTION("infinite endpoints are left untouched by a shift") {
        BigNumberRange inf = BigNumberRange::infinity();
        inf += bn(1000000);
        CHECK(inf.goesToPositiveInfinity());
        CHECK(inf.goesToNegativeInfinity());
    }
}


TEST_CASE("BigNumberRange comparison and equality operators", "[bignumberrange]") {
    SECTION("range == range compares both endpoints") {
        CHECK(BigNumberRange(bn(0), bn(10)) == BigNumberRange(bn(0), bn(10)));
        CHECK(BigNumberRange(bn(0), bn(10)) != BigNumberRange(bn(0), bn(11)));
        CHECK(BigNumberRange(bn(0), bn(10)) != BigNumberRange(bn(1), bn(10)));
    }
    SECTION("ordering is by first endpoint, then final") {
        CHECK(BigNumberRange(bn(0), bn(5)) < BigNumberRange(bn(0), bn(9)));
        CHECK(BigNumberRange(bn(0), bn(5)) < BigNumberRange(bn(1), bn(2)));
        CHECK(BigNumberRange(bn(0), bn(9)) > BigNumberRange(bn(0), bn(5)));
        CHECK(BigNumberRange(bn(0), bn(5)) <= BigNumberRange(bn(0), bn(5)));
        CHECK(BigNumberRange(bn(0), bn(5)) >= BigNumberRange(bn(0), bn(5)));
        CHECK_FALSE(BigNumberRange(bn(0), bn(5)) < BigNumberRange(bn(0), bn(5)));
    }
    SECTION("range == number means the range contains the number") {
        BigNumberRange r(bn(0), bn(10));
        CHECK(r == bn(5));
        CHECK(bn(5) == r);
        CHECK_FALSE(r == bn(99));
    }
}


TEST_CASE("BigNumberRange formatting and streaming", "[bignumberrange]") {
    BigNumberRange r(bn(0), bn(10));

    CHECK(r.print() == "0 sec, 0 asec - 10 sec, 0 asec");
    CHECK(BigNumberRange().print() == "invalid");
    CHECK(BigNumberRange().printRaw().rfind("invalid", 0) == 0);

    std::ostringstream oss;
    oss << r;
    CHECK(oss.str() == r.print());
}


TEST_CASE("BigNumberRange static set algebra", "[bignumberrange]") {
    SECTION("unionOf merges overlapping and adjacent ranges, keeps disjoint ones") {
        std::vector<BigNumberRange> in = {
            BigNumberRange(bn(0), bn(3)),
            BigNumberRange(bn(2), bn(5)),
            BigNumberRange(bn(5), bn(8)),
            BigNumberRange(bn(20), bn(25)),
        };
        std::vector<BigNumberRange> out;
        BigNumberRange::unionOf(in, out);

        REQUIRE(out.size() == 2);
        CHECK(ends(out[0]) == Ends{0, 8});
        CHECK(ends(out[1]) == Ends{20, 25});
    }
    SECTION("unionOf of an empty vector produces nothing") {
        std::vector<BigNumberRange> out;
        BigNumberRange::unionOf({}, out);
        CHECK(out.empty());
    }
    SECTION("superUnion of a vector spans everything") {
        std::vector<BigNumberRange> in = {
            BigNumberRange(bn(0), bn(3)),
            BigNumberRange(bn(20), bn(25)),
        };
        CHECK(BigNumberRange::superUnion(in) == BigNumberRange(bn(0), bn(25)));
    }
    SECTION("remove() punches holes out of a range") {
        std::vector<BigNumberRange> holes = { BigNumberRange(bn(2), bn(4)) };
        std::vector<BigNumberRange> out;
        BigNumberRange(bn(0), bn(10)).remove(holes, out);

        REQUIRE(out.size() == 2);
        CHECK(ends(out[0]) == Ends{0, 2});
        CHECK(ends(out[1]) == Ends{4, 10});
    }
    SECTION("remove() of a hole covering the whole range leaves nothing") {
        std::vector<BigNumberRange> holes = { BigNumberRange(bn(-5), bn(15)) };
        std::vector<BigNumberRange> out;
        BigNumberRange(bn(0), bn(10)).remove(holes, out);
        CHECK(out.empty());
    }
}


TEST_CASE("BigNumberRange infinity", "[bignumberrange]") {
    SECTION("a fully infinite range") {
        BigNumberRange inf = BigNumberRange::infinity();
        CHECK(inf.valid());
        CHECK(inf.isInfinite());
        CHECK(inf.goesToPositiveInfinity());
        CHECK(inf.goesToNegativeInfinity());
        CHECK(inf.in(bn(0)));
        CHECK(inf.in(bn(1000000000)));
        CHECK_FALSE(inf.isDegenerate());
    }
    SECTION("a half-open range towards -infinity") {
        BigNumberRange lo(BigNumber::maxNegative(), bn(50));
        CHECK(lo.isInfinite());
        CHECK(lo.goesToNegativeInfinity());
        CHECK_FALSE(lo.goesToPositiveInfinity());
        CHECK(lo.in(bn(0)));
        CHECK_FALSE(lo.in(bn(100)));
    }
    SECTION("a half-open range towards +infinity") {
        BigNumberRange hi(bn(50), BigNumber::maxPositive());
        CHECK(hi.goesToPositiveInfinity());
        CHECK_FALSE(hi.goesToNegativeInfinity());
        CHECK(hi.in(bn(1000)));
        CHECK_FALSE(hi.in(bn(0)));
    }
    SECTION("intersecting infinity with a finite range yields the finite range") {
        BigNumberRange finite(bn(10), bn(20));
        CHECK(BigNumberRange::infinity().intersection(finite) == finite);
        CHECK(finite.within(BigNumberRange::infinity()));
    }
}
