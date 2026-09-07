//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//
// Unit tests for cor::TimeRange -- the time-typed specialization of
// BigNumberRange.  Focuses on the behaviour TimeRange adds or overrides
// (Time-typed endpoints and length, second counts, calendar helpers, the
// Time-offset shift operators, the TimeRangeSet helpers) plus a check that
// the inherited interval algebra still works through Time endpoints.

#include <cstdint>
#include <sstream>
#include <string>
#include <vector>

#include <catch2/catch_test_macros.hpp>
#include <catch2/catch_tostring.hpp>

#include <mcor/timerange.h>
#include <mcor/mexception.h>

using cor::BigNumberRange;
using cor::Time;
using cor::TimeRange;
using cor::TimeRangeSet;

namespace {
struct Ends { long first; long final; };
Ends ends(const TimeRange &r) {
    return { (long) r.first().secondPortion(), (long) r.final().secondPortion() };
}
bool operator==(const Ends &a, const Ends &b) { return a.first == b.first && a.final == b.final; }
std::ostream &operator<<(std::ostream &os, const Ends &e) {
    return os << "[" << e.first << ", " << e.final << "]";
}
}

namespace Catch {
template <>
struct StringMaker<TimeRange> {
    static std::string convert(const TimeRange &r) { return r.print(); }
};
}


TEST_CASE("TimeRange construction and validity", "[timerange]") {
    SECTION("default is invalid") {
        TimeRange r;
        CHECK_FALSE(r.valid());
        CHECK(r.print() == "invalid");
    }
    SECTION("from two Times") {
        TimeRange r(Time(100, 0), Time(200, 0));
        CHECK(r.valid());
        CHECK(r.first().secondPortion() == 100);
        CHECK(r.final().secondPortion() == 200);
    }
    SECTION("reversed endpoints are invalid") {
        CHECK_FALSE(TimeRange(Time(200, 0), Time(100, 0)).valid());
    }
    SECTION("an invalid endpoint makes the range invalid") {
        CHECK_FALSE(TimeRange(Time(Time::eInvalid), Time(10, 0)).valid());
    }
    SECTION("adopting a BigNumberRange produced by the base-class algebra") {
        TimeRange r(BigNumberRange(BigNumber(7, 0), BigNumber(9, 0)));
        CHECK(r.valid());
        CHECK(ends(r) == Ends{7, 9});
    }
}


TEST_CASE("TimeRange endpoints are Time-typed", "[timerange]") {
    TimeRange r(Time(0, 0), Time::positiveInf());

    // first()/final() are covariant overrides returning Time&, so Time-only
    // members are reachable directly off them
    CHECK(r.first().isOrdinary());
    CHECK(r.final().isPositiveInfinite());

    r.first() = Time(5, 0);
    CHECK(r.first().secondPortion() == 5);
}


TEST_CASE("TimeRange length and second counts", "[timerange]") {
    TimeRange r(Time(100, 0), Time(200, 0));

    CHECK(r.length() == Time(100, 0));
    CHECK(r.integerSecondCount() == 101); // inclusive of both ends
    CHECK(r.utcSecondCount() == 101);

    CHECK_THROWS_AS(TimeRange().length(), cor::Exception);
    CHECK_THROWS_AS(TimeRange::infinity().length(), cor::Exception);
}


TEST_CASE("TimeRange containment and midpoint", "[timerange]") {
    TimeRange r(Time(100, 0), Time(200, 0));

    CHECK(r.in(Time(100, 0)));
    CHECK(r.in(Time(150, 0)));
    CHECK(r.in(Time(200, 0)));
    CHECK_FALSE(r.in(Time(99, 0)));
    CHECK_FALSE(r.in(Time(300, 0)));

    CHECK(r.midpoint() == Time(150, 0));

    SECTION("degenerate range") {
        TimeRange d(Time(7, 0), Time(7, 0));
        CHECK(d.isDegenerate());
        CHECK(d.midpoint() == Time(7, 0));
    }
}


TEST_CASE("TimeRange inherited interval algebra works on Time endpoints", "[timerange]") {
    TimeRange a(Time(100, 0), Time(200, 0));
    TimeRange b(Time(150, 0), Time(250, 0));
    TimeRange disjoint(Time(500, 0), Time(600, 0));

    SECTION("intersects / intersection") {
        CHECK(a.intersects(b));
        CHECK_FALSE(a.intersects(disjoint));

        // the inherited algebra returns a BigNumberRange; adopt it back
        TimeRange i = a.intersection(b);
        CHECK(ends(i) == Ends{150, 200});
        CHECK_FALSE(TimeRange(a.intersection(disjoint)).valid());
    }
    SECTION("superUnion / within") {
        TimeRange u = a.superUnion(b);
        CHECK(ends(u) == Ends{100, 250});
        CHECK(a.within(u));
        CHECK_FALSE(u.within(a));
    }
    SECTION("adjacency") {
        TimeRange x(Time(0, 0), Time(10, 0));
        TimeRange y(Time(10, 0), Time(20, 0));
        CHECK(y.follows(x));
        CHECK(x.precedes(y));
        CHECK(x.isAdjacent(y));
    }
}


TEST_CASE("TimeRange shift operators += and -= take a Time offset", "[timerange]") {
    TimeRange r(Time(100, 0), Time(200, 0));

    r += Time(10, 0);
    CHECK(ends(r) == Ends{110, 210});
    r -= Time(30, 0);
    CHECK(ends(r) == Ends{80, 180});

    SECTION("a non-ordinary offset is rejected") {
        TimeRange s(Time(0, 0), Time(10, 0));
        CHECK_THROWS_AS(s += Time::positiveInf(), cor::Exception);
    }
    SECTION("shifting an invalid range throws") {
        TimeRange bad;
        CHECK_THROWS_AS(bad += Time(1, 0), cor::Exception);
    }
    SECTION("an infinite endpoint is left in place") {
        TimeRange half(Time(0, 0), Time::positiveInf());
        half += Time(5, 0);
        CHECK(half.first().secondPortion() == 5);
        CHECK(half.final().isPositiveInfinite());
    }
}


TEST_CASE("TimeRange infinity", "[timerange]") {
    TimeRange inf = TimeRange::infinity();

    CHECK(inf.valid());
    CHECK(inf.isInfinite());
    CHECK(inf.goesToPositiveInfinity());
    CHECK(inf.goesToNegativeInfinity());
    CHECK(inf.in(Time(0, 0)));
    CHECK(inf.in(Time(1000000000, 0)));

    SECTION("intersecting infinity with a finite range yields the finite range") {
        TimeRange finite(Time(10, 0), Time(20, 0));
        CHECK(ends(TimeRange(inf.intersection(finite))) == Ends{10, 20});
    }
}


TEST_CASE("TimeRange contains-a-Time equality operator", "[timerange]") {
    TimeRange r(Time(100, 0), Time(200, 0));

    CHECK(r == Time(150, 0));
    CHECK(Time(150, 0) == r);
    CHECK_FALSE(r == Time(999, 0));
}


TEST_CASE("TimeRange printing", "[timerange]") {
    TimeRange r(Time(0, 0), Time(0, 0));
    CHECK(r.print().find(" - ") != std::string::npos);
    CHECK(TimeRange().print() == "invalid");

    std::ostringstream oss;
    oss << r;
    CHECK(oss.str() == r.print());
}


TEST_CASE("TimeRange::utcDayOf spans one whole UTC day", "[timerange]") {
    // 90000s after the epoch is 1970-01-02 01:00:00 UTC
    TimeRange day = TimeRange::utcDayOf(Time(90000, 0));

    CHECK(day.first().secondPortion() == 86400);          // start of 1970-01-02
    CHECK(day.final().secondPortion() == 86400 + 86399);  // last second of that day
    CHECK(day.in(Time(90000, 0)));
}


TEST_CASE("TimeRange static set helpers", "[timerange]") {
    SECTION("unionOf merges a vector of ranges") {
        std::vector<TimeRange> in = {
            TimeRange(Time(0, 0), Time(3, 0)),
            TimeRange(Time(2, 0), Time(5, 0)),
            TimeRange(Time(20, 0), Time(25, 0)),
        };
        std::vector<TimeRange> out;
        TimeRange::unionOf(in, out);

        REQUIRE(out.size() == 2);
        CHECK(ends(out[0]) == Ends{0, 5});
        CHECK(ends(out[1]) == Ends{20, 25});
    }
    SECTION("superUnion over a vector and over a set") {
        std::vector<TimeRange> in = {
            TimeRange(Time(0, 0), Time(3, 0)),
            TimeRange(Time(20, 0), Time(25, 0)),
        };
        CHECK(ends(TimeRange::superUnion(in)) == Ends{0, 25});

        TimeRangeSet s;
        s.insert(TimeRange(Time(10, 0), Time(20, 0)));
        s.insert(TimeRange(Time(0, 0), Time(5, 0)));
        CHECK(ends(TimeRange::superUnion(s)) == Ends{0, 20});
    }
    SECTION("trim clips a set to a limiting range") {
        TimeRangeSet ts;
        ts.insert(TimeRange(Time(0, 0), Time(100, 0)));
        ts.insert(TimeRange(Time(200, 0), Time(300, 0)));
        TimeRange::trim(ts, TimeRange(Time(50, 0), Time(250, 0)));

        REQUIRE(ts.size() == 2);
        CHECK(ends(*ts.begin()) == Ends{50, 100});
        CHECK(ends(*ts.rbegin()) == Ends{200, 250});
    }
    SECTION("member intersection(TimeRangeSet) clips each member to this range") {
        TimeRange window(Time(3, 0), Time(12, 0));
        TimeRangeSet src;
        src.insert(TimeRange(Time(0, 0), Time(5, 0)));
        src.insert(TimeRange(Time(10, 0), Time(20, 0)));

        TimeRangeSet out;
        window.intersection(src, out);

        REQUIRE(out.size() == 2);
        CHECK(ends(*out.begin()) == Ends{3, 5});
        CHECK(ends(*out.rbegin()) == Ends{10, 12});
    }
}


TEST_CASE("TimeRangeSet ordering and span", "[timerange]") {
    SECTION("a set orders ranges by first endpoint, then final") {
        TimeRangeSet s;
        s.insert(TimeRange(Time(10, 0), Time(20, 0)));
        s.insert(TimeRange(Time(0, 0), Time(5, 0)));
        s.insert(TimeRange(Time(0, 0), Time(3, 0)));

        REQUIRE(s.size() == 3);
        auto it = s.begin();
        CHECK(ends(*it++) == Ends{0, 3});
        CHECK(ends(*it++) == Ends{0, 5});
        CHECK(ends(*it++) == Ends{10, 20});
    }
    SECTION("span() fills a set with step-sized ranges") {
        TimeRangeSet s;
        s.span(Time(0, 0), Time(10, 0), Time(5, 0));

        REQUIRE(s.size() == 2);
        CHECK(ends(*s.begin()) == Ends{0, 4});
        CHECK(ends(*s.rbegin()) == Ends{5, 9});
    }
}
