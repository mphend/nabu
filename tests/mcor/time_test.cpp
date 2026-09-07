//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//
// Unit tests for cor::Time -- the calendar/UTC-aware specialization of
// BigNumber.  Covers the construction/validity states, the ordinary/infinite
// predicates, component + calendar accessors, the duration constants, the
// comparison and arithmetic operators (member and free), and the
// string/double round-trips.

#include <cstdint>
#include <string>

#include <catch2/catch_test_macros.hpp>
#include <catch2/catch_approx.hpp>
#include <catch2/catch_tostring.hpp>

#include <mcor/mtime.h>
#include <mcor/mexception.h>

using cor::Time;
using Catch::Approx;

namespace {
constexpr int64_t kUnit = 1000000000000000000LL; // attoseconds per second
}

namespace Catch {
template <>
struct StringMaker<Time> {
    static std::string convert(const Time &t) { return t.print(false); }
};
}


TEST_CASE("Time construction and validity states", "[time]") {
    SECTION("default is 'now' and ordinary") {
        Time now;
        CHECK(now.valid());
        CHECK(now.isOrdinary());
        CHECK_FALSE(now.isInfinite());
    }
    SECTION("explicitly invalid") {
        Time bad(Time::eInvalid);
        CHECK_FALSE(bad.valid());
        CHECK_FALSE(bad.isOrdinary());
    }
    SECTION("positive / negative infinity") {
        CHECK(Time::positiveInf().valid());
        CHECK(Time::positiveInf().isInfinite());
        CHECK(Time::positiveInf().isPositiveInfinite());
        CHECK_FALSE(Time::positiveInf().isOrdinary());

        CHECK(Time::negativeInf().isNegativeInfinite());
        CHECK(Time::negativeInf().isInfinite());
    }
    SECTION("zero") {
        CHECK(Time::zero().isZero());
        CHECK(Time::zero().isOrdinary());
        CHECK(Time(0, 0).isZero());
        CHECK_FALSE(Time(1, 0).isZero());
    }
}


TEST_CASE("Time sign predicates", "[time]") {
    CHECK(Time(5, 0).isPositive());
    CHECK_FALSE(Time(5, 0).isNegative());
    CHECK(Time(-5, 0).isNegative());
    CHECK_FALSE(Time(-5, 0).isPositive());
    CHECK_FALSE(Time(0, 0).isPositive());
    CHECK_FALSE(Time(0, 0).isNegative());

    CHECK(Time::positiveInf().isPositive());
    CHECK(Time::negativeInf().isNegative());
}


TEST_CASE("Time component accessors", "[time]") {
    Time t(5, kUnit / 4); // 5.25 seconds

    CHECK(t.secondPortion() == 5);
    CHECK(t.attoSecondPortion() == kUnit / 4);
    CHECK(t.toDouble() == Approx(5.25));

    SECTION("secondPortion of the infinities is the sentinel integer part") {
        CHECK(Time::positiveInf().secondPortion() == BigNumber::maxPositive().integerPart());
        CHECK(Time::negativeInf().secondPortion() == BigNumber::maxNegative().integerPart());
    }
}


TEST_CASE("Time duration constants", "[time]") {
    CHECK(Time::iota().integerPart() == 0);
    CHECK(Time::iota().fractionalPart() == 1);

    CHECK(Time::oneSecond().secondPortion() == 1);
    CHECK(Time::oneMinute().secondPortion() == 60);
    CHECK(Time::oneHour().secondPortion() == 3600);
    CHECK(Time::oneDay().secondPortion() == 86400);
    CHECK(Time::oneWeek().secondPortion() == 7 * 86400);
    CHECK(Time::oneMonth().secondPortion() == 31 * 86400);
    CHECK(Time::oneYear().secondPortion() == 365 * 86400);

    CHECK(Time::iota() < Time::oneSecond());
    CHECK(Time::oneSecond() == Time(1, 0));
}


TEST_CASE("Time comparison operators", "[time]") {
    SECTION("ordinary values") {
        CHECK(Time(3, 0) < Time(5, 0));
        CHECK(Time(5, 0) > Time(3, 0));
        CHECK(Time(5, 0) <= Time(5, 0));
        CHECK(Time(5, 0) >= Time(5, 0));
        CHECK(Time(5, 0) == Time(5, 0));
        CHECK(Time(5, 0) != Time(3, 0));
        CHECK(Time(5, 0) < Time(5, 1)); // fractional tiebreak
    }
    SECTION("infinities order below / above everything") {
        CHECK(Time::negativeInf() < Time(0, 0));
        CHECK(Time::negativeInf() < Time::positiveInf());
        CHECK(Time::positiveInf() > Time(1000000000, 0));
        CHECK(Time::positiveInf() == Time::positiveInf());
        CHECK(Time::negativeInf() == Time::negativeInf());
        CHECK(Time::positiveInf() != Time::negativeInf());
    }
    SECTION("two invalid Times compare equal") {
        CHECK(Time(Time::eInvalid) == Time(Time::eInvalid));
    }
}


TEST_CASE("Time member arithmetic operators", "[time]") {
    SECTION("+= and -= with Time operands") {
        Time a(5, 0);
        a += Time(3, 0);
        CHECK(a == Time(8, 0));
        a -= Time(1, 0);
        CHECK(a == Time(7, 0));
    }
    SECTION("+= and -= with double operands keep the fractional part") {
        Time a(5, 0);
        a += 0.5;
        CHECK(a.toDouble() == Approx(5.5));
        a -= 0.25;
        CHECK(a.toDouble() == Approx(5.25));
    }
    SECTION("++ and -- step by one second") {
        Time a(10, 0);
        a++;
        CHECK(a == Time(11, 0));
        a--;
        CHECK(a == Time(10, 0));
    }
    SECTION("*= and /=") {
        Time a(10, 0);
        a *= 1.5;
        CHECK(a.toDouble() == Approx(15.0));
        a /= Time(3, 0);
        CHECK(a.toDouble() == Approx(5.0));
        a /= 2.0;
        CHECK(a.toDouble() == Approx(2.5));
    }
    SECTION("arithmetic on infinities is a no-op, arithmetic on invalid throws") {
        Time inf = Time::positiveInf();
        inf += Time(100, 0);
        CHECK(inf.isPositiveInfinite());

        Time bad(Time::eInvalid);
        CHECK_THROWS_AS(bad += Time(1, 0), cor::Exception);
    }
}


TEST_CASE("Time free arithmetic operators", "[time]") {
    CHECK((Time(5, 0) + Time(3, 0)) == Time(8, 0));
    CHECK((Time(5, 0) - Time(3, 0)) == Time(2, 0));
    CHECK((Time(5, 0) + 0.5).toDouble() == Approx(5.5));
    CHECK((0.5 + Time(5, 0)).toDouble() == Approx(5.5));
    CHECK((Time(5, 0) - 0.5).toDouble() == Approx(4.5));
    CHECK((10.0 - Time(3, 0)).toDouble() == Approx(7.0));
    CHECK((Time(10, 0) * 3).secondPortion() == 30);
    CHECK((Time(10, 0) * 0.25).toDouble() == Approx(2.5));

    SECTION("adding contrary infinities is invalid") {
        CHECK_FALSE((Time::positiveInf() + Time::negativeInf()).valid());
    }
    SECTION("an infinite operand dominates an ordinary one") {
        CHECK((Time::positiveInf() + Time(5, 0)).isPositiveInfinite());
    }
}


TEST_CASE("Time average", "[time]") {
    CHECK(Time(0, 0).average(Time(10, 0)) == Time(5, 0));
    CHECK(Time(0, 0).average(Time(1, 0)).toDouble() == Approx(0.5));

    CHECK_THROWS_AS(Time::positiveInf().average(Time(0, 0)), cor::Exception);
    CHECK_THROWS_AS(Time(Time::eInvalid).average(Time(0, 0)), cor::Exception);
}


TEST_CASE("Time string round-trips", "[time]") {
    SECTION("print(false) / fromString use the same default format") {
        Time original(1234567, 0);
        std::string s = original.print(false);

        Time restored(Time::eInvalid);
        restored.fromString(s);
        CHECK(restored.secondPortion() == original.secondPortion());
    }
    SECTION("print of the special values") {
        CHECK(Time(Time::eInvalid).print() == "invalid");
        CHECK(Time::positiveInf().print() == "+inf");
        CHECK(Time::negativeInf().print() == "-inf");
    }
    SECTION("print(true) adds a fractional-second field") {
        CHECK(Time(1, kUnit / 2).print(true).find('.') != std::string::npos);
    }
    SECTION("fromString rejects unparseable input") {
        Time t(Time::eInvalid);
        CHECK_THROWS_AS(t.fromString("not a date"), cor::Exception);
    }
    SECTION("hexDump / fromHexDump round-trip") {
        Time original(0x1234, 0x5678);
        Time restored(Time::eInvalid);
        restored.fromHexDump(original.hexDump());
        CHECK(restored.secondPortion() == 0x1234);
        CHECK(restored.attoSecondPortion() == 0x5678);
    }
}


TEST_CASE("Time double conversion", "[time]") {
    CHECK(Time::fromDouble(2.5).toDouble() == Approx(2.5));
    CHECK(Time::fromDouble(2.5).secondPortion() == 2);
    CHECK(Time::fromDouble(2.5).attoSecondPortion() == kUnit / 2);
    CHECK(Time::fromDouble(-1.25).toDouble() == Approx(-1.25));

    CHECK_THROWS_AS(Time::positiveInf().toDouble(), cor::Exception);
    CHECK_THROWS_AS(Time(Time::eInvalid).toDouble(), cor::Exception);
}


TEST_CASE("Time rounding", "[time]") {
    SECTION("just below the half-second") {
        Time a(100, kUnit / 4); // 100.25
        Time r = a; r.round();
        Time f = a; f.floor();
        Time c = a; c.ceiling();
        CHECK(r.secondPortion() == 100);
        CHECK(f.secondPortion() == 100);
        CHECK(c.secondPortion() == 101);
    }
    SECTION("above the half-second") {
        Time a(100, 3 * (kUnit / 4)); // 100.75
        Time r = a; r.round();
        Time f = a; f.floor();
        Time c = a; c.ceiling();
        CHECK(r.secondPortion() == 101);
        CHECK(f.secondPortion() == 100);
        CHECK(c.secondPortion() == 101);
    }
}


TEST_CASE("Time calendar accessors (UTC)", "[time]") {
    // 1970-01-01 01:01:01 UTC  (a Thursday)
    Time t(3661, 0);

    CHECK(t.year() == 1970);
    CHECK(t.month() == 1);
    CHECK(t.day() == 1);
    CHECK(t.hourOfDay() == 1);
    CHECK(t.minute() == 1);
    CHECK(t.second() == 1);
    CHECK(t.secondOfDay() == 3661);
    CHECK(t.dayOfWeek() == 4);

    CHECK(t.date() == "1970-01-01");
    CHECK(t.timeOfDay() == "01:01:01");

    CHECK(t.sameDay(Time(4000, 0)));
    CHECK_FALSE(t.sameDay(Time(90000, 0)));

    SECTION("calendar accessors reject non-ordinary Times") {
        CHECK_THROWS_AS(Time::positiveInf().year(), cor::Exception);
        CHECK_THROWS_AS(Time(Time::eInvalid).hourOfDay(), cor::Exception);
    }
}
