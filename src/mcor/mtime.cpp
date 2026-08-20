//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//
#include <cstdio>
#include <ctime>
#include <map>
#include <string.h>
#include <stdlib.h>
#include <iostream>

#include <mcor/mexception.h>
#include <mcor/strutil.h>

#include "mtime.h"

// an attosecond is 1e-18 seconds
#define ATTOSECONDS_PER_SECOND     1000000000000000000ll
#define ATTOSECONDS_PER_NANOSECOND 1000000000ll

namespace cor {

Time::Time(Initialize init) : mState(eStateInvalid) {
    if (init == eNow) {
        struct timespec ts;
        clock_gettime(CLOCK_REALTIME, &ts);
        mBigTime.fromTimeSpec(ts);
        mState = eStateOrdinary;
    } else {
        mState = eStateInvalid;
    }
}


Time::Time(const time_t &t) {
    mBigTime.mSeconds = t;
    mBigTime.mAttoSeconds = 0;
    mState = eStateOrdinary;
}


Time::Time(const timespec &t) {
    mBigTime.fromTimeSpec(t);
    mState = eStateOrdinary;
}


Time::Time(const BigTime &t) {
    mBigTime = t;
    if (mBigTime == BigTime::maxPositive())
        mState = eStatePositiveInf;
    else if (mBigTime == BigTime::maxNegative())
        mState = eStateNegativeInf;
    else {
        mBigTime.normalize();
        mState = eStateOrdinary;
    }
}


Time::Time(int64_t seconds, int64_t attoSeconds) {
    mBigTime.mSeconds = seconds;
    mBigTime.mAttoSeconds = attoSeconds;
    if (mBigTime == BigTime::maxPositive())
        mState = eStatePositiveInf;
    else if (mBigTime == BigTime::maxNegative())
        mState = eStateNegativeInf;
    else {
        mBigTime.normalize();
        mState = eStateOrdinary;
    }
}


Time::Time(const struct tm &t) {
    struct tm tc = t;
    mBigTime.mSeconds = timegm(&tc);
    mBigTime.mAttoSeconds = 0;
    mState = eStateOrdinary;
}


Time::Time(int year, int month, int day, double second) {
    struct tm tc;
    tc.tm_year = year - 1900;
    tc.tm_mon = month - 1;
    tc.tm_mday = day;
    tc.tm_sec = tc.tm_min = tc.tm_hour = 0;
    tc.tm_sec = second;

    mBigTime.mSeconds = timegm(&tc);

    // fractional part only
    second -= (long) second;
    mBigTime.mAttoSeconds = second * ATTOSECONDS_PER_SECOND;

    mState = eStateOrdinary;
}


Time::Time(const std::string &t, const char *format) {
    fromString(t, format);
}


Time::~Time() {
}


Time
Time::positiveInf() {
    Time t;
    t.mState = eStatePositiveInf;
    t.mBigTime = BigTime::maxPositive();
    return t;
}


Time
Time::negativeInf() {
    Time t;
    t.mState = eStateNegativeInf;
    t.mBigTime = BigTime::maxNegative();
    return t;
}


Time
Time::zero() {
    return Time((time_t) 0);
}


Time Time::iota() {
    return Time(0, 1);
}


Time
Time::oneSecond() {
    Time t(1);
    return t;
}


Time
Time::oneMinute() {
    Time t(60);
    return t;
}


Time
Time::oneHour() {
    Time t(3600);
    return t;
}


Time
Time::oneDay() {
    Time t(86400);
    return t;
}


Time
Time::oneWeek() {
    Time t(7 * 86400);
    return t;
}


Time
Time::oneMonth() {
    Time t(31 * 86400);
    return t;
}


Time
Time::oneYear() {
    Time t(365 * 86400);
    return t;
}


bool
Time::valid() const {
    return mState != eStateInvalid;
}


bool
Time::isOrdinary() const {
    return mState == eStateOrdinary;
}


bool
Time::isInfinite() const {
    return isPositiveInfinite() || isNegativeInfinite();
}


bool
Time::isPositiveInfinite() const {
    return mState == eStatePositiveInf;
}


bool
Time::isNegativeInfinite() const {
    return mState == eStateNegativeInf;
}


bool
Time::isZero() const {
    return ((mBigTime.mSeconds == 0) && (mBigTime.mAttoSeconds == 0));
}


bool
Time::isNegative() const {
    if (isNegativeInfinite())
        return true;
    else if (isPositiveInfinite())
        return false;

    // XXX unsure about this
    return ((mBigTime.mSeconds < 0));
}


bool
Time::isPositive() const {
    if (isNegativeInfinite())
        return false;
    else if (isPositiveInfinite())
        return true;

    // XXX unsure about this
    return ((mBigTime.mSeconds > 0));
}


void
Time::fromString(const std::string &s, const char *format) {
    static char defaultFormat[] = "%a %b %d %H:%M:%S %Y";

    struct tm tc;
    memset(&tc, 0, sizeof(tm));
    if (format == NULL)
        format = defaultFormat;
    char *c = strptime(s.c_str(), format, &tc);
    if (c == NULL)
        throw cor::Exception("Could not parse string '%s' as time in format %s", s.c_str(), format);
    // is this too strict???  Looking for trailing garbage or whitespace
    if (*c != 0)
        throw cor::Exception("Unexpected trailing digits in '%s' as time in format %s", s.c_str(), format);
    mBigTime.mSeconds = timegm(&tc);
    mBigTime.mAttoSeconds = 0;
    mState = eStateOrdinary;
}


void
Time::timeOfDayFromString(const std::string &s) {
    struct tm tc;
    if (strptime(s.c_str(), "%H:%M:%S", &tc) == NULL)
        throw cor::Exception("Could not parse string '%s' as time in format H:M:S", s.c_str());

    // have to pick an arbitrary date: Sat, Jan 1, 2000
    tc.tm_mon = 0;
    tc.tm_mday = 1;
    tc.tm_year = 100;
    mBigTime.mSeconds = timegm(&tc);
    mState = eStateOrdinary;
}


std::string
Time::toString(const char *format) const {
    if (!valid())
        throw cor::Exception("Time::ToString() -- invalid Time object");
    if (isInfinite())
        throw cor::Exception("Time::ToString() -- time value is infinite");

    char buffer[1000];

    struct tm gmTm = toTm();
    strftime(buffer, sizeof(buffer), format, &gmTm);
    return buffer;
}


std::string
Time::date() const {
    return toString("%F");
}


std::string
Time::timeOfDay() const {
    return toString("%H:%M:%S");
}


Time
Time::fromDouble(double d) {
    Time r;
    BigTime bt(d);
    r.mBigTime = bt;
    r.mState = eStateOrdinary;

    return r;
}


double
Time::toDouble() const {
    if (!valid())
        throw cor::Exception("Time::ToDouble() -- invalid Time object");
    if (isInfinite())
        throw cor::Exception("Time::ToDouble() -- infinite Time object");

    double d = mBigTime.mSeconds;
    d += (double) mBigTime.mAttoSeconds / ATTOSECONDS_PER_SECOND;
    return d;
}


Time &
Time::operator+=(const cor::Time &other) {
    if (!valid() || !other.valid())
        throw cor::Exception("Time::+=() -- invalid Time object");
    if (!isInfinite()) {
        mBigTime += other.mBigTime;
    }
    return *this;
}


Time &Time::operator+=(double seconds) {
    if (!valid())
        throw cor::Exception("Time::+=() -- invalid Time object");
    if (!isInfinite()) {
        BigTime other(seconds);
        mBigTime += other;
    }
    return *this;
}


Time &Time::operator++(int) {
    if (!valid())
        throw cor::Exception("Time::++() -- invalid Time object");
    if (!isInfinite()) {
        mBigTime += BigTime(1, 0);
    }
    return *this;
}


Time &Time::operator++() {
    return (*this)++;
}


Time &
Time::operator-=(const cor::Time &other) {
    if (!valid() || !other.valid())
        throw cor::Exception("Time::-=() -- invalid Time object");
    if (!isInfinite()) {
        mBigTime -= other.mBigTime;
    }
    return *this;
}


Time &Time::operator-=(double seconds) {
    if (!valid())
        throw cor::Exception("Time::-=() -- invalid Time object");
    if (!isInfinite()) {
        BigTime other(seconds);
        mBigTime -= other;
    }
    return *this;
}


Time &Time::operator--(int) {
    if (!valid())
        throw cor::Exception("Time::--() -- invalid Time object");
    if (!isInfinite()) {
        mBigTime -= BigTime(1, 0);
    }
    return *this;
}


Time &Time::operator--() {
    return (*this)--;
}


Time &
Time::operator *=(const cor::Time &other) {
    if (!valid() || !other.valid())
        throw cor::Exception("Time::*=() -- invalid Time object");

    if (other.isZero()) {
        *this = zero();
    } else if (isNegativeInfinite()) {
        if (other.isNegativeInfinite() || other.isNegative())
            *this = positiveInf();
        // all other cases this remains neg inf
    } else if (isPositiveInfinite()) {
        if (other.isNegativeInfinite() || other.isNegative())
            *this = negativeInf();
        // all other cases this remains pos inf
    } else if (other.isNegativeInfinite()) {
        if (isNegative())
            *this = positiveInf();
    } else if (other.isPositiveInfinite()) {
        if (isNegative())
            *this = negativeInf();
    } else {
        // both are ordinary, non-zero
        /*
        struct timespec product = mTimespec;

        product.tv_sec *= other.mBigTime.mSeconds;

        product.tv_nsec *= other.mTimespec.tv_nsec;
        product.tv_nsec += (mBigTime.mSeconds * other.mTimespec.tv_nsec);
        product.tv_nsec += (mTimespec.tv_nsec * other.mBigTime.mSeconds);

        mTimespec = product;
        timespec_normalise(mTimespec);
        */
        // XXX afraid of sign errors introduced by overflow; just
        // do this with floating point math
        double me = toDouble();
        double them = other.toDouble();
        *this = fromDouble(me * them);
    }

    return *this;
}


Time &
Time::operator *=(double seconds) {
    return (*this) *= cor::Time(seconds);
}


Time &
Time::operator /=(const cor::Time &other) {
    if (other.isZero())
        throw cor::Exception("Time::operator /=() divide-by-zero");

    return (*this) *= fromDouble(1.0 / other.toDouble());
}


Time &
Time::operator /=(double seconds) {
    if (seconds == 0)
        throw cor::Exception("Time::operator /=() divide-by-zero");

    return (*this) *= fromDouble(1.0 / seconds);
}


struct tm
Time::toTm() const {
    if (!isOrdinary())
        throw cor::Exception("Time::ToTm() called on invalid/infinite Time object");


    struct tm t;
    time_t l = mBigTime.mSeconds;
    gmtime_r(&l, &t);
    return t;
}


/*
      struct tm {
            int tm_sec;    // Seconds (0-60)
            int tm_min;    // Minutes (0-59)
            int tm_hour;   // Hours (0-23)
            int tm_mday;   // Day of the month (1-31)
            int tm_mon;    // Month (0-11)
            int tm_year;   // Year - 1900
            int tm_wday;   // Day of the week (0-6, Sunday = 0)
            int tm_yday;   // Day in the year (0-365, 1 Jan = 0)
            int tm_isdst;  // Daylight saving time
       };
*/

int
Time::hourOfDay() const {
    if (!isOrdinary())
        throw cor::Exception("Time::HourOfDay() called on invalid/infinite Time object");

    return toTm().tm_hour;
}


void
Time::setHourOfDay(int hourOfDay) {
    if (!isOrdinary())
        throw cor::Exception("Time::SetHourOfDay() called on invalid/infinite Time object");

    struct tm tc = toTm();
    tc.tm_hour = hourOfDay;

    mBigTime.mSeconds = timegm(&tc);
}


int
Time::minute() const {
    if (!isOrdinary())
        throw cor::Exception("Time::Minute() called on invalid/infinite Time object");

    return toTm().tm_min;
}


void
Time::setMinute(int minute) {
    if (!isOrdinary())
        throw cor::Exception("Time::SetMinute() called on invalid/infinite Time object");

    struct tm tc = toTm();
    tc.tm_min = minute;

    mBigTime.mSeconds = timegm(&tc);
}


int
Time::second() const {
    if (!isOrdinary())
        throw cor::Exception("Time::Second() called on invalid/infinite Time object");

    return toTm().tm_sec;
}


void
Time::setSecond(int second) {
    if (!isOrdinary())
        throw cor::Exception("Time::SetSecond() called on invalid/infinite Time object");


    struct tm tc = toTm();
    tc.tm_sec = second;

    mBigTime.mSeconds = timegm(&tc);
}


int
Time::secondOfDay() const {
    if (!isOrdinary())
        throw cor::Exception("Time::SecondOfDay() called on invalid/infinite Time object");

    return hourOfDay() * 3600 + minute() * 60 + second();
}


void
Time::setSecondOfDay(int second) {
    if (!isOrdinary())
        throw cor::Exception("Time::SetSecondOfDay() called on invalid/infinite Time object");

    struct tm tc = toTm();
    tc.tm_hour = tc.tm_min = 0;
    tc.tm_sec = second;

    mBigTime.mSeconds = timegm(&tc);
    mBigTime.mAttoSeconds = 0;
}


int
Time::dayOfWeek() const {
    if (!isOrdinary())
        throw cor::Exception("Time::dayOfWeek() called on invalid/infinite Time object");

    return toTm().tm_wday;
}


class DOWMap : public std::map<int, std::string> {
public:
    DOWMap() {
        (*this)[0] = "Sunday";
        (*this)[1] = "Monday";
        (*this)[2] = "Tuesday";
        (*this)[3] = "Wednesday";
        (*this)[4] = "Thursday";
        (*this)[5] = "Friday";
        (*this)[6] = "Saturday";
    }
} dowMap;


void
Time::dayOfWeek(std::string &dow) {
    if (!isOrdinary())
        throw cor::Exception("Time::dayOfWeek() called on invalid/infinite Time object");

    dow = dowMap.at(dayOfWeek());
}


int
Time::day() const {
    if (!isOrdinary())
        throw cor::Exception("Time::Day() called on invalid/infinite Time object");

    return toTm().tm_mday;
}


void
Time::setDay(int dayOfMonth) {
    if (!isOrdinary())
        throw cor::Exception("Time::SetDay() called on invalid/infinite Time object");

    struct tm tc = toTm();
    tc.tm_mday = dayOfMonth;

    mBigTime.mSeconds = timegm(&tc);
}


int
Time::weekOfMonth() const {
    // week 1 starts on the 1st day of the month
    // week 2 starts on the first Sunday after that
    // etc.

    int thisDayOfMonth = day();

    cor::Time r = *this;
    r.setDay(1);
    r = r.nextWeek();
    // r is now first Sunday of the month

    // handle case that month starts on a Sunday
    if (r.day() == 1) {
        if (thisDayOfMonth == 1)
            return 1;
        r = (r + oneSecond()).nextWeek();
    }
    // r is now first Sunday after day 1
    const size_t maxWeeksInAMonth = 6;
    for (size_t w = 1; w <= maxWeeksInAMonth; w++) {
        if (*this < r)
            return w;
        r = (r + oneSecond()).nextWeek();
    }

    // this is impossible and non-sensical
    throw cor::Exception("Time::WeekOfMonth() -- %d is not in the month containing %s\n", thisDayOfMonth,
                         date().c_str());
}


int
Time::dayOfMonth() const {
    if (!isOrdinary())
        throw cor::Exception("Time::DayOfMonth() called on invalid/infinite Time object");

    return toTm().tm_mday; // 1-based
}


int
Time::month() const {
    if (!isOrdinary())
        throw cor::Exception("Time::Month() called on invalid/infinite Time object");

    return toTm().tm_mon + 1;
}


void
Time::setMonth(int month) {
    if (!isOrdinary())
        throw cor::Exception("Time::SetMonth() called on invalid/infinite Time object");

    struct tm tc = toTm();
    tc.tm_mon = month;

    mBigTime.mSeconds = timegm(&tc);
}


int
Time::year() const {
    if (!isOrdinary())
        throw cor::Exception("Time::Year() called on invalid/infinite Time object");

    return toTm().tm_year + 1900;
}


int
Time::dayOfYear() const {
    if (!isOrdinary())
        throw cor::Exception("Time::DayOfYear() called on invalid/infinite Time object");

    return toTm().tm_yday + 1;
}


double
Time::fraction() const {
    if (!isOrdinary())
        throw cor::Exception("Time::Fraction() called on invalid/infinite Time object");

    double r = mBigTime;
    return r - ((long) r);
}


bool
Time::sameDay(const cor::Time &other) const {
    if (!isOrdinary() || !other.isOrdinary())
        throw cor::Exception("Time::SameDay called on non-ordinary time");

    if (day() != other.day())
        return false;
    if (month() != other.month())
        return false;
    return (year() == other.year());
}


Time
Time::topOfSecond(eSnapDirection direction, int quantity) const {
    if (!isOrdinary())
        throw cor::Exception("Time::TopOfSecond() called on invalid/infinite Time object");

    if (direction == eBackwards)
        quantity = -quantity;
    else
        quantity++;

    struct tm t;
    time_t l = mBigTime.mSeconds;
    localtime_r(&l, &t);

    t.tm_sec += quantity;
    time_t s = mktime(&t);

    struct timespec ts;
    ts.tv_sec = s;
    ts.tv_nsec = 0;

    return Time(ts);
}


Time
Time::topOfMinute(eSnapDirection direction, int quantity) const {
    if (!isOrdinary())
        throw cor::Exception("Time::TopOfMinute() called on invalid/infinite Time object");

    if (direction == eBackwards)
        quantity = -quantity;
    else
        quantity++;

    struct tm t;
    time_t l = mBigTime.mSeconds;
    localtime_r(&l, &t);

    t.tm_min += quantity;
    t.tm_sec = 0;
    time_t s = mktime(&t);

    struct timespec ts;
    ts.tv_sec = s;
    ts.tv_nsec = 0;

    return Time(ts);
}


Time
Time::topOfHour(eSnapDirection direction, int quantity) const {
    if (!isOrdinary())
        throw cor::Exception("Time::TopOfHour() called on invalid/infinite Time object");

    if (direction == eBackwards)
        quantity = -quantity;
    else
        quantity++;

    struct tm t;
    time_t l = mBigTime.mSeconds;
    localtime_r(&l, &t);

    t.tm_hour += quantity;
    t.tm_min = 0;
    t.tm_sec = 0;
    time_t s = mktime(&t);

    struct timespec ts;
    ts.tv_sec = s;
    ts.tv_nsec = 0;

    return Time(ts);
}


Time
Time::topOfDay(eSnapDirection direction, int quantity) const {
    if (!isOrdinary())
        throw cor::Exception("Time::TopOfDay() called on invalid/infinite Time object");

    if (direction == eBackwards)
        quantity = -quantity;
    else
        quantity++;

    struct tm t;
    time_t l = mBigTime.mSeconds;
    localtime_r(&l, &t);

    struct tm g;
    gmtime_r(&l, &g);

    t.tm_mday += quantity;
    t.tm_hour = t.tm_hour - g.tm_hour;

    t.tm_min = 0;
    t.tm_sec = 0;
    time_t s = mktime(&t);

    struct timespec ts;
    ts.tv_sec = s;
    ts.tv_nsec = 0;

    return Time(ts);
}


std::string
Time::print(bool decimal) const {
    if (!valid())
        return "invalid";
    if (isPositiveInfinite())
        return "+inf";
    if (isNegativeInfinite())
        return "-inf";

    struct tm t;
    time_t l = mBigTime.mSeconds;
    gmtime_r(&l, &t);

    // final output is in form 'Fri Dec 31 18:08:14.000064007 2021'

    char buffer[500];
    // want 'Fri Dec 31 18:08:14'; year appended after fractional part
    // of seconds
    if (strftime(buffer, sizeof(buffer), "%a %b %d %H:%M:%S", &t) == 0)
        throw cor::Exception("Time:: Could not render time (buffer too small)\n"); // DEFENSIVE
    std::string s(buffer);

    // fractional part of second, if desired
    if (decimal) {
        snprintf(buffer, sizeof(buffer), ".%018lld", (long long) mBigTime.mAttoSeconds);
        s += std::string(buffer);
    }

    // year
    if (strftime(buffer, sizeof(buffer), " %Y", &t) == 0)
        throw cor::Exception("Time:: Could not render time (buffer too small)\n"); // DEFENSIVE
    s += std::string(buffer);

    return s;
}


void
Time::print(std::ostream &os, bool decimal) const {
    os << print(decimal);
}


std::string
Time::hexDump() const {
    return mBigTime.printUnifiedHex();
}


void
Time::fromHexDump(const std::string &hex) {
    mBigTime.fromUnifiedHex(hex);
}


void
Time::round() {
    if (!isOrdinary())
        throw cor::Exception("Time::Round() called on invalid/infinite Time object");

    if (mBigTime.mAttoSeconds >= 500000000000000ll) // 5 with 14 zeros
        mBigTime.mSeconds++;
    mBigTime.mAttoSeconds = 0;
}


void
Time::floor() {
    if (!isOrdinary())
        throw cor::Exception("Time::Floor() called on invalid/infinite Time object");

    mBigTime.mAttoSeconds = 0;
}


void
Time::ceiling() {
    if (!isOrdinary())
        throw cor::Exception("Time::Ceiling() called on invalid/infinite Time object");

    if (mBigTime.mAttoSeconds != 0) {
        mBigTime.mSeconds++;
        mBigTime.mAttoSeconds = 0;
    }
}


Time
Time::nextHour() const {
    if (!isOrdinary())
        throw cor::Exception("Time::NextHour() called on invalid/infinite Time object");

    time_t x = mBigTime.mSeconds;
    x = x % cor::Time::oneHour().seconds();
    if (x != 0)
        return mBigTime.mSeconds + cor::Time::oneHour().seconds() - x;

    // already at top-of-hour
    return mBigTime.mSeconds;
}


Time
Time::nextHourOfDay(int hourOfDay) const {
    if (hourOfDay >= hoursPerDay())
        throw cor::Exception("Time::NextHourOfDay() -- value '%d' out of range", hourOfDay);
    if (!isOrdinary())
        throw cor::Exception("Time::NextHourOfDay() called on invalid/infinite Time object");

    Time r = nextHour();

    int delta = hourOfDay - r.hourOfDay();
    if (delta < 0) // in the past; go to next day
        r += (hoursPerDay() + delta) * oneHour();
    else
        r += delta * oneHour();

    return r;
}


Time
Time::nextDay() const {
    if (!isOrdinary())
        throw cor::Exception("Time::NextDay() called on invalid/infinite Time object");

    time_t x = mBigTime.mSeconds;
    x = x % cor::Time::oneDay().seconds();
    if (x != 0)
        return mBigTime.mSeconds + cor::Time::oneDay().seconds() - x;
    return mBigTime.mSeconds;
}


Time
Time::nextDayOfWeek(int dayOfWeek) const {
    if (dayOfWeek >= daysPerWeek())
        throw cor::Exception("Time::NextDayOfWeek() -- value '%d' out of range", dayOfWeek);
    if (!isOrdinary())
        throw cor::Exception("Time::NextDayOfWeek() called on invalid/infinite Time object");
    Time r = nextDay();

    int delta = dayOfWeek - r.dayOfWeek();
    if (delta < 0) // in the past; go to next day
        r += (daysPerWeek() + delta) * oneDay();
    else
        r += delta * oneDay();

    return r;
}


Time
Time::nextDayOfMonth(int dayOfMonth) const {
    if (!isOrdinary())
        throw cor::Exception("Time::NextDayOfMonth() called on invalid/infinite Time object");

    Time r = nextDay();

    if (r.dayOfMonth() == dayOfMonth)
        return r;

    // if past this day of the month, use next month
    if (r.dayOfMonth() >= dayOfMonth) {
        cor::Time t = Time(r.year(), r.month() + 1, dayOfMonth, 0);
        // check to make sure t is in next month
        if (t.month() != r.month() + 1) {
            // went too far (because dayOfMonth > days in next month);
            // snap back to final day of month
            t.setMonth(r.month() + 1);
            t.setDay(1);
            t -= oneDay();
        }
        return t;
    }

    cor::Time t = Time(r.year(), r.month(), dayOfMonth, 0);
    if (t.month() != r.month()) {
        // went too far (because dayOfMonth > days in this month);
        // snap back to final day of month
        t.setMonth(r.month());
        t.setDay(1);
        t -= oneDay();
    }
    return t;
}


Time
Time::nextMonth() const {
    if (!isOrdinary())
        throw cor::Exception("Time::NextMonth() called on invalid/infinite Time object");

    Time r = nextDay();
    if (r.dayOfMonth() == 0)
        return r;
    // note that day-of-month is 1 based, as is month
    if (r.month() == 12) {
        // first day of January, next year
        return Time(r.year() + 1, 1, 1, 0);
    }

    // first day of next month, this year
    return Time(r.year(), r.month() + 1, 1, 0);
}


Time
Time::nextMonthOfYear(int monthOfYear) const {
    if (monthOfYear > 12)
        throw cor::Exception("Time::NextMonthOfYear() -- value '%d' out of range", monthOfYear);
    if (!isOrdinary())
        throw cor::Exception("Time::NextMonthOfYear() called on invalid/infinite Time object");

    Time r = nextDay();
    if ((r.month() == monthOfYear) && (r.dayOfMonth() == 0))
        return r;

    if (r.month() >= monthOfYear) {
        return Time(r.year() + 1, monthOfYear, 1, 0);
    }
    return Time(r.year(), monthOfYear, 1, 0);
}


void
Time::scale(double factor) {
    if (!valid())
        throw cor::Exception("Scale() called on invalid Time object");
    if (isInfinite()) {
        if (factor == 0) {
            mBigTime.mSeconds = mBigTime.mAttoSeconds = 0;
        }
    } else {
        mBigTime.mSeconds *= factor;
        mBigTime.mAttoSeconds *= factor;
        mBigTime.normalize();
    }
}


Time
Time::average(const Time &other) const {
    if (!isOrdinary() || !other.isOrdinary())
        throw cor::Exception("Time::Average() called on invalid/infinite Time object");

    BigTime r = mBigTime + other.mBigTime;
    r.mSeconds /= 2;
    r.mAttoSeconds /= 2;
    r.normalize();

    Time t;
    t.mBigTime = r;
    t.mState = eStateOrdinary;
    return t;
}


int64_t
Time::secondPortion() const {
    if (!valid())
        throw cor::Exception("Time::SecondPortion() called on invalid Time object");

    if (isPositiveInfinite())
        return BigTime::maxPositive().mSeconds;
    if (isNegativeInfinite())
        return BigTime::maxNegative().mSeconds;

    // ordinary
    return mBigTime.mSeconds;
}


int64_t
Time::attoSecondPortion() const {
    if (!valid())
        throw cor::Exception("Time::AttoSecondPortion() called on invalid Time object");

    if (isPositiveInfinite())
        return BigTime::maxPositive().mAttoSeconds;
    if (isNegativeInfinite())
        return BigTime::maxNegative().mAttoSeconds;

    // ordinary
    return mBigTime.mAttoSeconds;
}


int32_t
Time::attoSecondToNanoSecond(int64_t asec) {
    return asec / ATTOSECONDS_PER_NANOSECOND;
}


/*int64_t
Time::NanoSecondPortion() const
{
    // nanoseconds cannot represent infinite time value; use attoseconds
    // instead
    if (!IsOrdinary())
        throw cor::Exception("Time::NanoSecondPortion() called on invalid/infinite Time object");
    //printf("foo: %lu\n", mBigTime.mAttoSeconds);
    return mBigTime.mAttoSeconds / ATTOSECONDS_PER_NANOSECOND;
}*/

int
Time::seconds() const {
    return secondPortion();
}


int
Time::minutes() const {
    return secondPortion() / 60;
}


int
Time::hours() const {
    return secondPortion() / 3600;
}


int
Time::days() const {
    return secondPortion() / 86400;
}


int
Time::weeks() const {
    return secondPortion() / (86400 * 7);
}


int
Time::months() const {
    return secondPortion() / (86400 * 30);
}


int
Time::years() const {
    return secondPortion() / (86400 * 365);
}


std::string
Time::durationString(size_t unitMax) const {
    std::string r;

    cor::Time n = seconds();
    size_t conversions = 0;

    // Years
    size_t years = n.years();
    if (years) {
        r = Plural(years, "year", "years");
        conversions++;
        n = n.seconds() % (oneYear().seconds());
    }
    if (unitMax && conversions == unitMax)
        return r;

    // Months
    size_t months = n.months();
    if (months) {
        if (conversions != 0)
            r += ", ";
        r += Plural(months, "month", "months");
        conversions++;
        n = n.seconds() % (oneMonth().seconds());
    }
    if (unitMax && conversions == unitMax)
        return r;

    // Weeks
    size_t weeks = n.weeks();
    if (weeks) {
        if (conversions != 0)
            r += ", ";
        r += Plural(weeks, "week", "weeks");
        conversions++;
        n = n.seconds() % (oneWeek().seconds());
    }
    if (unitMax && conversions == unitMax)
        return r;

    // Days
    size_t days = n.days();
    if (days) {
        if (conversions != 0)
            r += ", ";
        r += Plural(days, "day", "days");
        conversions++;
        n = n.seconds() % (oneDay().seconds());
    }
    if (unitMax && conversions == unitMax)
        return r;

    // Hours
    size_t hours = n.hours();
    if (hours) {
        if (conversions != 0)
            r += ", ";
        r += Plural(hours, "hour", "hours");
        conversions++;
        n = n.seconds() % (oneHour().seconds());
    }
    if (unitMax && conversions == unitMax)
        return r;

    // Minutes
    size_t minutes = n.minutes();
    if (minutes) {
        if (conversions != 0)
            r += ", ";
        r += Plural(minutes, "minute", "minutes");
        conversions++;
        n = n.seconds() % (oneMinute().seconds());
    }
    if (unitMax && conversions == unitMax)
        return r;

    // Seconds
    if (n.seconds()) {
        if (conversions != 0)
            r += ", ";
        r += Plural(n.seconds(), "second", "seconds");
    }

    if (conversions == 0)
        r = "0 seconds";

    return r;
}


Time
operator +(const Time &t, double seconds) {
    if (!t.valid())
        throw cor::Exception("Time::operator+ called on invalid Time object");
    if (t.isOrdinary()) {
        Time r = t;
        r += seconds;
        return r;
    }
    return t;
}


Time
operator +(double seconds, const Time &t) {
    return t + seconds;
}


Time
operator +(const Time &t1, const Time &t2) {
    if (!t1.valid() || !t2.valid())
        throw cor::Exception("Time::operator+ called on invalid Time object");

    // contrary infinite
    if ((t1.isPositiveInfinite() && t2.isNegativeInfinite()) ||
        (t1.isNegativeInfinite() && t2.isPositiveInfinite()))
        return Time(Time::eInvalid);

    // one is infinite
    if (t1.isInfinite())
        return t1;
    if (t2.isInfinite())
        return t2;

    // both ordinary
    return t1.toBigTime() + t2.toBigTime();
}


Time
operator *(const Time &t, double d) {
    if (!t.valid())
        throw cor::Exception("Time::operator* called on invalid Time object");

    if (d == 0)
        return Time(0);

    cor::Time r = t;
    r.scale(d);

    return r;
}


Time operator *(double d, const Time &t) {
    return t * d;
}


Time operator *(const Time &t, int d) {
    return (double) d * t;
}


Time operator *(int d, const Time &t) {
    return (double) d * t;
}


Time
operator -(const Time &t, double seconds) {
    Time r = t;
    r -= seconds;
    return r;
}


Time
operator -(double seconds, const Time &t) {
    return cor::Time(seconds) - t;
}


Time
operator -(const Time &t1, const Time &t2) {
    if (!t1.valid() || !t2.valid())
        throw cor::Exception("Time::operator- called on invalid Time object");

    // contrary infinite
    if ((t1.isPositiveInfinite() && t2.isNegativeInfinite()) ||
        (t1.isNegativeInfinite() && t2.isPositiveInfinite()))
        return Time(Time::eInvalid);

    // one is infinite
    if (t1.isInfinite())
        return t1;
    if (t2.isInfinite())
        return t2;

    // both ordinary
    return t1.toBigTime() - t2.toBigTime();
}


bool
operator >(const Time &t1, const Time &t2) {
    if (!t1.valid() || !t2.valid())
        throw cor::Exception("Time::operator> called on invalid Time object");

    // identical infinite
    if (t1.isPositiveInfinite() && t2.isPositiveInfinite())
        return false;
    if (t1.isNegativeInfinite() && t2.isNegativeInfinite())
        return false;

    // only one is infinite, or both are contrary infinite
    if (t1.isPositiveInfinite() || t2.isNegativeInfinite())
        return true;
    if (t2.isPositiveInfinite() || t1.isNegativeInfinite())
        return false;

    // both ordinary
    return t1.toBigTime() > t2.toBigTime();
}


bool
operator >=(const Time &t1, const Time &t2) {
    if (!t1.valid() || !t2.valid())
        throw cor::Exception("Time::operator>= called on invalid Time object");

    // identical infinite
    if (t1.isPositiveInfinite() && t2.isPositiveInfinite())
        return true;
    if (t1.isNegativeInfinite() && t2.isNegativeInfinite())
        return true;

    // only one is infinite, or both are contrary infinite
    if (t1.isPositiveInfinite() || t2.isNegativeInfinite())
        return true;
    if (t2.isPositiveInfinite() || t1.isNegativeInfinite())
        return false;

    // both ordinary
    return t1.toBigTime() >= t2.toBigTime();
}


bool
operator <(const Time &t1, const Time &t2) {
    if (!t1.valid() || !t2.valid())
        throw cor::Exception("Time::operator< called on invalid Time object");

    // identical infinite
    if (t1.isPositiveInfinite() && t2.isPositiveInfinite())
        return false;
    if (t1.isNegativeInfinite() && t2.isNegativeInfinite())
        return false;

    // only one is infinite, or both are contrary infinite
    if (t1.isPositiveInfinite() || t2.isNegativeInfinite())
        return false;
    if (t2.isPositiveInfinite() || t1.isNegativeInfinite())
        return true;

    // both ordinary
    return t1.toBigTime() < t2.toBigTime();
}


bool
operator <=(const Time &t1, const Time &t2) {
    if (!t1.valid() || !t2.valid())
        throw cor::Exception("Time::operator<= called on invalid Time object");

    // identical infinite
    if (t1.isPositiveInfinite() && t2.isPositiveInfinite())
        return true;
    if (t1.isNegativeInfinite() && t2.isNegativeInfinite())
        return true;

    // only one is infinite, or both are contrary infinite
    if (t1.isPositiveInfinite() || t2.isNegativeInfinite())
        return false;
    if (t2.isPositiveInfinite() || t1.isNegativeInfinite())
        return true;

    // both ordinary
    return t1.toBigTime() <= t2.toBigTime();
}


bool
operator ==(const Time &t1, const Time &t2) {
    // both invalid
    if (!t1.valid() && !t2.valid())
        return true;
    // only one invalid
    if (!t1.valid() || !t2.valid())
        return false;

    // identical infinite
    if (t1.isPositiveInfinite() && t2.isPositiveInfinite())
        return true;
    if (t1.isNegativeInfinite() && t2.isNegativeInfinite())
        return true;

    // only one is infinite, or both are contrary infinite
    if (t1.isInfinite() || t2.isInfinite())
        return false;

    // both ordinary
    return t1.toBigTime() == t2.toBigTime();
}


bool
operator !=(const Time &t1, const Time &t2) {
    return !(t1 == t2);
}


std::ostream &
operator<<(std::ostream &os, const Time &t) {
    t.print(os);
    return os;
}


LocalTime::LocalTime(const std::string &timezone) : Time(),
                                                    mTimezone(timezone) {
    setTimezone();
}


LocalTime::LocalTime(const std::string &timezone, const Time &t) : Time(t),
                                                                   mTimezone(timezone) {
    setTimezone();
}


LocalTime::LocalTime(const std::string &timezone, const time_t &t) : Time(t),
                                                                     mTimezone(timezone) {
    setTimezone();
}


LocalTime::LocalTime(const std::string &timezone, const timespec &t) : Time(t),
                                                                       mTimezone(timezone) {
    setTimezone();
}


LocalTime::LocalTime(const std::string &timezone, const struct tm &t) : Time(t),
                                                                        mTimezone(timezone) {
    setTimezone();
}


LocalTime::~LocalTime() {
}


int
LocalTime::hourOfDay() const {
    struct tm t;
    time_t l = mBigTime.mSeconds;
    localtime_r(&l, &t);

    return t.tm_hour;
}


std::string LocalTime::print() const {
    struct tm t;
    time_t l = mBigTime.mSeconds;
    localtime_r(&l, &t);

    char buffer[500];
    asctime_r(&t, buffer);
    std::string r(buffer);
    r = cor::Trim(r);
    return r;
}


void
LocalTime::setTimezone() {
    setenv("TZ", mTimezone.c_str(), 1);
    tzset();
}


// source: https://gist.github.com/diabloneo/9619917
double
operator-(struct timespec &x, struct timespec &y) {
    struct timespec result;

    result.tv_sec = x.tv_sec - y.tv_sec;
    result.tv_nsec = x.tv_nsec - y.tv_nsec;
    if (result.tv_nsec < 0) {
        --result.tv_sec;
        result.tv_nsec += 1000000000L;
    }

    return result.tv_sec >= 0 ? result.tv_sec + result.tv_nsec / 1e9 : result.tv_sec - result.tv_nsec / 1e9;
}
}
