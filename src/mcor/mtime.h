//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//

#pragma once

#include <string>
#include <time.h>

#include <mcor/bigtime.h>

namespace cor {

/** Converts time representations around and provides common time math operations.
 *
 *  This uses BigTime for its representation, see that class for its limits and granularity.
 */
class Time {
public:
    enum Initialize { eNow, eInvalid };

    Time(Initialize = eNow); // now
    Time(const time_t &t);

    Time(const timespec &t);

    Time(const BigTime &t);

    Time(int64_t seconds, int64_t attoSeconds);

    Time(const struct tm &t);

    // one-based index; Jan 1 2024 is (2024, 1, 1, 0.0)
    Time(int year, int month, int day, double second);

    // default format is same as that of print(false) output
    Time(const std::string &t, const char *format = NULL);

    static Time positiveInf();

    static Time negativeInf();

    static Time zero();

    static Time iota(); // smallest representable duration

    // duration equal to one second
    static Time oneSecond();

    // duration equal to one minute
    static Time oneMinute();

    // duration equal to one hour
    static Time oneHour();

    // duration equal to one day
    static Time oneDay();

    // duration equal to one week
    static Time oneWeek();

    // duration equal to one 31-day month
    static Time oneMonth();

    // duration equal to one 365-day year
    static Time oneYear();

    static int hoursPerDay() { return 24; }
    static int daysPerWeek() { return 7; }

    virtual ~Time();

    bool valid() const;

    bool isOrdinary() const;

    bool isInfinite() const;

    bool isPositiveInfinite() const;

    bool isNegativeInfinite() const;

    bool isZero() const;

    bool isNegative() const;

    bool isPositive() const;

    // see 'man strptime' for complete format options:
    //   %Y     The year, including century (for example, 1991)
    //   %m     The month number (1–12)
    //   %d     The day of month (1–31)
    //   %H     The hour (0–23)
    //   %M     The minute (0–59)
    //   %S     The second (0–60; 60 may occur for leap seconds; earlier also 61 was allowed)
    void fromString(const std::string &s, const char *format = NULL);

    // must be %H:%M:%S
    void timeOfDayFromString(const std::string &s);

    std::string toString(const char *format) const;

    std::string date() const;

    std::string timeOfDay() const;

    // this is rare; avoid confusing compiler with constructor
    static Time fromDouble(double d);

    double toDouble() const;

    struct timespec toTimeSpec() const { return mBigTime.toTimeSpec(); }
    BigTime toBigTime() const { return mBigTime; }

    Time &operator +=(const cor::Time &other);
    Time &operator +=(double seconds);
    Time &operator ++(int);
    Time &operator ++();
    Time &operator -=(const cor::Time &other);
    Time &operator -=(double seconds);
    Time &operator --(int);
    Time &operator --();
    Time &operator *=(const cor::Time &other);
    Time &operator *=(double seconds);
    Time &operator /=(const cor::Time &other);
    Time &operator /=(double seconds);

    struct tm toTm() const;

    int hourOfDay() const;
    void setHourOfDay(int hourOfDay);

    int minute() const;
    void setMinute(int minute);

    int second() const;
    void setSecond(int second);

    int secondOfDay() const;
    void setSecondOfDay(int second);

    int dayOfWeek() const; // 0 based
    void dayOfWeek(std::string &dow); // full capitalized word, 'Monday', etc.
    int day() const; // day of month, 1 based
    void setDay(int dayOfMonth); // 1 based
    int weekOfMonth() const; // 1 based
    int dayOfMonth() const; // 1 based
    int month() const; // 1 based
    void setMonth(int month); // 1 based
    int year() const;

    int dayOfYear() const; // 1 based
    double fraction() const; // partial second

    // returns whether other is the same day as this
    bool sameDay(const cor::Time &other) const;

    // return time at top of [second, minute, hour, day]
    //  quantity = 0, direction = eBackwards :
    //       top of current minute (time moves back 60 seconds or less)
    //  quantity = 0, direction = eForwards :
    //        top of next minute (time moves forward 60 seconds or less)
    //  quantity = 1, direction = eBackwards :
    //        top of previous minute (time moves back 60 seconds or more)
    //   etc.
    enum eSnapDirection { eBackwards, eForwards };

    Time topOfSecond(eSnapDirection direction, int quantity) const;
    Time topOfMinute(eSnapDirection direction, int quantity) const;
    Time topOfHour(eSnapDirection direction, int quantity) const;
    Time topOfDay(eSnapDirection direction, int quantity) const;

    virtual std::string print(bool decimal = false) const;

    void print(std::ostream &, bool decimal = false) const;

    // produces 32 hex digits as a string representing time
    std::string hexDump() const;

    // set time based on hex digit string in same format as HexDump output
    void fromHexDump(const std::string &hex);

    // round to nearest second
    void round();

    // round to last second
    void floor();

    // round to next second
    void ceiling();

    // round forward to next hour; does not advance if on the hour
    Time nextHour() const;

    // round to next hour of day
    Time nextHourOfDay(int hourOfDay) const;

    // round to next day; does not advance if midnight
    Time nextDay() const;

    // round to next day of week; does not advance if at midnight on the day of week
    Time nextDayOfWeek(int dayOfWeek) const;

    // round to next week
    Time nextWeek() const { return nextDayOfWeek(0); }
    // round to next day-of-month; if the month does not have this day, the
    // final day of the month is used.
    //    on Jan 30, NextDayOfMonth(30) = Feb 28/29
    //    on Feb 15, NextDayOfMonth(30) = Feb 28/29
    //    on Mar 30, NextDayOfMonth(30) = Apr 30
    Time nextDayOfMonth(int weekOfMonth) const;

    // round to next month
    Time nextMonth() const;

    // round to next month of year
    Time nextMonthOfYear(int monthOfYear) const;

    // scale
    void scale(double factor);

    // return the midpoint between this and other
    Time average(const Time &other) const;

    int64_t secondPortion() const;

    int64_t attoSecondPortion() const;

    static int32_t attoSecondToNanoSecond(int64_t asec);

    // ==== duration units

    // number of seconds
    int seconds() const;
    // number of minutes
    int minutes() const;
    // number of hours
    int hours() const;
    // number of days
    int days() const;
    // number of weeks
    int weeks() const;
    // number of 30-day months
    int months() const;
    // number of 365-day years
    int years() const;

    // create string in duration units above, e.g.,
    //    '1 year, 7 months, 4 days, 2 hours, 43 minutes, and 1 second'
    // if unitMax is non-zero, will produce no more than that many
    // units with truncation (not rounding), e.g., if unitMax==2
    //    '1 year, 7 months'
    std::string durationString(size_t unitMax = 0) const;

protected:
    enum State { eStateInvalid, eStateOrdinary, eStatePositiveInf, eStateNegativeInf };

    State mState;
    BigTime mBigTime;
};

Time operator +(const Time &t, double seconds);

Time operator +(double seconds, const Time &t);

Time operator +(const Time &t1, const Time &t2);

Time operator *(const Time &t, double d);

Time operator *(double d, const Time &t);

Time operator *(const Time &t, int n);

Time operator *(int n, const Time &t);

Time operator -(const Time &t, double seconds);

Time operator -(double seconds, const Time &t);

Time operator -(const Time &t1, const Time &t2);

bool operator >(const Time &t1, const Time &t2);

bool operator >=(const Time &t1, const Time &t2);

bool operator <(const Time &t1, const Time &t2);

bool operator <=(const Time &t1, const Time &t2);

bool operator ==(const Time &t1, const Time &t2);

bool operator !=(const Time &t1, const Time &t2);

class LocalTime : public Time {
public:
    LocalTime(const std::string &timezone); // now
    LocalTime(const std::string &timezone, const cor::Time &t);

    LocalTime(const std::string &timezone, const time_t &t);

    LocalTime(const std::string &timezone, const timespec &t);

    LocalTime(const std::string &timezone, const struct tm &t);

    virtual ~LocalTime();

    int hourOfDay() const;

    std::string print() const;

    void print(std::ostream &) const;

protected:
    void setTimezone();

    const std::string mTimezone;
};

std::ostream &operator<<(std::ostream &os, const Time &t);

// returns time, in seconds, between timespecs
double operator-(struct timespec &x, struct timespec &y);
}
