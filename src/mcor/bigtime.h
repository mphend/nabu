//  bigtime.h : timespec-like representation of time, but 64 bits
//
//

#pragma once


#include <cstdint>
#include <string>


/** High definition time value
 *
 *  Can represent attosecond accuracy over +/- 29 billion years; an attosecond is 1e-18 seconds.
 *
 *  This value is large enough to get away with assumptions like that the max value represents
 *  infinite, and that there are no accidental collisions.
 */
struct BigTime
{
    BigTime();
    BigTime(int64_t seconds, int64_t attoSeconds, bool normalizeNow = true);
    BigTime(double d);
    int64_t mSeconds;
    int64_t mAttoSeconds;

    BigTime& operator +=(BigTime other);
    BigTime& operator -=(BigTime other);
    operator double() const;

    void fromTimeSpec(const struct timespec& ts);
    struct timespec toTimeSpec() const;

    static BigTime maxPositive();
    static BigTime maxNegative();

    void normalize();

    std::string printFractional() const;
    std::string printFractionalHex() const;
    // prints seconds and attoseconds as a 32 character string of hex digits
    std::string printUnifiedHex() const;
    std::string print() const;
    std::string hexDump() const;

    void fromUnifiedHex(const std::string& hex);
};

BigTime operator+(BigTime t1, BigTime t2);
BigTime operator-(BigTime t1, BigTime t2);
bool operator==(BigTime t1, BigTime t2);
bool operator>(BigTime t1, BigTime t2);
bool operator>=(BigTime t1, BigTime t2);
bool operator<(BigTime t1, BigTime t2);
bool operator<=(BigTime t1, BigTime t2);

