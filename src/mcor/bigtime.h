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
    BigTime(int64_t seconds, int64_t attoSeconds, bool normalize = true);
    BigTime(double d);
    int64_t mSeconds;
    int64_t mAttoSeconds;

    BigTime& operator +=(BigTime other);
    BigTime& operator -=(BigTime other);
    operator double() const;

    void FromTimeSpec(const struct timespec& ts);
    struct timespec ToTimeSpec() const;

    static BigTime MaxPositive();
    static BigTime MaxNegative();

    void Normalize();

    std::string PrintFractional() const;
    std::string PrintFractionalHex() const;
    // prints seconds and attoseconds as a 32 character string of hex digits
    std::string PrintUnifiedHex() const;
    std::string Print() const;
    std::string HexDump() const;

    void FromUnifiedHex(const std::string& hex);
};

BigTime operator+(BigTime t1, BigTime t2);
BigTime operator-(BigTime t1, BigTime t2);
bool operator==(BigTime t1, BigTime t2);
bool operator>(BigTime t1, BigTime t2);
bool operator>=(BigTime t1, BigTime t2);
bool operator<(BigTime t1, BigTime t2);
bool operator<=(BigTime t1, BigTime t2);

