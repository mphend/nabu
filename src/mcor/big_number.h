//  bigtime.h : high resolution fractional number
//
//

#pragma once


#include <cstdint>
#include <string>

#include <mcor/muuid.h>


/** High resolution numeric value
 *
 * This object is invalid until set and will throw if used in that state.
 *
 *  Represents an integer count of units and an integer count of atto-units (1E-18). This is not a big
 *  floating-point number.
 *
 *  For a notion of scale:
 *  Can represent attosecond accuracy over +/- 29 billion years; an attosecond is 1e-18 seconds,
 *  which is smaller than any observed or theorized physical event, or something like that.
 *
 *  Note: the full 64-bits of fractional is not used, in order to be simple to represent power
 *  of ten unit systems.
 *
 *  This value is large enough to get away with assumptions like that the max value represents
 *  infinity, and that there are no accidental collisions.
 */
class BigNumber
{
public:
    BigNumber();
    BigNumber(int64_t integer, int64_t fractional, bool normalizeNow = true);
    BigNumber(double d);

    // return the integer part
    int64_t integerPart() const { return mIntegerPart; }
    // set the integer part
    void integerPart(int64_t integerPart) { mIntegerPart = integerPart; mValid = true; }
    // return the fractional part
    int64_t fractionalPart() const { return mFractionalPart; }
    // set the fractional part
    void fractionalPart(int64_t fractionalPart) { mFractionalPart = fractionalPart; mValid = true; normalize();}

    BigNumber& operator +=(BigNumber other);
    BigNumber& operator -=(BigNumber other);
    operator double() const;

    static BigNumber maxPositive();
    static BigNumber maxNegative();

    // an explicitly-invalid value; note this is same as default constructor, but here for
    // writing clear code.
    static BigNumber invalid();

    bool isMaxPositive() const;
    bool isMaxNegative() const;
    bool isZero() const;

    bool valid() const { return mValid; }

    bool isInfinite() const { return isMaxPositive() || isMaxNegative(); }
    bool isPositiveInfinite() const { return isMaxPositive(); }
    bool isNegativeInfinite() const { return isMaxNegative(); }

    // valid, and neither positive nor negative infinity
    bool isOrdinary() const { return valid() && !isInfinite(); }

    void normalize();

    std::string printFractional() const;
    std::string printFractionalHex() const;
    // prints seconds and attoseconds as a 32 character string of hex digits
    std::string printUnifiedHex() const;
    std::string print() const;
    std::string hexDump() const;

    void fromUnifiedHex(const std::string& hex);

    // packs the integer part into the top 8 bytes and the fractional part
    // into the bottom 8 bytes of the uuid
    muuid::uuid toUuid() const;

private:
    int64_t mIntegerPart;
    int64_t mFractionalPart;
    bool mValid;

    friend BigNumber operator+(BigNumber t1, BigNumber t2);
    friend BigNumber operator-(BigNumber t1, BigNumber t2);
    friend bool operator==(BigNumber t1, BigNumber t2);
    friend bool operator>(BigNumber t1, BigNumber t2);
    friend bool operator>=(BigNumber t1, BigNumber t2);
    friend bool operator<(BigNumber t1, BigNumber t2);
    friend bool operator<=(BigNumber t1, BigNumber t2);
};

BigNumber operator+(BigNumber t1, BigNumber t2);
BigNumber operator-(BigNumber t1, BigNumber t2);
bool operator==(BigNumber t1, BigNumber t2);
bool operator>(BigNumber t1, BigNumber t2);
bool operator>=(BigNumber t1, BigNumber t2);
bool operator<(BigNumber t1, BigNumber t2);
bool operator<=(BigNumber t1, BigNumber t2);

