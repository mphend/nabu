//  bigtime.cpp : timespec-like representation of time, but 64 bits
//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//
//  This work is based on timespec math routines originally by
//  Daniel Collins (2017) and Alex Forencich (2019).

#include <stdio.h>
#include <cinttypes>
#include <iostream>

#include "binary.h"
#include "mexception.h"

#include "big_number.h"

#define ATTOS_PER_INTEGER 1000000000000000000ll


// no meaningful "unset" numeric value exists, so a default-constructed
// BigNumber is invalid until given an explicit value
BigNumber::BigNumber() : mIntegerPart(0), mFractionalPart(0), mValid(false) {
}


BigNumber::BigNumber(int64_t seconds, int64_t attoSeconds, bool normalizeNow) : mIntegerPart(seconds),
                                                                            mFractionalPart(attoSeconds),
                                                                            mValid(true) {
    if (normalizeNow)
        normalize();
}


BigNumber::BigNumber(double d) {
    mIntegerPart = (int64_t) d;
    mFractionalPart = (d - (int64_t) (d)) * ATTOS_PER_INTEGER;
    mValid = true;

    normalize();
}


BigNumber BigNumber::invalid() {
    return BigNumber();
}


BigNumber &BigNumber::operator +=(BigNumber other) {
    other.normalize();
    *this = *this + other;
    return *this;
}


BigNumber &BigNumber::operator -=(BigNumber other) {
    other.normalize();
    *this = *this - other;
    return *this;
}


BigNumber::operator double() const {
    return ((double) (mIntegerPart) + ((double) (mFractionalPart) / ATTOS_PER_INTEGER));
}


BigNumber BigNumber::maxPositive() {
    // the largest representable value: largest integer part, and (since
    // mFractionalPart is always a non-negative floor-style remainder,
    // regardless of sign) the largest legal fractional remainder at that
    // integer. Using INT64_MAX for both fields (as if unaware of that
    // convention) would force normalize()'s carry loop to run ~9 times,
    // overflowing mIntegerPart and silently wrapping this "largest value"
    // sentinel into a large-magnitude *negative* one -- passing
    // normalizeNow=false here isn't enough by itself, either, since every
    // comparison/arithmetic operator re-normalizes its by-value operands
    // regardless of how they were constructed; what actually matters is
    // that this bit pattern is already normalized, so that re-normalizing
    // it is a no-op.
    return BigNumber(INT64_MAX, ATTOS_PER_INTEGER - 1, false);
}


BigNumber BigNumber::maxNegative() {
    // the smallest representable value: most negative integer part, and
    // (floor-style) zero fractional remainder there -- already normalized,
    // for the same reason as maxPositive() above.
    return BigNumber(INT64_MIN, 0, false);
}


bool BigNumber::isMaxPositive() const {
    return *this == maxPositive();
}


bool BigNumber::isMaxNegative() const {
    return *this == maxNegative();
}


bool BigNumber::isZero() const {
    return mIntegerPart == 0 && mFractionalPart == 0;
}


void BigNumber::normalize() {
    while (mFractionalPart >= ATTOS_PER_INTEGER) {
        ++(mIntegerPart);
        mFractionalPart -= ATTOS_PER_INTEGER;
    }

    while (mFractionalPart <= -ATTOS_PER_INTEGER) {
        --(mIntegerPart);
        mFractionalPart += ATTOS_PER_INTEGER;
    }

    if (mFractionalPart < 0) {
        // Decrement mSeconds and roll mAttoSeconds over.

        --(mIntegerPart);
        mFractionalPart = (ATTOS_PER_INTEGER + mFractionalPart);
    }
}


std::string BigNumber::printFractional() const {
    char buffer[120];
    // print integer part
    size_t n = snprintf(buffer, sizeof(buffer), "%" PRId64, mIntegerPart);

    // decimal potion
    if (mFractionalPart != 0) {
        buffer[n++] = '.';
        uint64_t a = mFractionalPart;
        uint64_t d = ATTOS_PER_INTEGER / 10;
        for (size_t i = 0; i < 64; i++) {
            if (a == 0) {
                break;
            }
            unsigned digit = (a / d);
            buffer[n++] = digit + '0'; // ASCII only
            a -= d * digit;
            d /= 10;
        }
        buffer[n] = 0; // terminate
    }

    return buffer;
}


std::string BigNumber::printFractionalHex() const {
    char buffer[120];
    // print integer part
    size_t n = snprintf(buffer, sizeof(buffer), "0x%016" PRIx64, mIntegerPart);
    snprintf(buffer + n, sizeof(buffer) - n, " 0x%016" PRIx64, mFractionalPart);

    return buffer;
}


std::string BigNumber::printUnifiedHex() const {
    char buffer[120];
    // print integer part
    size_t n = snprintf(buffer, sizeof(buffer), "%016" PRIx64 "%016" PRIx64, mIntegerPart, mFractionalPart);

    return buffer;
}


std::string BigNumber::print() const {
    char buffer[120];
    snprintf(buffer, sizeof(buffer), "%" PRId64 " sec, %" PRId64 " asec", mIntegerPart, mFractionalPart);
    return buffer;
}


std::string BigNumber::hexDump() const {
    char buffer[120];
    snprintf(buffer, sizeof(buffer), "0x%" PRIx64 " sec, 0x%" PRIx64 " asec", mIntegerPart, mFractionalPart);
    return buffer;
}


void BigNumber::fromUnifiedHex(const std::string &hex) {
    if (hex.size() != 32)
        throw cor::Exception("BigNumber::FromUnifiedHex() -- argument is not valid");
    uint64_t seconds = 0, attoSeconds = 0;
    sscanf(hex.c_str(), "%16" SCNx64, &seconds);
    sscanf(hex.c_str() + 16, "%16" SCNx64, &attoSeconds);
    mIntegerPart = (int64_t) seconds;
    mFractionalPart = (int64_t) attoSeconds;
    mValid = true;
}


muuid::uuid BigNumber::toUuid() const {
    unsigned char bytes[16];
    cor::pack64(bytes, (uint64_t) mIntegerPart);
    cor::pack64(bytes + 8, (uint64_t) mFractionalPart);

    muuid::uuid u;
    u.set(bytes);
    return u;
}


BigNumber operator+(BigNumber ts1, BigNumber ts2) {
    ts1.normalize();
    ts2.normalize();

    ts1.mIntegerPart += ts2.mIntegerPart;
    ts1.mFractionalPart += ts2.mFractionalPart;

    ts1.normalize();
    return ts1;
}


BigNumber operator-(BigNumber ts1, BigNumber ts2) {
    ts1.normalize();
    ts2.normalize();

    ts1.mIntegerPart -= ts2.mIntegerPart;
    ts1.mFractionalPart -= ts2.mFractionalPart;

    ts1.normalize();
    return ts1;
}


bool operator==(BigNumber ts1, BigNumber ts2) {
    ts1.normalize();
    ts2.normalize();

    return (ts1.mIntegerPart == ts2.mIntegerPart &&
            ts1.mFractionalPart == ts2.mFractionalPart);
}


bool operator>(BigNumber ts1, BigNumber ts2) {
    ts1.normalize();
    ts2.normalize();

    return (ts1.mIntegerPart > ts2.mIntegerPart ||
            (ts1.mIntegerPart == ts2.mIntegerPart &&
             ts1.mFractionalPart > ts2.mFractionalPart));
}


bool operator>=(BigNumber ts1, BigNumber ts2) {
    ts1.normalize();
    ts2.normalize();

    return (ts1.mIntegerPart > ts2.mIntegerPart ||
            (ts1.mIntegerPart == ts2.mIntegerPart &&
             ts1.mFractionalPart >= ts2.mFractionalPart));
}


bool operator<(BigNumber ts1, BigNumber ts2) {
    ts1.normalize();
    ts2.normalize();

    return (ts1.mIntegerPart < ts2.mIntegerPart ||
            (ts1.mIntegerPart == ts2.mIntegerPart &&
             ts1.mFractionalPart < ts2.mFractionalPart));
}


bool operator<=(BigNumber ts1, BigNumber ts2) {
    ts1.normalize();
    ts2.normalize();

    return (ts1.mIntegerPart < ts2.mIntegerPart ||
            (ts1.mIntegerPart == ts2.mIntegerPart &&
             ts1.mFractionalPart <= ts2.mFractionalPart));
}
