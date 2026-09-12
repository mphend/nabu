//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//

// THIS IS NOT CURRENTLY USED
//
// This is part of multi-dimensional support. Ignore this file for now.
//
//

#include <mcor/binary.h>
#include <mcor/mexception.h>
#include <mcor/strutil.h>

#include "address.h"

namespace {

// shifts the bits selected by 'mask' down so they start at bit 0. Assumes
// mask's set bits form a single contiguous run, as enforced by
// AddressResolver::pushRadix().
uint64_t extractField(int64_t fieldValue, int64_t maskValue) {
    uint64_t v = (uint64_t) fieldValue;
    uint64_t m = (uint64_t) maskValue;

    if (m == 0)
        return 0;

    uint64_t bit = 1;
    int shift = 0;
    while (!(m & bit)) {
        bit <<= 1;
        shift++;
    }

    return (v & m) >> shift;
}


// a radix's contiguous run of bits lives entirely in one of the two
// BigNumber fields, so combining the two extractions with '|' is safe
nabu::Chunk extractChunk(const BigNumber &value, const BigNumber &mask) {
    uint64_t fromInteger = extractField(value.integerPart(), mask.integerPart());
    uint64_t fromFractional = extractField(value.fractionalPart(), mask.fractionalPart());

    return (nabu::Chunk) (fromInteger | fromFractional);
}

} // end anonymous namespace


namespace nabu {
Coordinate::Coordinate(const BigNumber &n) : std::vector<BigNumber>(1, n) {
}


Coordinate::Coordinate(const BigNumber &n1, const BigNumber &n2) : std::vector<BigNumber>(2) {
    (*this)[0] = n1;
    (*this)[1] = n2;
}


Coordinate::Coordinate(size_t size) : std::vector<BigNumber>(size) {
}


std::string
Coordinate::print() const {
    if (empty())
        return "";
    if (size() == 1)
        return front().printFractional();

    std::string s = "< ";
    for (size_t i = 0; i < size() - 1; i++)
        s += operator[](i).printFractional() + ", ";
    s += back().print() + " >";

    return s;
}


std::string Coordinate::printHex() const {
    if (empty())
        return "";
    if (size() == 1)
        return front().printFractionalHex();

    std::string s = "< ";
    for (size_t i = 0; i < size() - 1; i++)
        s += operator[](i).printFractionalHex() + ", ";
    s += back().print() + " >";

    return s;
}


PhysicalAddress::PhysicalAddress() {
}


PhysicalAddress::PhysicalAddress(const ColumnId &column, const Coordinate &coordinate) : mColumn(column),
    mCoordinate(coordinate) {
    cor::HashValue hash = column.hash();

    // Convert hash of column into a one-dimensional coordinate. There is no
    // physical interpretation of this, but the desire is to have two layers
    // of metadata for columns with evenly-distributed density. Thus the hash
    // of an already unique, but not necessarily uncorrelated (bit-wise), number.
    mColumnHash = Coordinate(1);
    mColumnHash[0].integerPart(cor::unpack64(hash.mValue));
    mColumnHash[0].fractionalPart(cor::unpack64(hash.mValue + 8));
}


std::string PhysicalAddress::print() const {
    std::string s = mColumn.string();
    s += " (" + mColumnHash.printHex() + ") ";
    s += mCoordinate.print();
    return s;
}


AddressResolver::AddressResolver() {
}


void AddressResolver::pushRadix(const Coordinate &radix) {
    //printf("Radix being pushed: 0x%lx 0x%lx\n", radix.front().mSeconds, radix.front().mAttoSeconds);

    // valid radix:
    // * must have same number of dimensions
    // * each radix must not overlap any other in its dimension; 0x0f and 0xf0,
    //   not 0x0f and 0x03, for example
    // * radix must be a single contiguous set of bits, like 0x00fff or 0x3;
    //   not 0x5A, etc.

    if (!mRadixes.empty() && mRadixes.front().size() != radix.size()) {
        throw cor::Exception("AddressResolver::PushRadix() -- new radix is of dimension %ld, not %ld",
                             radix.size(),
                             mRadixes.front().size());
    }

    // construct the current bitmask. It has already been checked by previous
    // calls of PushRadix, so it is known to conform to the expectations above.
    Coordinate totalMask(radix.size());
    for (size_t i = 0; i < mRadixes.size(); i++) {
        for (size_t j = 0; j < mRadixes[i].size(); j++) {
            totalMask[j].fractionalPart( totalMask[j].fractionalPart() | mRadixes[i][j].fractionalPart());
            totalMask[j].integerPart(totalMask[j].integerPart() | mRadixes[i][j].integerPart());
        }
    }
    //printf("totalMask existing = %s\n", totalMask.PrintHex().c_str());

    // check for contiguous bits
    for (size_t i = 0; i < radix.size(); i++) {
        bool set = false;
        int count = 0;

        for (size_t f = 0; f < 2; f++) {
            const int64_t field = f == 0 ? (radix[i].integerPart()) : (radix[i].fractionalPart());
            uint64_t bit = 0x8000000000000000ll;
            for (size_t j = 0; j < 64; j++) {
                if (bit & field) {
                    //printf("0x%lx & 0x%lx is set\n", bit, field);
                    if (!set) {
                        set = true;
                        count++;
                    }
                } else {
                    //printf("0x%lx & 0x%lx is clear\n", bit, field);
                    if (set)
                        set = false;
                }
                bit = bit >> 1;
            }
        }
        //printf("count = %ld\n", count);
        if (count != 1)
            throw cor::Exception("AddressResolver::PushRadix() -- radix %s is not contiguous bits",
                                 radix.printHex().c_str());
    }

    // check for continuity against existing bits
    for (size_t i = 0; i < radix.size(); i++) {
        bool set = false;
        int count = 0;

        for (size_t f = 0; f < 2; f++) {
            int64_t x;
            if (f == 0) {
                x = totalMask[i].integerPart();
                if (x & radix[i].integerPart()) {
                    throw cor::Exception(
                        "AddressResolver::PushRadix() -- radix[%ld] 0x%lx overlaps existing bits (0x%lx)",
                        i,
                        radix[i].integerPart(),
                        totalMask[i].integerPart());
                }
                x = x | radix[i].integerPart();
            } else {
                x = totalMask[i].fractionalPart();
                if (x & radix[i].fractionalPart()) {
                    throw cor::Exception(
                        "AddressResolver::PushRadix() -- radix[%ld] 0x%lx overlaps existing bits (0x%lx)",
                        i,
                        radix[i].fractionalPart(),
                        totalMask[i].fractionalPart());
                }
                x = x | radix[i].fractionalPart();
            }
            //printf("%ld: x = 0x%lx\n", f, x);

            uint64_t bit = 0x8000000000000000ll;
            for (size_t j = 0; j < 64; j++) {
                if (bit & x) {
                    //printf("0x%lx & 0x%lx is set\n", bit, x);
                    if (!set) {
                        set = true;
                        count++;
                    }
                } else {
                    //printf("0x%lx & 0x%lx is clear\n", bit, x);
                    if (set)
                        set = false;
                }
                bit = bit >> 1;
            }
            //printf("%ld: set = %d, count = %d\n", f, set, count);
        }
        //printf("count = %ld\n", count);
        if (count != 1)
            throw cor::Exception("AddressResolver::PushRadix() -- radix %s is not contiguous with previous bits",
                                 radix.printHex().c_str());
    }

    mRadixes.push_back(radix);
}


ChunkPath AddressResolver::resolve(size_t layer,
                         const PhysicalAddress &physicalAddress) {
    if (layer >= mRadixes.size())
        throw cor::Exception("AddressResolver::Resolve() -- do not have enough radix depth for layer %ld\n", layer);

    const Coordinate &coordinate = physicalAddress.mCoordinate;
    size_t dimensions = mRadixes.front().size();

    if (coordinate.size() != dimensions)
        throw cor::Exception("AddressResolver::Resolve() -- coordinate has %ld dimensions, radixes have %ld",
                             coordinate.size(), dimensions);

    // one row per dimension, one Chunk per resolved layer within each row
    ChunkPath r(dimensions);
    r.mRemainder.resize(dimensions);

    for (size_t d = 0; d < dimensions; d++) {
        r[d].resize(layer + 1);

        int64_t resolvedInteger = 0;
        int64_t resolvedFractional = 0;

        for (size_t i = 0; i <= layer; i++) {
            const BigNumber &mask = mRadixes[i][d];
            r[d][i] = extractChunk(coordinate[d], mask);

            resolvedInteger |= mask.integerPart();
            resolvedFractional |= mask.fractionalPart();
        }

        // whatever is left of the coordinate below the layers just resolved
        int64_t remainderInteger = coordinate[d].integerPart() & ~resolvedInteger;
        int64_t remainderFractional = coordinate[d].fractionalPart() & ~resolvedFractional;
        r.mRemainder[d] = (Chunk) (((uint64_t) remainderInteger) | ((uint64_t) remainderFractional));
    }

    return r;
}


std::string AddressResolver::print() const {
    std::string s;
    for (size_t i = 0; i < mRadixes.size(); i++) {
        s += mRadixes[i].printHex();
        if (i != mRadixes.size() - 1)
            s += "\n";
    }
    return s;
}
} // end namespace
