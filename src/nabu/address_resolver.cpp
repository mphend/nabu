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

#include <cinttypes>

#include <mcor/binary.h>
#include <mcor/mexception.h>
#include <mcor/strutil.h>

#include "address_resolver.h"


// this directly controls the number of tables used to hold column hashes
// e.g., 4 bits yields 16 tables of columns
// If a column table is OK up to around 100 columns, this means such a
// database can hold 1600 columns
// Don't know "how big is OK" yet and this number can be adjusted on a
// per-database number. Since columns are hashed, the number space is
// fully used, and if you allow 128 tables, you will have 128 tables,
// even if you only have, say, 150 columns.
const unsigned char numberOfColumnTableBits = 4;

using nabu::AddressResolver;

namespace {

// position of the lowest set bit in 'field', or 64 if 'field' is entirely 0
unsigned int lowestSetBitPosition(uint64_t field) {
    if (field == 0)
        return 64;

    unsigned int pos = 0;
    uint64_t bit = 1;
    while (!(field & bit)) {
        bit <<= 1;
        pos++;
    }

    return pos;
}


// mask of every bit more significant than the highest set bit in 'field'
// (within the same 64-bit width); if 'field' has no bits set, every bit
// is considered "more significant" and the mask is all ones
uint64_t bitsAboveHighestSetBit(uint64_t field) {
    uint64_t mask = 0;
    uint64_t bit = 0x8000000000000000ull;

    for (size_t i = 0; i < 64; i++) {
        if (field & bit)
            break;
        mask |= bit;
        bit >>= 1;
    }

    return mask;
}


// per-field mask of every bit more significant than the highest bit set in
// (upperField:lowerField), treated as a single 128-bit value with upperField
// as the high 64 bits
void bitsAboveHighest(uint64_t upperField, uint64_t lowerField,
                      uint64_t &aboveUpper, uint64_t &aboveLower) {
    if (upperField != 0) {
        // the highest set bit is in the upper field, so nothing in the
        // lower field can be "above" it
        aboveUpper = bitsAboveHighestSetBit(upperField);
        aboveLower = 0;
    } else {
        // the highest set bit (if any) is in the lower field, so the whole
        // upper field is "above" it -- and if lowerField is also 0, this
        // correctly makes every bit "above"
        aboveUpper = ~0ull;
        aboveLower = bitsAboveHighestSetBit(lowerField);
    }
}


// mask with bits [lo, hi) set, within a single 64-bit field; 0 <= lo <= hi <= 64
uint64_t rangeMask64(unsigned int lo, unsigned int hi) {
    if (lo >= hi)
        return 0;

    uint64_t hiMask = (hi >= 64) ? ~0ull : ((1ull << hi) - 1);
    uint64_t loMask = (lo == 0) ? 0ull : ((1ull << lo) - 1);
    return hiMask & ~loMask;
}


// per-field mask of global bits [start, start + width) of the 128-bit space
// (upper field = bits 64-127, lower field = bits 0-63)
void buildFieldMasks(unsigned int start, unsigned int width, uint64_t &upperMask, uint64_t &lowerMask) {
    unsigned int end = start + width;

    // lower field covers global bits [0, 64)
    unsigned int lowerLo = (start < 64) ? start : 64;
    unsigned int lowerHi = (end < 64) ? end : 64;
    lowerMask = rangeMask64(lowerLo, lowerHi);

    // upper field covers global bits [64, 128), i.e. local bits [0, 64)
    unsigned int upperLo = (start > 64) ? start - 64 : 0;
    unsigned int upperHi = (end > 64) ? end - 64 : 0;
    upperMask = rangeMask64(upperLo, upperHi);
}


// the one-dimensional resolver used to resolve a PhysicalAddress's column
// hash: a fixed 4-bit radix, then a second radix covering the remaining 124
// bits. Independent of (and not affected by) any AddressResolver a caller
// constructs for mCoordinate.
AddressResolver &columnHashResolver() {
    static AddressResolver resolver = [] {
        AddressResolver r(1);
        r.pushRadix({128 - numberOfColumnTableBits});
        r.pushRadix({numberOfColumnTableBits});
        return r;
    }();

    return resolver;
}

} // end anonymous namespace


namespace nabu {



AddressResolver::Radix::Radix(uint64_t upper, uint64_t lower) : mUpper(upper), mLower(lower),
    mShift(0) {
    // the lowest set bit overall is always in the lower field, if it has any
    // bits set at all, since lower() covers strictly less-significant bits
    // than upper()
    if (mLower != 0)
        mShift = lowestSetBitPosition(mLower);
    else if (mUpper != 0)
        mShift = lowestSetBitPosition(mUpper);
    // else: mask is entirely zero; mShift is unused, and 0 is a safe value
}

// formats a single Radix as two space-separated 16-digit hex fields,
// matching BigNumber::printFractionalHex()'s layout
std::string AddressResolver::Radix::printHex() const {
    char buffer[120];
    size_t n = snprintf(buffer, sizeof(buffer), "0x%016" PRIx64, upper());
    snprintf(buffer + n, sizeof(buffer) - n, " 0x%016" PRIx64, lower());
    return buffer;
}

// extracts the bits of 'value' selected by 'layer', shifted down so they
// start at bit 0. Assumes layer's bits live entirely within one of upper()/
// lower() -- true of any layer generated by AddressResolver::pushRadix().
nabu::Chunk AddressResolver::extractField(const BigNumber &value, const Radix &layer) {
    uint64_t upperPart = ((uint64_t) value.integerPart() & layer.upper()) >> layer.shift();
    uint64_t lowerPart = ((uint64_t) value.fractionalPart() & layer.lower()) >> layer.shift();

    return (nabu::Chunk) (upperPart | lowerPart);
}


AddressResolver::AddressResolver() : mDimensionality(0) {
    // mDimension == 0 means this resolver is unusable; every function but
    // print() checks for and rejects this state. There is nothing to seed
    // mRadixes with until a dimension is known.
}


AddressResolver::AddressResolver(size_t dimension) : mDimensionality(dimension), mBitsClaimed(dimension, 0),
    mRadixes(dimension) {
    // each dimension starts with just the automatic top hierarchy layer --
    // all bits more significant than any bit claimed so far. With nothing
    // pushed yet, that is every bit.
    for (size_t d = 0; d < mDimensionality; d++)
        mRadixes[d].push_back(computeUpperBits(d));
}


void AddressResolver::checkDimension() const {
    if (mDimensionality == 0)
        throw cor::Exception("AddressResolver -- unusable; construct with a dimension count first");
}


void AddressResolver::checkDimensionIndex(size_t dimension) const {
    if (dimension >= mDimensionality) {
        throw cor::Exception("AddressResolver::PushRadix() -- dimension %ld is out of range (dimensionality is %ld)",
                             dimension, mDimensionality);
    }
}


void AddressResolver::checkWidth(size_t dimension, unsigned char width) const {
    if (width == 0) {
        throw cor::Exception("AddressResolver::PushRadix() -- width must be greater than zero (dimension %ld)",
                             dimension);
    }

    // guard against overflow: only 128 bits (per dimension) are available
    if (mBitsClaimed[dimension] + width > 128) {
        throw cor::Exception(
            "AddressResolver::PushRadix() -- width %d overflows dimension %ld's number space (%d of 128 bits already claimed)",
            (int) width, dimension, (int) mBitsClaimed[dimension]);
    }
}


void AddressResolver::commitRadix(size_t dimension, unsigned char width) {
    // generate a mask covering the next 'width' bits of 'dimension',
    // directly above whatever has already been claimed there -- contiguous
    // and non-overlapping by construction
    uint64_t upperMask, lowerMask;
    buildFieldMasks(mBitsClaimed[dimension], width, upperMask, lowerMask);

    mBitsClaimed[dimension] += width;

    // commit: drop the old automatic top layer, record the new radix, then
    // recompute the top layer and move it back to the end
    mRadixes[dimension].pop_back();
    mRadixes[dimension].push_back(Radix(upperMask, lowerMask));

    Radix upperBits = computeUpperBits(dimension);

    // if this dimension's entire number space is now consumed by pushed
    // radixes, do not add a top layer that is useless.
    if (!upperBits.isOrigin())
        mRadixes[dimension].push_back(upperBits);
}


void AddressResolver::pushRadix(const std::vector<unsigned char> &bitWidths) {
    checkDimension();

    if (bitWidths.size() != mDimensionality) {
        throw cor::Exception("AddressResolver::PushRadix() -- %ld widths given, dimension is %ld",
                             bitWidths.size(), mDimensionality);
    }

    // validate every dimension before mutating any state
    for (size_t d = 0; d < mDimensionality; d++)
        checkWidth(d, bitWidths[d]);

    for (size_t d = 0; d < mDimensionality; d++)
        commitRadix(d, bitWidths[d]);
}


void AddressResolver::pushRadix(size_t dimension, unsigned char width) {
    checkDimension();
    checkDimensionIndex(dimension);
    checkWidth(dimension, width);

    commitRadix(dimension, width);
}


AddressResolver::Radix AddressResolver::computeUpperBits(size_t dimension) const {
    // mRadixes[dimension] is empty only when this is being computed for the
    // very first time (from the dimensioned constructor), before anything
    // has been pushed to it -- the "last claimed" mask then correctly stays
    // all-zero. Otherwise, since a radix must be contiguous with the union
    // of everything already claimed, the back() of the vector holds that
    // union's highest-value bits.
    const std::vector<Radix> &layers = mRadixes[dimension];
    uint64_t upper = layers.empty() ? 0 : layers.back().upper();
    uint64_t lower = layers.empty() ? 0 : layers.back().lower();

    uint64_t aboveUpper, aboveLower;
    bitsAboveHighest(upper, lower, aboveUpper, aboveLower);
    return Radix(aboveUpper, aboveLower);
}


ChunkPath AddressResolver::resolve(const Coordinate &coordinate) {
    checkDimension();

    if (coordinate.size() != mDimensionality)
        throw cor::Exception("AddressResolver::Resolve() -- coordinate has %ld dimensions, radixes have %ld",
                             coordinate.size(), mDimensionality);

    // one row per dimension; each row holds a Chunk for every radix pushed
    // to that dimension after the first (the least-significant-bit one,
    // which is skipped), plus a final Chunk for its top hierarchy layer.
    // A dimension with nothing explicitly pushed has only that top layer,
    // which is skipped too, leaving an empty row.
    // TODO: mRemainder is not computed yet
    ChunkPath r(mDimensionality);

    for (size_t d = 0; d < mDimensionality; d++) {
        const std::vector<Radix> &layers = mRadixes[d];

        r[d].resize(layers.size() - 1);

        for (size_t i = 1; i < layers.size(); i++)
            r[d][i - 1] = extractField(coordinate[d], layers[i]);
    }

    return r;
}


std::pair<ChunkPath, ChunkPath> AddressResolver::resolve(const PhysicalAddress &physicalAddress) {
    return std::make_pair(columnHashResolver().resolve(physicalAddress.mColumnHash),
                          resolve(physicalAddress.mCoordinate));
}


std::string AddressResolver::print() const {
    std::string s;
    bool first = true;

    for (size_t d = 0; d < mDimensionality; d++) {
        for (size_t i = 0; i < mRadixes[d].size(); i++) {
            if (!first)
                s += "\n";
            s += mRadixes[d][i].printHex();
            first = false;
        }
    }

    return s;
}
} // end namespace
