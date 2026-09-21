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
#pragma once

#include <cstdint>
#include <string>
#include <utility>
#include <vector>

#include <mcor/big_number.h>

#include "address.h"
#include "chunk_path.h"
#include "column.h"

namespace nabu
{


/** class AddressResolver
 *
 */
class AddressResolver
{
public:
    AddressResolver();

    // dimension is physical dimensionality
    AddressResolver(size_t dimension);

    // claims the next contiguous (and directly above) bitWidth[d] bits of
    // dimension d, for each dimension, as a new radix layer
    //
    // The first layer pushed is the size of the leaf (data file); remaining
    // layers describe the hierarchy above it. All unclaimed bits above the
    // top bit pushed form an automatic top hierarchy layer; there is no way
    // to limit the number space deliberately.
    //
    // bitWidths must have exactly mDimension entries; every check (zero width, overflow)
    // is made per-dimension, so dimensions may advance at different rates.
    void pushRadix(const std::vector<unsigned char>& bitWidths);

    // claims the next contiguous (and directly above) width bits of just
    // 'dimension', leaving every other dimension untouched. A dimension
    // that never has pushRadix() called for it has zero explicit radixes --
    // the automatic top hierarchy layer alone still covers its full number
    // space.
    void pushRadix(size_t dimension, unsigned char width);

    // translate a coordinate into an address of the data (a ChunkPath),
    // resolving all pushed radix layers
    ChunkPath resolve(const Coordinate& coordinate);

    // resolves physicalAddress.mColumnHash and
    // physicalAddress.mCoordinate, returned as {columnHash, coordinate}
    std::pair<ChunkPath, ChunkPath> resolve(const PhysicalAddress& physicalAddress);

    std::string print() const;

private:

    // one radix layer's bitmask, for a single dimension, across the 128-bit
    // number space: an upper 64 bits, a lower 64 bits, and the bit position
    // of the mask's lowest set bit, precomputed so extraction never has to
    // scan for it. This is bit-twiddling machinery, not a numeric value --
    // BigNumber is deliberately not used here, so it can stay strictly
    // numerically correct. Used only by AddressResolver.
    class Radix
    {
    public:
        Radix() : mUpper(0), mLower(0), mShift(0) {}
        Radix(uint64_t upper, uint64_t lower);

        uint64_t upper() const { return mUpper; }
        uint64_t lower() const { return mLower; }
        // right-shift amount that moves this mask's bits down to bit 0,
        // within whichever of upper()/lower() they live in
        unsigned int shift() const { return mShift; }

        // true if neither upper() nor lower() have any bits set
        bool isOrigin() const { return mUpper == 0 && mLower == 0; }

        std::string printHex() const;

    private:
        uint64_t mUpper;
        uint64_t mLower;
        unsigned int mShift;
    };

    // extracts the bits of 'value' selected by 'layer', shifted down so they
    // start at bit 0
    nabu::Chunk extractField(const BigNumber &value, const Radix &layer);

    // throws if this resolver was default-constructed (mDimension == 0)
    void checkDimension() const;

    // throws if dimension is not a valid index (< mDimensionality)
    void checkDimensionIndex(size_t dimension) const;

    // validates width for dimension (zero width, overflow); throws without
    // touching any state
    void checkWidth(size_t dimension, unsigned char width) const;

    // claims width bits of dimension, directly above whatever has already
    // been claimed there, and recomputes that dimension's automatic top
    // hierarchy layer. Assumes width has already been validated.
    void commitRadix(size_t dimension, unsigned char width);

    // return a mask of all bits above the highest bit of the last radix
    // pushed to 'dimension' (or covering its entire number space, if
    // nothing has been pushed to it yet)
    Radix computeUpperBits(size_t dimension) const;

    size_t mDimensionality;

    // total bits claimed so far by pushRadix(), per dimension, out of the
    // 128 bits a Radix can hold; mBitsClaimed[d] is the position the next
    // pushRadix() will build dimension d's mask from. Sized to
    // mDimensionality by the dimensioned constructor.
    std::vector<unsigned int> mBitsClaimed;

    // mRadixes[d] holds dimension d's pushed radixes, in the order pushed,
    // plus an automatically computed one from computeUpperBits() as the
    // final value (omitted once dimension d's number space is fully
    // claimed). Dimensions need not have the same number of entries --
    // a dimension with none explicitly pushed has just the automatic entry.
    std::vector<std::vector<Radix>> mRadixes;
};

}
