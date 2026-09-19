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

#include "chunk_path.h"
#include "column.h"

namespace nabu
{

/* Layers:
 *
 * Layer 0 is the root, which is the first of two layers that hold the
 * column name hash
 *
 * Layer 2 is the first layer of the physical address.
 *
 */

/** class Coordinate : a multi-dimensional number describing physical space
 *  (time, lat/lon, etc.)
 *
 */
struct Coordinate : public std::vector<BigNumber>
{
    Coordinate() {};
    Coordinate(const BigNumber& bt);
    Coordinate(const BigNumber& bt1, const BigNumber& bt2);
    Coordinate(size_t size);

    // return if all dimensions are zero
    bool isOrigin() const;

    std::string print() const;
    std::string printHex() const;
};


/** class PhysicalAddress : address in physical terms
 *
 */
struct PhysicalAddress
{
    PhysicalAddress();
    PhysicalAddress(const ColumnId& column, const Coordinate& coordinate);

    ColumnId mColumn;
    Coordinate mCoordinate;

    Coordinate mColumnHash;

    std::string print() const;
};


/** class AddressResolver
 *
 */
class AddressResolver
{
public:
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

    private:
        uint64_t mUpper;
        uint64_t mLower;
        unsigned int mShift;
    };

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

    // translate a coordinate into an address of the data (a ChunkPath),
    // resolving all pushed radix layers
    ChunkPath resolve(const Coordinate& coordinate);

    // resolves physicalAddress.mColumnHash and
    // physicalAddress.mCoordinate, returned as {columnHash, coordinate}
    std::pair<ChunkPath, ChunkPath> resolve(const PhysicalAddress& physicalAddress);

    std::string print() const;

private:
    // throws if this resolver was default-constructed (mDimension == 0)
    void checkDimension() const;

    // return a mask of all bits above the highest bit of the last pushed radix
    // i.e., if 0x000000003FFFFFFF was the last pushRadix, then this returns
    //          0xFFFFFFFF80000000
    std::vector<Radix> computeUpperBits() const;

    size_t mDimensionality;

    // total bits claimed so far by pushRadix(), per dimension, out of the
    // 128 bits an Radix can hold; mBitsClaimed[d] is the position the
    // next pushRadix() will build dimension d's mask from. Sized to
    // mDimension by the dimensioned constructor.
    std::vector<unsigned int> mBitsClaimed;

    // this contains all of the pushed radixes, plus an automatically computed
    // one from computeUpperBits as the final value; one Radix per
    // dimension, per radix layer
    std::vector<std::vector<Radix>> mRadixes;
};

}
