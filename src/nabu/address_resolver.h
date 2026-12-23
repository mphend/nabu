//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//

#pragma once

#include <cstdint>
#include <string>
#include <utility>
#include <vector>

#include <mcor/big_number.h>
#include <mcor/big_number_range.h>
#include <mcor/hash_md5.h>

#include "address.h"
#include "chunk_path.h"
#include "column_name.h"

namespace nabu
{


/** class AddressResolver
 *
 *  Resolves a Coordinate (one BigNumber per physical dimension, e.g. time,
 *  latitude/longitude, etc.) into a ChunkPath: an address into the
 *  hierarchical, directory-like storage layout, one row per dimension.
 *
 *  Each dimension decomposes into two chains of mixed-radix buckets: an
 *  integer chain of whole units (seconds, for time) and above, and a
 *  fractional chain that subdivides one whole unit. A period does not
 *  straddle the integer/fractional boundary.
 *
 *  A column's hash is resolved separately, by resolveColumn(), using a
 *  fixed, unrelated bit-based split of the column's hash bytes -- a hash
 *  is not a physical quantity, and (unlike this class's normal resolution)
 *  is fine to treat as a raw bit pattern.
 */
class AddressResolver
{
public:
    AddressResolver();

    // dimension is physical dimensionality
    AddressResolver(size_t dimension);

    // a one-dimensional resolver with 'periods' pushed to its integer
    // chain, in order (finest first) -- a convenience for the common case
    // of a single physical quantity with no fractional-chain subdivision
    static AddressResolver singleDimension(const std::vector<unsigned int>& integerPeriods);

    // claims the next decimal period of dimension d's integer part as a new
    // radix layer, directly above whatever has already been claimed there.
    // The first layer pushed (per chain, per dimension) is the size of the
    // leaf (data file); remaining layers describe the hierarchy above it.
    // There is no automatic top layer -- the periods pushed are the entire
    // definition of the hierarchy, exactly as with UtcTimeScheme.
    void pushIntegerRadix(const std::vector<unsigned int>& periods);
    void pushIntegerRadix(size_t dimension, unsigned int period);

    // claims the next fractional layer, finest (leaf) first. Fractional
    // periods are fan-outs: one whole unit divides into the last-pushed
    // period's parts, each of those into the parts of the period pushed
    // before it, and so on down to the leaves. The product of a
    // dimension's fractional periods must divide 10^18 (attoseconds per
    // unit), and a dimension with fractional periods must have an integer
    // chain whose first period is 1.
    void pushFractionalRadix(const std::vector<unsigned int>& periods);
    void pushFractionalRadix(size_t dimension, unsigned int period);

    // translate a coordinate into an address of the data (a ChunkPath),
    // resolving all pushed radix layers. Each dimension's row holds its
    // fractional-chain chunks (finest first) followed by its integer-chain
    // chunks (finest first) -- i.e. finest-to-coarsest overall.
    ChunkPath resolve(const Coordinate& coordinate) const;

    // resolve() for a single dimension, returned directly as a ChunkRow
    // rather than wrapped in a one-row ChunkPath -- a convenience for
    // callers (e.g. MetaDataTable) that only ever work with one dimension
    ChunkRow resolveRow(size_t dimension, const BigNumber& value) const;

    // total number of layers (fractional-chain + integer-chain periods
    // pushed) for a dimension -- the length resolveRow()/reconstruct()
    // expect for that dimension's row
    size_t layerCount(size_t dimension) const;

    // the largest chunk layerIndex can hold (0 = finest -- a ChunkRow
    // index, as produced by resolveRow()/resolve())
    Chunk lastChunk(size_t dimension, size_t layerIndex) const;

    // the periods pushed to dimension's integer chain, in the order pushed
    // (finest first)
    const std::vector<unsigned int>& integerPeriods(size_t dimension) const;

    // set every layer of row below 'layer' to its last chunk
    void setToLast(ChunkRow& row, size_t dimension, size_t layer) const;

    // the inverse of resolve(): the BigNumberRange spanned by dimension d's
    // row of a ChunkPath (as produced by resolve()) -- the full range of
    // values that would resolve to that same row.
    cor::BigNumberRange reconstruct(size_t dimension, const std::vector<Chunk>& row) const;

    // number of Chunk-keyed layers in the column-hash layers
    // (root, and however many layers sit below it before the .clm leaf)
    static size_t columnHashDepth();

    // bits of a column name's hash that key each column-hash layer
    static size_t columnHashBits();

    // number of Chunk-keyed layers in the label-hash layers -- the
    // database-wide set one level above columnHashDepth(), whose
    // leaf holds each label's own current head Version keyed by the full
    // hash of its name
    static size_t labelHashDepth();

    // bits of a label name's hash that key each label-hash layer
    static size_t labelHashBits();

    // layer of the label-hash layers' hash-keyed leaf. Deliberately one
    // layer above columnHashDepth() (rather than reusing it) so that a
    // per-label root (empty column, layer == columnHashDepth()) and a
    // label-hash leaf (also empty column) are never confused by layer
    // alone -- isLabelHashLeaf()/isColumnHashLeaf() rely on this gap.
    static size_t labelHashLeafLayer();

    // layer of the single global root: the top of the label-hash layers
    static size_t globalRootLayer();

    // resolves a column's name into the row of Chunks that select its
    // column-hash bucket, one entry per layer (finest/nearest-the-
    // directory-leaf first, root's chunk last) -- mirroring resolveRow()'s
    // finest-first convention. Independent of any dimension/period
    // configuration on this AddressResolver (a hash is not a physical
    // quantity); splits the hash of the column's name (cor::Hash::of())
    // into columnHashDepth() layers of columnHashBits() bits.
    // Collisions -- distinct columns resolving to the same row -- are
    // expected and are disambiguated by the directory leaf, which is keyed
    // by the full hash.
    static ChunkRow resolveColumnRow(const ColumnName& columnName);

    // same idea as resolveColumnRow(), one level up: resolves a label's
    // name into the row of Chunks that select its label-hash-layer bucket.
    // Collisions are disambiguated the same way, by the label-hash leaf,
    // which is keyed by the full hash of the name.
    static ChunkRow resolveLabelRow(const std::string& labelName);

    std::string print() const;

    void toJson(Json::Value& v) const;
    void fromJson(const Json::Value& v);

private:

    // throws if this resolver was default-constructed (mDimensionality == 0)
    void checkDimension() const;

    // throws if dimension is not a valid index (< mDimensionality)
    void checkDimensionIndex(size_t dimension) const;

    // throws if period is zero
    void checkPeriod(unsigned int period) const;

    // throws if pushing period onto 'fractional' would leave a product of
    // fractional periods that does not divide one unit evenly
    static void checkFractional(const std::vector<unsigned int>& fractional, unsigned int period);

    // throws if dimension's fractional and integer chains do not fit
    // together
    void checkChains(size_t dimension) const;

    // one dimension's independent integer-part and fractional-part period
    // chains, finest (leaf) first in each
    struct DimensionPeriods
    {
        std::vector<unsigned int> mInteger;
        std::vector<unsigned int> mFractional;
    };

    // resolves a dimension's integer chain against its integerPart()
    static void resolveChain(int64_t value, const std::vector<unsigned int>& periods, std::vector<Chunk>& out);

    // resolves one dimension's value into its row, special-casing +/-
    // infinity (mirroring UtcTimeScheme's origin()/termination()): dividing
    // a +/-infinity sentinel's astronomically large integerPart() the same
    // way as an ordinary value would produce a chunk that overflows Chunk
    // (uint32_t) and silently aliases with a real, small, valid chunk
    ChunkRow resolveDimension(size_t dimension, const BigNumber& value) const;

    // the inverse of resolveChain(): the [first, final] span of 'value'
    // implied by 'chunks' resolved against 'periods', where 'chunks' holds
    // one entry per period after the first (mirroring resolveChain()'s
    // skip of the leaf period)
    static void reconstructChain(const std::vector<Chunk>& chunks, const std::vector<unsigned int>& periods,
                                 int64_t& first, int64_t& final);

    // resolves a dimension's fractional chain against its fractionalPart()
    static void resolveFractionalChain(int64_t value, const std::vector<unsigned int>& periods,
                                       std::vector<Chunk>& out);

    // the inverse of resolveFractionalChain(): the [first, final]
    // attoseconds of the leaf that 'chunks' selects
    static void reconstructFractionalChain(const std::vector<Chunk>& chunks, const std::vector<unsigned int>& periods,
                                           int64_t& first, int64_t& final);

    // shared core of resolveColumnRow()/resolveLabelRow(): splits a raw
    // hash's upper bits into 'depth' Chunk-keyed layers of 'bits' bits
    // each, finest first
    static ChunkRow resolveHashRow(const cor::HashValue& hash, size_t depth, size_t bits);

    size_t mDimensionality;

    // mPeriods[d] holds dimension d's pushed integer- and fractional-chain
    // periods, in the order pushed. Sized to mDimensionality by the
    // dimensioned constructor.
    std::vector<DimensionPeriods> mPeriods;
};

}
