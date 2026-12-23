//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//

#include <cinttypes>
#include <limits>
#include <sstream>

#include <mcor/binary.h>
#include <mcor/hash_md5.h>
#include <mcor/mexception.h>
#include <mcor/strutil.h>

#include "address_resolver.h"

namespace {

// one past the highest legal value of BigNumber::fractionalPart()
const int64_t attosPerInteger = 1000000000000000000ll;

} // end anonymous namespace


namespace nabu {


AddressResolver::AddressResolver() : mDimensionality(0) {
    // mDimensionality == 0 means this resolver is unusable; every function
    // but print() checks for and rejects this state. There is nothing to
    // seed mPeriods with until a dimension is known.
}


AddressResolver::AddressResolver(size_t dimension) : mDimensionality(dimension), mPeriods(dimension) {
}


AddressResolver AddressResolver::singleDimension(const std::vector<unsigned int> &integerPeriods) {
    AddressResolver r(1);
    for (unsigned int period : integerPeriods)
        r.pushIntegerRadix(0, period);
    return r;
}


void AddressResolver::checkDimension() const {
    if (mDimensionality == 0)
        throw cor::Exception("AddressResolver -- unusable; construct with a dimension count first");
}


void AddressResolver::checkDimensionIndex(size_t dimension) const {
    if (dimension >= mDimensionality) {
        throw cor::Exception("AddressResolver -- dimension %ld is out of range (dimensionality is %ld)",
                             dimension, mDimensionality);
    }
}


void AddressResolver::checkPeriod(unsigned int period) const {
    if (period == 0)
        throw cor::Exception("AddressResolver -- period must be greater than zero");
}


// Fractional periods divide one whole second, so the product of a
// dimension's fractional periods is the number of leaves per second. It
// must divide the attoseconds in a second exactly, so that every leaf has
// the same whole number of attoseconds and none straddles two. A product
// that divides 10^18 has every prefix product dividing it too, so checking
// as each period is pushed rejects exactly the chains that would fail.
// The periods already in 'fractional' passed this check, so their product
// divides 10^18; dividing first, rather than multiplying by 'period',
// cannot overflow.
void AddressResolver::checkFractional(const std::vector<unsigned int> &fractional, unsigned int period) {
    int64_t prefix = 1;
    for (unsigned int f : fractional)
        prefix *= f;
    if ((attosPerInteger / prefix) % period != 0) {
        throw cor::Exception("AddressResolver -- fractional period %u after periods with product %" PRId64
                             " does not divide a second evenly", period, prefix);
    }
}


// The fractional chain divides one whole second, so the integer layer
// directly above it must be one second wide: a dimension with fractional
// periods must have an integer chain whose first (leaf-size) period is 1.
// Without it, a row would hold the fraction of the second but not which
// second it is, and moments in different seconds would share a row. This
// depends on both chains, which are pushed independently and in any
// order, so it is checked where the resolver is used rather than on push.
void AddressResolver::checkChains(size_t dimension) const {
    const DimensionPeriods &dp = mPeriods[dimension];
    if (dp.mFractional.empty())
        return;
    if (dp.mInteger.empty() || (dp.mInteger[0] != 1)) {
        throw cor::Exception("AddressResolver -- dimension %zu has fractional periods, so its first integer "
                             "period must be 1 (one whole second)", dimension);
    }
}


void AddressResolver::pushIntegerRadix(const std::vector<unsigned int> &periods) {
    checkDimension();

    if (periods.size() != mDimensionality) {
        throw cor::Exception("AddressResolver::pushIntegerRadix() -- %ld periods given, dimension is %ld",
                             periods.size(), mDimensionality);
    }

    for (size_t d = 0; d < mDimensionality; d++)
        checkPeriod(periods[d]);

    for (size_t d = 0; d < mDimensionality; d++)
        mPeriods[d].mInteger.push_back(periods[d]);
}


void AddressResolver::pushIntegerRadix(size_t dimension, unsigned int period) {
    checkDimension();
    checkDimensionIndex(dimension);
    checkPeriod(period);

    mPeriods[dimension].mInteger.push_back(period);
}


void AddressResolver::pushFractionalRadix(const std::vector<unsigned int> &periods) {
    checkDimension();

    if (periods.size() != mDimensionality) {
        throw cor::Exception("AddressResolver::pushFractionalRadix() -- %ld periods given, dimension is %ld",
                             periods.size(), mDimensionality);
    }

    for (size_t d = 0; d < mDimensionality; d++) {
        checkPeriod(periods[d]);
        checkFractional(mPeriods[d].mFractional, periods[d]);
    }

    for (size_t d = 0; d < mDimensionality; d++)
        mPeriods[d].mFractional.push_back(periods[d]);
}


void AddressResolver::pushFractionalRadix(size_t dimension, unsigned int period) {
    checkDimension();
    checkDimensionIndex(dimension);
    checkPeriod(period);
    checkFractional(mPeriods[dimension].mFractional, period);

    mPeriods[dimension].mFractional.push_back(period);
}


// mirrors UtcTimeScheme::getPath()'s per-dimension decomposition loop,
// generalized from cor::Time's secondPortion() to an arbitrary int64_t
// (either a coordinate's integerPart() or its fractionalPart()).
//
// 'value' can be negative -- any moment before this resolver's origin,
// which for the integer chain is a real, legitimate input (fractionalPart()
// is kept non-negative by BigNumber::normalize(), but integerPart() is not).
// C++'s '/' truncates toward zero rather than toward negative infinity, so
// a plain 'value / period' leaves a remainder with the same sign as a
// negative 'value' (in (-period, 0]) instead of the [0, period) every
// layer below the coarsest one needs to stay consistent; the explicit
// floor-style correction below (decrement chunk, add period back to the
// remainder) is what makes every value in a given bucket -- positive or
// negative -- resolve to the same chunk at every layer. Only the coarsest
// layer's chunk is ever actually negative after this; it is stored via the
// same twos-complement truncation to Chunk's 32 bits as everything else,
// which reconstructChain() below must undo by reinterpreting, not just
// widening.
void AddressResolver::resolveChain(int64_t value, const std::vector<unsigned int> &periods, std::vector<Chunk> &out) {
    out.assign(periods.size(), 0);
    if (periods.empty())
        return;

    int64_t period = 1;
    for (size_t i = 0; i < periods.size(); i++)
        period *= periods[i];

    for (int i = (int) periods.size() - 1; i >= 0; i--) {
        int64_t chunk = value / period;
        int64_t remainder = value - chunk * period;
        if (remainder < 0) {
            chunk -= 1;
            remainder += period;
        }
        value = remainder;
        period /= periods[i];
        out[i] = (Chunk) chunk;
    }
}


// the inverse of resolveChain(): mirrors UtcTimeScheme::getTime()'s
// reconstruction loop.
//
// Each Chunk is reinterpreted as a signed int32_t before widening to
// int64_t, not just zero-extended -- resolveChain() above may have stored
// a negative chunk (for any moment before this resolver's origin) via
// twos-complement truncation to Chunk's 32 bits, and a plain unsigned
// widen would recover a huge positive value instead of the small negative
// one intended. Every chunk below the coarsest layer is always in
// [0, periods[i]) by construction, far below 2^31, so reinterpreting it as
// signed first is a no-op for those and only matters for the one layer
// that can legitimately be negative.
void AddressResolver::reconstructChain(const std::vector<Chunk> &chunks, const std::vector<unsigned int> &periods,
                                       int64_t &first, int64_t &final) {
    int64_t period = 1;
    for (size_t i = 0; i < chunks.size(); i++)
        period *= periods[i];

    int64_t value = 0;
    for (int i = (int) chunks.size() - 1; i >= 0; i--) {
        value += (int64_t) (int32_t) chunks[i] * period;
        period /= periods[i];
    }

    first = value;
    final = value + (int64_t) periods[0] - 1;
}


// The fractional periods are fan-outs dividing one whole second, coarsest
// last: the second is split into periods.back() parts, each of those into
// the next-to-last period's parts, and so on down to periods[0], whose
// parts are the leaves. Each chunk therefore lies in [0, periods[i]). The
// leaf width, 10^18 / product attoseconds, is exact (see
// checkFractional()). fractionalPart() is never negative, so no floor
// correction is needed, unlike resolveChain().
void AddressResolver::resolveFractionalChain(int64_t value, const std::vector<unsigned int> &periods,
                                             std::vector<Chunk> &out) {
    out.assign(periods.size(), 0);
    if (periods.empty())
        return;

    int64_t product = 1;
    for (unsigned int p : periods)
        product *= p;

    int64_t leaf = value / (attosPerInteger / product);
    for (size_t i = 0; i < periods.size(); i++) {
        out[i] = (Chunk) (leaf % periods[i]);
        leaf /= periods[i];
    }
}


// the inverse of resolveFractionalChain(): the [first, final] attoseconds
// of the leaf that 'chunks' selects within its second
void AddressResolver::reconstructFractionalChain(const std::vector<Chunk> &chunks,
                                                 const std::vector<unsigned int> &periods,
                                                 int64_t &first, int64_t &final) {
    int64_t leaf = 0;
    int64_t scale = 1;
    for (size_t i = 0; i < chunks.size(); i++) {
        leaf += (int64_t) chunks[i] * scale;
        scale *= periods[i];
    }

    const int64_t width = attosPerInteger / scale;
    first = leaf * width;
    final = first + width - 1;
}


ChunkPath AddressResolver::resolve(const Coordinate &coordinate) const {
    checkDimension();

    if (coordinate.size() != mDimensionality) {
        throw cor::Exception("AddressResolver::resolve() -- coordinate has %ld dimensions, resolver has %ld",
                             coordinate.size(), mDimensionality);
    }

    // one row per dimension: that dimension's fractional-chain chunks
    // (finest first), followed by its integer-chain chunks (finest first)
    ChunkPath r(mDimensionality);

    for (size_t d = 0; d < mDimensionality; d++)
        r[d] = resolveDimension(d, coordinate[d]);

    return r;
}


ChunkRow AddressResolver::resolveRow(size_t dimension, const BigNumber &value) const {
    checkDimension();
    checkDimensionIndex(dimension);

    return resolveDimension(dimension, value);
}


// An infinite value's integerPart() would overflow a Chunk and alias a
// real, small chunk if divided like an ordinary value, so each infinity
// resolves instead to the row that sorts beyond every real value. The
// tree orders the root layer's keys as signed 32-bit values (see
// MetaDataMapImp's class comment), because moments before the origin have
// a negative root chunk; so negative infinity takes the most negative
// root key, with every finer chunk 0, and positive infinity the most
// positive, with every finer chunk at its period's last value. (Zero and
// ~0 served when no moment came before the origin, but zero is the origin
// itself, and ~0 is -1 as a signed key: reads and writes over all time
// started at the origin and missed everything before it.)
ChunkRow AddressResolver::resolveDimension(size_t dimension, const BigNumber &value) const {
    checkChains(dimension);

    const DimensionPeriods &dp = mPeriods[dimension];
    const size_t total = dp.mFractional.size() + dp.mInteger.size();

    if (value.isNegativeInfinite()) {
        ChunkRow r(total); // all zero
        if (total > 0)
            r[total - 1] = (Chunk) std::numeric_limits<int32_t>::min();
        return r;
    }
    if (value.isPositiveInfinite()) {
        ChunkRow r(total);
        for (size_t i = 0; i < total; i++)
            r[i] = lastChunk(dimension, i);
        return r;
    }

    std::vector<Chunk> fractional, integer;
    resolveFractionalChain(value.fractionalPart(), dp.mFractional, fractional);
    resolveChain(value.integerPart(), dp.mInteger, integer);

    ChunkRow r;
    r.reserve(total);
    r.insert(r.end(), fractional.begin(), fractional.end());
    r.insert(r.end(), integer.begin(), integer.end());
    return r;
}


size_t AddressResolver::layerCount(size_t dimension) const {
    checkDimension();
    checkDimensionIndex(dimension);

    return mPeriods[dimension].mFractional.size() + mPeriods[dimension].mInteger.size();
}


// The fractional periods are fan-outs, so a fractional layer's chunks lie
// in [0, its own period). An integer period is instead the size of its
// layer's buckets in units of the layer below, so an integer layer's
// chunks lie in [0, the next coarser period): {24, 60, 60} has 60 leaves of
// 24 seconds per 1440-second bucket, not 24. The root's chunk is
// unbounded, so its last chunk is the most positive signed key, which
// sorts after every real one (see resolveDimension()).
Chunk AddressResolver::lastChunk(size_t dimension, size_t layerIndex) const {
    checkDimension();
    checkDimensionIndex(dimension);

    const DimensionPeriods &dp = mPeriods[dimension];
    const size_t total = dp.mFractional.size() + dp.mInteger.size();
    if (layerIndex >= total) {
        throw cor::Exception("AddressResolver::lastChunk() -- layer %ld exceeds dimension %ld's %ld layers",
                             layerIndex, dimension, total);
    }

    if (layerIndex + 1 == total)
        return (Chunk) std::numeric_limits<int32_t>::max();
    if (layerIndex < dp.mFractional.size())
        return dp.mFractional[layerIndex] - 1;
    return dp.mInteger[layerIndex - dp.mFractional.size() + 1] - 1;
}


const std::vector<unsigned int>& AddressResolver::integerPeriods(size_t dimension) const {
    checkDimension();
    checkDimensionIndex(dimension);

    return mPeriods[dimension].mInteger;
}


// The bound is exclusive, matching ChunkRow::zeroOut(), its counterpart
// for forward iteration. A backward find() that moves to the previous node
// at some layer passes that layer + 1; filling through it, as this once
// did, overwrote the parent's chunk in the row, which a deeper retry then
// copied into the path it returned, naming a leaf that does not exist.
// And at the root, where layer + 1 is the layer count, this did nothing,
// so the previous root bucket was searched from the starting moment's own
// finer chunks rather than from its end.
void AddressResolver::setToLast(ChunkRow &row, size_t dimension, size_t layer) const {
    checkDimension();
    checkDimensionIndex(dimension);

    size_t total = layerCount(dimension);
    if ((layer > total) || (row.size() < layer)) {
        throw cor::Exception("AddressResolver::setToLast() -- layer %zu exceeds %zu layers or row of %zu",
                             layer, total, row.size());
    }

    for (size_t i = 0; i < layer; i++)
        row[i] = lastChunk(dimension, i);
}


cor::BigNumberRange AddressResolver::reconstruct(size_t dimension, const std::vector<Chunk> &row) const {
    checkDimension();
    checkDimensionIndex(dimension);
    checkChains(dimension);

    const DimensionPeriods &dp = mPeriods[dimension];

    if (row.size() != dp.mFractional.size() + dp.mInteger.size()) {
        throw cor::Exception(
            "AddressResolver::reconstruct() -- row has %ld chunks, dimension %ld has %ld fractional + %ld integer periods",
            row.size(), dimension, dp.mFractional.size(), dp.mInteger.size());
    }

    std::vector<Chunk> fractionalChunks(row.begin(), row.begin() + dp.mFractional.size());
    std::vector<Chunk> integerChunks(row.begin() + dp.mFractional.size(), row.end());

    int64_t fractionalFirst = 0;
    // with no fractional chain pushed, there is no finer subdivision below
    // the integer chain's leaf -- span the entire fractional range, exactly
    // as UtcTimeScheme::getTime() maximizes attosecond precision at the end
    // of a whole-second bucket
    int64_t fractionalFinal = attosPerInteger - 1;
    if (!dp.mFractional.empty())
        reconstructFractionalChain(fractionalChunks, dp.mFractional, fractionalFirst, fractionalFinal);

    int64_t integerFirst = 0, integerFinal = 0;
    if (!dp.mInteger.empty())
        reconstructChain(integerChunks, dp.mInteger, integerFirst, integerFinal);

    return cor::BigNumberRange(BigNumber(integerFirst, fractionalFirst), BigNumber(integerFinal, fractionalFinal));
}


// The column-hash and label-hash layers are sized independently, though
// both are fixed and happen to be the same for now. Each layer's width
// sets its fan-out (4 bits gives 16 buckets per layer), and depth x width
// bits of a name's hash select its leaf directory: 2 x 4 bits gives 256
// leaves per set. Names are hashed, so every bucket is used even when
// there are few names, and a leaf holds every name whose hash lands
// there. depth x width may not exceed the 64 bits resolveHashRow() reads.
size_t AddressResolver::columnHashDepth() {
    return 2;
}


size_t AddressResolver::columnHashBits() {
    return 4;
}


size_t AddressResolver::labelHashDepth() {
    return 2;
}


size_t AddressResolver::labelHashBits() {
    return 4;
}


size_t AddressResolver::labelHashLeafLayer() {
    return columnHashDepth() + 1;
}


size_t AddressResolver::globalRootLayer() {
    return labelHashLeafLayer() + labelHashDepth();
}


// The top bits of the 128-bit hash select the buckets, 'bits' per layer,
// coarsest (root's) first. A hash is not a physical quantity -- there is
// no sign, no decimal scaling, and no normalize() to worry about
// corrupting, so a direct bit shift of the raw bytes is fine here (unlike
// anywhere else in this class).
ChunkRow AddressResolver::resolveHashRow(const cor::HashValue &hash, size_t depth, size_t bits) {
    // DEFENSIVE
    if ((bits == 0) || (bits > 32) || (depth * bits > 64))
        throw cor::Exception("AddressResolver::resolveHashRow() -- %zu layers of %zu bits do not fit in 64",
                             depth, bits);

    uint64_t upper = cor::unpack64(hash.mValue);

    ChunkRow r(depth);
    uint64_t mask = (uint64_t(1) << bits) - 1;
    for (size_t i = 0; i < depth; i++) {
        unsigned int shift = 64 - (unsigned int) (bits * (i + 1));
        r[depth - 1 - i] = (Chunk) ((upper >> shift) & mask);
    }
    return r;
}


ChunkRow AddressResolver::resolveColumnRow(const ColumnName &columnName) {
    return resolveHashRow(cor::Hash::of(columnName.getLiteral()), columnHashDepth(), columnHashBits());
}


ChunkRow AddressResolver::resolveLabelRow(const std::string &labelName) {
    return resolveHashRow(cor::Hash::of(labelName), labelHashDepth(), labelHashBits());
}


void AddressResolver::toJson(Json::Value &v) const {
    v = Json::Value(Json::arrayValue);
    for (size_t d = 0; d < mDimensionality; d++) {
        Json::Value fractional(Json::arrayValue);
        for (size_t i = 0; i < mPeriods[d].mFractional.size(); i++)
            fractional[(int) i] = mPeriods[d].mFractional[i];

        Json::Value integer(Json::arrayValue);
        for (size_t i = 0; i < mPeriods[d].mInteger.size(); i++)
            integer[(int) i] = mPeriods[d].mInteger[i];

        Json::Value dv;
        dv["fractional"] = fractional;
        dv["integer"] = integer;
        v[(int) d] = dv;
    }
}


void AddressResolver::fromJson(const Json::Value &v) {
    if (!v.isArray())
        throw cor::Exception("AddressResolver::fromJson() -- JSON is not an array");

    mDimensionality = v.size();
    mPeriods.assign(mDimensionality, DimensionPeriods());

    for (size_t d = 0; d < mDimensionality; d++) {
        const Json::Value &dv = v[(int) d];
        const Json::Value &fractional = dv["fractional"];
        const Json::Value &integer = dv["integer"];

        mPeriods[d].mFractional.clear();
        for (size_t i = 0; i < fractional.size(); i++) {
            unsigned int period = fractional[(int) i].asUInt();
            checkPeriod(period);
            checkFractional(mPeriods[d].mFractional, period);
            mPeriods[d].mFractional.push_back(period);
        }

        mPeriods[d].mInteger.resize(integer.size());
        for (size_t i = 0; i < integer.size(); i++)
            mPeriods[d].mInteger[i] = integer[(int) i].asUInt();

        checkChains(d);
    }
}


std::string AddressResolver::print() const {
    std::string s;
    bool first = true;

    for (size_t d = 0; d < mDimensionality; d++) {
        std::ostringstream oss;
        oss << "dimension " << d << ": fractional [";
        for (size_t i = 0; i < mPeriods[d].mFractional.size(); i++)
            oss << (i == 0 ? "" : ", ") << mPeriods[d].mFractional[i];
        oss << "], integer [";
        for (size_t i = 0; i < mPeriods[d].mInteger.size(); i++)
            oss << (i == 0 ? "" : ", ") << mPeriods[d].mInteger[i];
        oss << "]";

        if (!first)
            s += "\n";
        s += oss.str();
        first = false;
    }

    return s;
}


} // end namespace
