//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//
#include <ostream>
#include <set>

#include "mexception.h"
#include "big_number_range.h"

namespace cor {

namespace {

// BigNumber::maxNegative() / maxPositive() are used as -infinity / +infinity
// sentinels.  normalize() mangles their integer part (it overflows), so they
// are reliable only under equality, not under BigNumber's ordering operators.
// These helpers restore a total order in which maxNegative < everything <
// maxPositive, and fall back to the plain operators for ordinary values.

bool bnEqual(const BigNumber &a, const BigNumber &b) {
    if (a.isMaxPositive() || b.isMaxPositive())
        return a.isMaxPositive() && b.isMaxPositive();
    if (a.isMaxNegative() || b.isMaxNegative())
        return a.isMaxNegative() && b.isMaxNegative();
    return a == b;
}


bool bnLess(const BigNumber &a, const BigNumber &b) {
    if (a.isMaxPositive())
        return false;                       // +inf < x : never
    if (b.isMaxNegative())
        return false;                       // x < -inf : never
    if (a.isMaxNegative())
        return !b.isMaxNegative();           // -inf < x  unless x is -inf
    if (b.isMaxPositive())
        return !a.isMaxPositive();           // x < +inf  unless x is +inf
    return a < b;
}


bool bnLessEqual(const BigNumber &a, const BigNumber &b) {
    return bnLess(a, b) || bnEqual(a, b);
}


bool bnGreater(const BigNumber &a, const BigNumber &b) {
    return bnLess(b, a);
}


bool bnGreaterEqual(const BigNumber &a, const BigNumber &b) {
    return bnLessEqual(b, a);
}

}


BigNumberRange::BigNumberRange() {
    // mFirst/mFinal (BigNumber) default to invalid on their own; valid()
    // is derived from them, so there is nothing else to do here
}


BigNumberRange::BigNumberRange(const BigNumber &first,
    const BigNumber &final) :
    mFirst(first),
    mFinal(final) {
}

// 'other' may actually be a more-derived object (e.g. a TimeRange) bound
// through this base reference, so these go through the virtual
// first()/final() accessors rather than copying this class's own (in that
// case unused) mFirst/mFinal member-wise: a plain compiler-generated copy
// would silently miss the derived class's own storage. No separate
// validity to propagate -- valid() is derived from mFirst/mFinal, and
// BigNumber's own copy preserves each endpoint's validity on its own.
BigNumberRange::BigNumberRange(const BigNumberRange &other) :
    mFirst(other.first()),
    mFinal(other.final()) {
}


BigNumberRange &BigNumberRange::operator=(const BigNumberRange &other) {
    if (this == &other)
        return *this;

    mFirst = other.first();
    mFinal = other.final();
    return *this;
}


BigNumberRange BigNumberRange::infinity() {
    return BigNumberRange(BigNumber::maxNegative(), BigNumber::maxPositive());
}


BigNumberRange::~BigNumberRange() {
}


const BigNumber &BigNumberRange::first() const {
    return mFirst;
}


BigNumber& BigNumberRange::first() {
    return mFirst;
}


const BigNumber &BigNumberRange::final() const {
    return mFinal;
}


BigNumber &BigNumberRange::final() {
    return mFinal;
}


BigNumber BigNumberRange::length() const {
    if (!valid())
        throw cor::Exception("BigNumberRange::length() -- invalid range");
    if (isInfinite())
        throw cor::Exception("BigNumberRange::length() -- infinite range");
    return final() - first();
}


bool BigNumberRange::isDegenerate() const {
    if (!valid())
        throw cor::Exception("BigNumberRange::isDegenerate() -- invalid range");
    if (isInfinite())
        return false;
    return bnEqual(first(), final());
}


bool BigNumberRange::isInfinite() const {
    if (!valid())
        throw cor::Exception("BigNumberRange::isInfinite() -- invalid range");
    return first().isMaxNegative() || first().isMaxPositive() ||
           final().isMaxNegative() || final().isMaxPositive();
}


bool BigNumberRange::goesToPositiveInfinity() const {
    if (!valid())
        throw cor::Exception("BigNumberRange::goesToPositiveInfinity() -- invalid range");
    return final().isMaxPositive();
}


bool BigNumberRange::goesToNegativeInfinity() const {
    if (!valid())
        throw cor::Exception("BigNumberRange::goesToNegativeInfinity() -- invalid range");
    return first().isMaxNegative();
}


bool BigNumberRange::in(const BigNumber &v) const {
    return bnGreaterEqual(v, first()) && bnLessEqual(v, final());
}


bool BigNumberRange::within(const BigNumberRange &other) const {
    return intersection(other) == *this;
}


bool BigNumberRange::intersects(const BigNumberRange &other) const {
    return (bool) intersection(other);
}


BigNumberRange BigNumberRange::intersection(const BigNumberRange &other) const {
    if (!valid() || !other.valid())
        return BigNumberRange(); // invalid

    // use latest first and earliest final
    BigNumber f = first();
    if (bnGreater(other.first(), f))
        f = other.first();

    BigNumber e = final();
    if (bnLess(other.final(), e))
        e = other.final();

    if (bnGreaterEqual(e, f))
        return BigNumberRange(f, e);
    return BigNumberRange();
}


BigNumberRange BigNumberRange::unionOf(const BigNumberRange &other) const {
    if (!intersects(other))
        return BigNumberRange();

    return superUnion(other);
}


BigNumberRange BigNumberRange::superUnion(const BigNumberRange &other) const {
    // superUnion of any range with an invalid range returns the valid one.
    // Build a fresh range through the virtual accessors -- a bare `return
    // *this` would slice-copy this base subobject's storage, not the
    // most-derived endpoints (e.g. TimeRange keeps its own Time members).
    if (!valid() && other.valid())
        return BigNumberRange(other.first(), other.final());
    if (valid() && !other.valid())
        return BigNumberRange(first(), final());

    // if neither is valid, return invalid
    if (!valid() && !other.valid())
        return BigNumberRange();

    // use earliest first and latest final
    BigNumber f = first();
    if (bnLess(other.first(), f))
        f = other.first();

    BigNumber e = final();
    if (bnGreater(other.final(), e))
        e = other.final();

    return BigNumberRange(f, e);
}


bool BigNumberRange::follows(const BigNumberRange &other) const {
    if (!valid() || !other.valid())
        throw cor::Exception("BigNumberRange::follows() -- invalid range");
    return bnEqual(first(), other.final());
}


bool BigNumberRange::precedes(const BigNumberRange &other) const {
    if (!valid() || !other.valid())
        throw cor::Exception("BigNumberRange::precedes() -- invalid range");
    return other.follows(*this);
}


bool BigNumberRange::isAdjacent(const BigNumberRange &other) const {
    if (!valid() || !other.valid())
        throw cor::Exception("BigNumberRange::isAdjacent() -- invalid range");
    return other.follows(*this) || this->follows(other);
}


BigNumberRange BigNumberRange::superUnion(const std::vector<BigNumberRange> &in) {
    BigNumberRange r;
    for (size_t i = 0; i < in.size(); i++)
        r = r.superUnion(in[i]);
    return r;
}


void BigNumberRange::unionOf(const std::vector<BigNumberRange> &in, std::vector<BigNumberRange> &out) {
    // sort ascending by first endpoint, dropping duplicates
    std::set<BigNumberRange> sorted(in.begin(), in.end());

    // wait until here to clear in case in aliases out
    out.clear();

    if (sorted.empty())
        return;

    std::set<BigNumberRange>::const_iterator i = sorted.begin();
    out.push_back(*i);
    for (++i; i != sorted.end(); ++i) {
        if (i->intersects(out.back()))
            out.back().final() = i->final();
        else
            out.push_back(*i);
    }
}


void BigNumberRange::remove(const std::vector<BigNumberRange> &in, std::vector<BigNumberRange> &out) const {
    // sorts ascending by first endpoint and removes duplicates
    std::set<BigNumberRange> sorted(in.begin(), in.end());

    // wait until now in case in aliases out
    out.clear();

    BigNumber edge = first();

    for (std::set<BigNumberRange>::const_iterator i = sorted.begin(); i != sorted.end(); ++i) {
        BigNumberRange t = intersection(*i);
        if (t.valid()) {
            if (bnLessEqual(t.first(), edge))
                edge = t.final();
            else {
                out.push_back(BigNumberRange(edge, t.first()));
                edge = t.final();
            }
        }
    }
    if (bnLess(edge, final()))
        out.push_back(BigNumberRange(edge, final()));
}


bool BigNumberRange::valid() const {
    // derived, not stored: this way, an algorithm that mutates first()/
    // final() in place (through the non-const references) several times
    // over never needs a separate flag kept in sync by hand -- validity
    // always reflects whatever the endpoints actually hold. Mirrors
    // TimeRange::valid(), which works the same way over its own endpoints.
    return first().valid() && final().valid() && bnGreaterEqual(final(), first());
}


BigNumberRange &BigNumberRange::operator +=(const BigNumber &delta) {
    if (!valid())
        throw cor::Exception("BigNumberRange::+=() -- invalid range");

    if (!first().isMaxNegative() && !first().isMaxPositive())
        first() += delta;
    if (!final().isMaxNegative() && !final().isMaxPositive())
        final() += delta;

    return *this;
}


BigNumberRange &BigNumberRange::operator -=(const BigNumber &delta) {
    if (!valid())
        throw cor::Exception("BigNumberRange::-=() -- invalid range");

    if (!first().isMaxNegative() && !first().isMaxPositive())
        first() -= delta;
    if (!final().isMaxNegative() && !final().isMaxPositive())
        final() -= delta;

    return *this;
}


std::string BigNumberRange::print() const {
    if (!valid())
        return "invalid";

    return first().print() + " - " + final().print();
}


std::string BigNumberRange::printRaw() const {
    std::string r;
    if (!valid())
        r = "invalid ";

    r += first().print() + " - " + final().print();
    return r;
}


void BigNumberRange::print(std::ostream &os) const {
    os << print();
}


BigNumber BigNumberRange::midpoint() const {
    BigNumber r = first() + final();
    r.integerPart(r.integerPart() / 2);
    r.fractionalPart(r.fractionalPart() / 2);
    return r;
}


bool operator >(const BigNumberRange &a, const BigNumberRange &b) {
    if (bnEqual(a.first(), b.first())) {
        if (bnEqual(a.final(), b.final()))
            return false; // equal
        return bnGreater(a.final(), b.final());
    }
    return bnGreater(a.first(), b.first());
}


bool operator >=(const BigNumberRange &a, const BigNumberRange &b) {
    if (bnEqual(a.first(), b.first()))
        return bnGreaterEqual(a.final(), b.final());
    return bnGreaterEqual(a.first(), b.first());
}


bool operator <(const BigNumberRange &a, const BigNumberRange &b) {
    if (bnEqual(a.first(), b.first())) {
        if (bnEqual(a.final(), b.final()))
            return false; // equal
        return bnLess(a.final(), b.final());
    }
    return bnLess(a.first(), b.first());
}


bool operator <=(const BigNumberRange &a, const BigNumberRange &b) {
    if (bnEqual(a.first(), b.first()))
        return bnLessEqual(a.final(), b.final());
    return bnLessEqual(a.first(), b.first());
}


bool operator ==(const BigNumberRange &a, const BigNumberRange &b) {
    return bnEqual(a.first(), b.first()) && bnEqual(a.final(), b.final());
}


bool operator !=(const BigNumberRange &a, const BigNumberRange &b) {
    return !(a == b);
}


bool operator ==(const BigNumberRange &r, const BigNumber &v) {
    return r.in(v);
}


bool operator ==(const BigNumber &v, const BigNumberRange &r) {
    return r.in(v);
}


std::ostream &operator<<(std::ostream &os, const BigNumberRange &r) {
    r.print(os);
    return os;
}

}
