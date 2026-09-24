//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//
//

#pragma once

#include <iosfwd>
#include <string>
#include <vector>

#include <mcor/big_number.h>


namespace cor
{


/** A range between two BigNumber endpoints.
 *
 *  This is the numeric, unit-agnostic core of TimeRange: it knows nothing
 *  about calendars, UTC or seconds -- only about a closed interval
 *  [first, final] on the BigNumber number line, whether such intervals are
 *  empty/overlapping/adjacent, and the set algebra (intersection, union,
 *  superUnion) over them.
 *
 *  An "infinite" endpoint is represented by BigNumber::maxNegative() /
 *  BigNumber::maxPositive(), the same sentinels cor::Time uses.
 *
 *  TimeRange derives from this and adds the time-specific behaviour.  The
 *  endpoint accessors are virtual so that the algebra implemented here
 *  operates on whatever storage the most-derived class provides (TimeRange
 *  keeps Time endpoints); accessors that return by value are non-virtual and
 *  simply hidden by the derived class.
 */
class BigNumberRange
{
public:
    BigNumberRange(); // is 'invalid'
    BigNumberRange(const BigNumber& first, const BigNumber& final);

    BigNumberRange(const BigNumberRange& other);
    BigNumberRange& operator=(const BigNumberRange& other);

    static BigNumberRange infinity();

    virtual ~BigNumberRange();

    virtual const BigNumber& first() const;
    virtual BigNumber& first();
    virtual const BigNumber& final() const;
    virtual BigNumber& final();

    // final - first; throws if this is invalid or of infinite length
    BigNumber length() const;

    // tests if start == end
    bool isDegenerate() const;

    // test for infinite
    bool isInfinite() const;
    bool goesToPositiveInfinity() const;
    bool goesToNegativeInfinity() const;

    // returns if v is within range
    bool in(const BigNumber& v) const;

    // returns if this is within other's range
    bool within(const BigNumberRange& other) const;

    // returns if overlapping
    bool intersects(const BigNumberRange& other) const;

    // returns intersection, or an invalid range if there is no overlap
    BigNumberRange intersection(const BigNumberRange& other) const;
    // returns union, or an invalid range if there is no overlap
    BigNumberRange unionOf(const BigNumberRange& other) const;
    // returns the total extent spanned by this and other, overlap or not
    BigNumberRange superUnion(const BigNumberRange& other) const;

    // returns true if this follows other (this.first == other.final)
    bool follows(const BigNumberRange& other) const;
    // returns true if this precedes other
    bool precedes(const BigNumberRange& other) const;
    // returns true if this adjoins other without intersection
    bool isAdjacent(const BigNumberRange& other) const;

    static BigNumberRange superUnion(const std::vector<BigNumberRange>& in);

    // produce the minimal set of disjoint ranges (sorted, adjacent/overlapping merged)
    static void unionOf(const std::vector<BigNumberRange>& in, std::vector<BigNumberRange>& out);

    // produce the set of ranges that remain after removing every intersection with 'in'
    void remove(const std::vector<BigNumberRange>& in, std::vector<BigNumberRange>& out) const;

    virtual bool valid() const;

    operator bool() const { return valid(); }

    BigNumberRange& operator +=(const BigNumber& delta);
    BigNumberRange& operator -=(const BigNumber& delta);

    std::string print() const;
    std::string printRaw() const;
    void print(std::ostream&) const;

    // return the midpoint
    BigNumber midpoint() const;

protected:
    BigNumber mFirst;
    BigNumber mFinal;
    bool mValid;
};

// sort is done by comparison in the following precedence:
//    first endpoint compared to first endpoint
//    final endpoint compared to final endpoint
bool operator >(const BigNumberRange& a, const BigNumberRange& b);
bool operator >=(const BigNumberRange& a, const BigNumberRange& b);
bool operator <(const BigNumberRange& a, const BigNumberRange& b);
bool operator <=(const BigNumberRange& a, const BigNumberRange& b);
bool operator ==(const BigNumberRange& a, const BigNumberRange& b);
bool operator !=(const BigNumberRange& a, const BigNumberRange& b);

bool operator ==(const BigNumberRange& r, const BigNumber& v);
bool operator ==(const BigNumber& v, const BigNumberRange& r);

std::ostream& operator<<(std::ostream& os, const BigNumberRange& r);


}
