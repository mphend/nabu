//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//
//

#pragma once

#include <set>
#include <string>
#include <vector>

#include <mcor/big_number_range.h>
#include <mcor/mtime.h>


namespace cor
{


class TimeRangeSet;


/** A range of time.
 *
 *  The unit-agnostic interval algebra (intersection, union, superUnion,
 *  containment, adjacency, ordering, ...) lives in BigNumberRange.  TimeRange
 *  adds the calendar/UTC/second-aware behaviour and keeps its endpoints as
 *  Time rather than plain BigNumber.
 */
class TimeRange : public BigNumberRange
{
public:
    TimeRange(); // is 'invalid'
    TimeRange(const Time& first, const Time& final);

    // adopt the endpoints of a range produced by the base-class algebra
    TimeRange(const BigNumberRange& other);

    static TimeRange infinity();

    virtual ~TimeRange();

    // Time-typed views of the endpoints (covariant overrides of BigNumberRange)
    const Time& first() const override;
    Time& first() override;
    const Time& final() const override;
    Time& final() override;

    // the scalar interval algebra is inherited from BigNumberRange; the
    // TimeRangeSet-based overloads below would otherwise hide it
    using BigNumberRange::intersection;
    using BigNumberRange::superUnion;
    using BigNumberRange::unionOf;

    // throws if this is invalid object or of infinite length
    Time length() const;
    // returns number of integer seconds spanned by the range
    // e.g., span of 1.5 seconds = 1
    size_t integerSecondCount() const;
    // returns number of UTC seconds spanned by the range
    // e.g., span of 1.5 seconds starting at UTC .75 = 2, starting at UTC .25 = 1
    size_t utcSecondCount() const;

    // returns all members of 'other' trimmed to be within 'this', and
    // performs Union on them
    void intersection(const TimeRangeSet& other, TimeRangeSet& intersection) const;

    static TimeRange superUnion(const TimeRangeSet& in);
    static TimeRange superUnion(const std::vector<cor::TimeRange>& in);

    // produce the minimal set of disjoint TimeRange objects
    static void unionOf(const std::vector<TimeRange>& in, std::vector<TimeRange>& out);
    static void unionOf(const TimeRangeSet& in, std::vector<TimeRange>& out);
    static void unionOf(const TimeRangeSet& in, TimeRangeSet& out);

    // adjusts all members of in to be included in limit; removes any members
    // which are not valid
    static void trim(TimeRangeSet& in, const cor::TimeRange& limit);

    bool valid() const override;

    TimeRange& operator +=(const Time& t);
    TimeRange& operator -=(const Time& t);

    std::string print(bool decimal = false) const;
    std::string printRaw() const;
    void print(std::ostream&, bool decimal = false) const;

    // return the midpoint
    Time midpoint() const;

    // return the UTC day that contains t
    static TimeRange utcDayOf(const cor::Time& t);

protected:
    Time mFirst;
    Time mFinal;
};

class TimeRangeSet : public std::set<TimeRange>
{
public:
    // insert all elements of other into this
    void merge(const TimeRangeSet& other);

    // make this set a set of step-sized time ranges that starts at 'start'
    // and ends at stop
    void span(const Time& start,
              const Time& stop,
              const Time& step);
};

bool operator ==(const TimeRange& tr, const Time& t);
bool operator ==(const Time& t, const TimeRange& tr);

std::ostream& operator<<(std::ostream& os, const TimeRange& t);

// produce a vector of timeranges from 'source' onto 'snap'; the total
// amount of time contained in source that overlaps snap will be returned in
// a set of timeranges that are each entirely interior to those in 'snap'
// optionally, perform a Union on each snapped set to merge adjacent/overlapping
// TimeRange within the same snap bucket (but not between them)
//
// if overlap occurs within 'source' or 'snap', then results are undefined
//
// For instancce, if 'snap' are 24-hour day periods, then 'projection' will be
// the time within those days, never crossing 24-hour boundaries, of the
// time in 'source' that are within those day periods

void projection(const TimeRangeSet& source,
                const TimeRangeSet& snap,
                TimeRangeSet& projection,
                bool unify = true);

std::string print(const TimeRangeSet& trs);

}
