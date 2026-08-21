//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//
#include <stdio.h>
#include <set>
#include <sstream>

#include "mexception.h"
#include "timerange.h"

namespace cor {

TimeRange::TimeRange() : mFirst(Time::eInvalid),
                         mFinal(Time::eInvalid) {
}


TimeRange::TimeRange(const Time &first, const Time &final) : mFirst(first),
                                                             mFinal(final) {
}


TimeRange TimeRange::infinity() {
    return TimeRange(Time::negativeInf(), Time::positiveInf());
}


TimeRange::~TimeRange() {
}


const Time &
TimeRange::first() const {
    return mFirst;
}


Time &
TimeRange::first() {
    return mFirst;
}


const Time &
TimeRange::final() const {
    return mFinal;
}


Time &
TimeRange::final() {
    return mFinal;
}


Time
TimeRange::length() const {
    if (!valid())
        throw cor::Exception("TimeRange::Length() -- invalid timerange");
    if (isInfinite())
        throw cor::Exception("TimeRange::Length() -- infinite timerange");
    return (mFinal - mFirst);
}


size_t
TimeRange::integerSecondCount() const {
    double d = length().toDouble();
    size_t r = d;
    if (d == r) {
        // XXX inclusive
        // if both ends are inclusive, add one
        d++;
        // if both ends are exclusive, subtract one
    }
    return d;
}


size_t
TimeRange::utcSecondCount() const {
    double d = length().toDouble();
    size_t r = d;
    // if exactly integer number of seconds, the endpoints must be considered
    if (d == r) {
        if (mFirst.attoSecondPortion() == 0) // i.e., on a second exactly
        {
            // mFinal will by necessity have zero attosec portion as well
            r--;

            // XXX inclusive
            // if mFirst is inclusive
            r++;
            // else
            // r--;

            // XXX inclusive
            // if mFinal is inclusive
            r++;
            // else
            // r--;
        }
    }
    return r;
}


bool
TimeRange::isDegenerate() const {
    if (!valid())
        throw cor::Exception("TimeRange::IsDegenerate() -- invalid timerange");
    if (isInfinite())
        return false;
    return (mFirst == mFinal);
}


bool
TimeRange::isInfinite() const {
    if (!valid())
        throw cor::Exception("TimeRange::IsInfinite() -- invalid timerange");
    return mFirst.isInfinite() || mFinal.isInfinite();
}


bool
TimeRange::goesToPositiveInfinity() const {
    if (!valid())
        throw cor::Exception("TimeRange::GoesToPositiveInfinity() const() -- invalid timerange");
    return mFinal.isPositiveInfinite();
}


bool
TimeRange::goesToNegativeInfinity() const {
    if (!valid())
        throw cor::Exception("TimeRange::GoesToNegativeInfinity() const() -- invalid timerange");
    return mFirst.isNegativeInfinite();
}


// returns if t is within range
bool
TimeRange::in(const Time &t) const {
    return (t >= mFirst) && (t <= mFinal);
}


bool
TimeRange::within(const TimeRange &other) const {
    return (intersection(other) == *this);
}


bool
TimeRange::intersects(const TimeRange &other) const {
    return intersection(other);
}


TimeRange
TimeRange::intersection(const TimeRange &other) const {
    if (!valid() || !other.valid())
        return TimeRange(); // invalid

    // use latest mFirst and earliest mFinal
    Time first = mFirst;
    if (other.mFirst > first)
        first = other.mFirst;

    Time final = mFinal;
    if (other.mFinal < final)
        final = other.mFinal;

    if (final >= first)
        return TimeRange(first, final);
    return TimeRange();
}


TimeRange
TimeRange::unionOf(const TimeRange &other) const {
    if (!intersection(other))
        return TimeRange();

    return superUnion(other);
}


TimeRange
TimeRange::superUnion(const TimeRange &other) const {
    // superunion of any range with an invalid range returns the valid one
    if (!valid() && other.valid())
        return other;
    if (!other.valid() && valid())
        return *this;

    // if neither are valid, return invalid
    if (!other.valid() && ~valid())
        return TimeRange();

    // use earliest mFirst and latest mFinal
    Time first = mFirst;
    if (other.mFirst < first)
        first = other.mFirst;

    Time final = mFinal;
    if (other.mFinal > final)
        final = other.mFinal;

    return TimeRange(first, final);
}


void
TimeRange::intersection(const TimeRangeSet &other,
                        TimeRangeSet &intersection) const {
    intersection.clear();

    TimeRangeSet::const_iterator i = other.begin();
    for (; i != other.end(); i++) {
        cor::TimeRange tr = i->intersection(*this);
        if (tr.valid())
            intersection.insert(tr);
    }
}


bool
TimeRange::follows(const TimeRange &other) const {
    if (!valid() || !other.valid())
        throw cor::Exception("TimeRange::Follows() -- invalid timerange");
    return first() == other.final();
}


bool
TimeRange::precedes(const TimeRange &other) const {
    if (!valid() || !other.valid())
        throw cor::Exception("TimeRange::Precedes() -- invalid timerange");
    return other.follows(*this);
}


bool
TimeRange::isAdjacent(const TimeRange &other) const {
    if (!valid() || !other.valid())
        throw cor::Exception("TimeRange::IsAdjacent() -- invalid timerange");
    return other.follows(*this) || this->follows(other);
}


TimeRange
TimeRange::superUnion(const TimeRangeSet &in) {
    TimeRange r;
    TimeRangeSet::const_iterator i = in.begin();
    if (i != in.end())
        r = *i++;
    for (; i != in.end(); i++)
        r = r.superUnion(*i);
    return r;
}


TimeRange
TimeRange::superUnion(const std::vector<cor::TimeRange> &in) {
    TimeRange r;
    std::vector<cor::TimeRange>::const_iterator i = in.begin();
    if (i != in.end())
        r = *i++;
    for (; i != in.end(); i++)
        r = r.superUnion(*i);
    return r;
}


void
TimeRange::unionOf(const std::vector<TimeRange> &in, std::vector<TimeRange> &out) {
    TimeRangeSet inS;
    for (size_t i = 0; i < in.size(); i++)
        inS.insert(in[i]);
    unionOf(inS, out);
}


void
TimeRange::unionOf(const TimeRangeSet &in, std::vector<TimeRange> &out) {
    out.clear();

    // walk trs and join
    if (!in.empty()) {
        TimeRangeSet::iterator i = in.begin();
        out.push_back(*i);
        i++;
        for (; i != in.end(); i++) {
            if (i->intersects(out.back())) {
                out.back().mFinal = i->mFinal;
            } else {
                out.push_back(*i);
            }
        }
    }
}


void
TimeRange::unionOf(const TimeRangeSet &in, TimeRangeSet &out) {
    std::vector<TimeRange> ov;
    unionOf(in, ov);

    // wait until here to clear in case in == out
    out.clear();

    // copy vector to set
    for (size_t i = 0; i < ov.size(); i++)
        out.insert(ov[i]);
}


void
TimeRange::trim(TimeRangeSet &in, const cor::TimeRange &limit) {
    std::vector<TimeRange> out;
    TimeRangeSet::iterator i = in.begin();
    for (; i != in.end(); i++) {
        TimeRange tr = limit.intersection(*i);
        if (tr.valid())
            out.push_back(tr);
    }

    in.clear();
    for (size_t i = 0; i < out.size(); i++)
        in.insert(out[i]);
}


void
TimeRange::remove(const std::vector<TimeRange> &in, std::vector<TimeRange> &out) const {
    TimeRangeSet trs;

    // fill set, which sorts in ascending start time and removes duplicates
    for (size_t i = 0; i < in.size(); i++) {
        trs.insert(in[i]);
    }

    // wait until now in case in == out
    out.clear();

    Time edge = first();

    // walk trs and join
    if (!trs.empty()) {
        TimeRangeSet::iterator i = trs.begin();
        //out.push_back(*i);
        //i++;
        for (; i != trs.end(); i++) {
            TimeRange t = intersection(*i);
            if (t.valid()) {
                // XXX exclusive
                if (t.first() <= edge)
                    edge = t.final();
                else {
                    out.push_back(cor::TimeRange(edge, t.first()));
                    edge = t.final();
                }
            }
        }
    }
    if (edge < final())
        out.push_back(cor::TimeRange(edge, final()));
}


bool
TimeRange::valid() const {
    return mFirst.valid() && mFinal.valid() && (mFinal >= mFirst);
}


TimeRange &
TimeRange::operator +=(const Time &t) {
    if (!valid())
        throw cor::Exception("TimeRange::+=() -- invalid TimeRange");
    if (!t.isOrdinary())
        throw cor::Exception("TimeRange::+=() -- invalid Time offset");

    if (mFinal.isOrdinary())
        mFinal += t;
    if (mFirst.isOrdinary())
        mFirst += t;

    return *this;
}


TimeRange &
TimeRange::operator -=(const Time &t) {
    if (!valid())
        throw cor::Exception("TimeRange::-=() -- invalid TimeRange");
    if (!t.isOrdinary())
        throw cor::Exception("TimeRange::-=() -- invalid Time offset");

    if (mFinal.isOrdinary())
        mFinal -= t;
    if (mFirst.isOrdinary())
        mFirst -= t;

    return *this;
}


std::string
TimeRange::print(bool decimal) const {
    if (!valid())
        return "invalid";

    std::string s = mFirst.print(decimal) + " - " + mFinal.print(decimal);
    return s;
}


std::string
TimeRange::printRaw() const {
    std::string r;
    if (!valid())
        r = "invalid ";

    r += mFirst.print() + " - " + mFinal.print();
    return r;
}


void
TimeRange::print(std::ostream &os, bool decimal) const {
    os << print(decimal);
}


// return the midpoint
Time
TimeRange::midpoint() const {
    return mFirst.average(mFinal);
}


TimeRange
TimeRange::utcDayOf(const cor::Time &t) {
    struct tm bdt = t.toTm();
    bdt.tm_sec = bdt.tm_min = bdt.tm_hour = 0;
    cor::Time snap(bdt);
    cor::TimeRange tr(snap, snap + cor::Time(86400 - 1));
    return tr;
}


void
TimeRangeSet::merge(const TimeRangeSet &other) {
    TimeRangeSet::const_iterator i = other.begin();
    for (; i != other.end(); i++) {
        insert(*i);
    }
}


void
TimeRangeSet::span(const cor::Time &start, const cor::Time &stop, const cor::Time &step) {
    clear();

    cor::Time t = start;
    for (; t < stop; t += step) {
        // XXX inclusive
        insert(cor::TimeRange(t, t + step - cor::Time::oneSecond()));
    }
}


bool
operator >(const TimeRange &t1, const TimeRange &t2) {
    if (t1.first() == t2.first()) {
        if (t1.final() == t2.final()) {
            return false; // equal
        }

        return t1.final() > t2.final();
    }

    return t1.first() > t2.first();
}


bool
operator >=(const TimeRange &t1, const TimeRange &t2) {
    if (t1.first() == t2.first()) {
        return t1.final() >= t2.final();
    }

    return t1.first() >= t2.first();
}


bool
operator <(const TimeRange &t1, const TimeRange &t2) {
    if (t1.first() == t2.first()) {
        if (t1.final() == t2.final()) {
            return false; // equal
        }

        return t1.final() < t2.final();
    }

    return t1.first() < t2.first();
}


bool
operator <=(const TimeRange &t1, const TimeRange &t2) {
    if (t1.first() == t2.first()) {
        return t1.final() <= t2.final();
    }

    return t1.first() <= t2.first();
}


bool
operator ==(const TimeRange &t1, const TimeRange &t2) {
    return (t1.first() == t2.first()) && (t1.final() == t2.final());
}


bool
operator !=(const TimeRange &t1, const TimeRange &t2) {
    return !(t1 == t2);
}


bool
operator ==(const TimeRange &tr, const Time &t) {
    return tr.in(t);
}


bool
operator ==(const Time &t, const TimeRange &tr) {
    return tr == t;
}


std::ostream &
operator<<(std::ostream &os, const TimeRange &t) {
    t.print(os);
    return os;
}


void
projection(const TimeRangeSet &source,
           const TimeRangeSet &snap,
           TimeRangeSet &projection,
           bool unify) {
    projection.clear();

    TimeRangeSet::const_iterator i = snap.begin();
    // brute force
    for (; i != snap.end(); i++) {
        TimeRangeSet v;
        i->intersection(source, v);
        TimeRangeSet o;
        if (unify)
            TimeRange::unionOf(v, o);
        TimeRangeSet::const_iterator k = unify ? o.begin() : v.begin();
        TimeRangeSet::const_iterator end = unify ? o.end() : v.end();
        for (; k != end; k++)
            projection.insert(*k);
    }
}


std::string
print(const TimeRangeSet &trv) {
    std::ostringstream oss;
    TimeRangeSet::const_iterator i = trv.begin();
    for (; i != trv.end(); i++)
        oss << i->print() << std::endl;
    return oss.str();
}
}
