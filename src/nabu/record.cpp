//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//

#include <string.h>
#include <stdio.h>

#include <openssl/evp.h>

#include <mcor/binary.h>
#include <json/json.h>
#include <json/writer.h>

#include "exception.h"
#include "leak_detector.h"
#include "record.h"

#define DEBUG 0
#define DEBUG_LOCAL(fmt, ...) \
            do { if (DEBUG) fprintf(stderr, fmt, __VA_ARGS__); } while (0)

namespace nabu {
const uint16_t currentVersion = 2;


Record::Record() {
    // BigNumberRange's default constructor is already invalid
    LeakDetector::get().increment("Record");
    mData.reset(new std::vector<unsigned char>);
}


Record::Record(const BigNumber &time, size_t size) : mTimeRange(time, time) {
    LeakDetector::get().increment("Record");
    mData.reset(new std::vector<unsigned char>);
    mData->resize(size);
}


Record::Record(const BigNumber &time, const std::vector<unsigned char> &data) : mTimeRange(time, time) {
    LeakDetector::get().increment("Record");
    mData.reset(new std::vector<unsigned char>);
    mData->resize(data.size());
    for (size_t i = 0; i < mData->size(); i++)
        (*mData)[i] = data[i];
}


Record::Record(const BigNumber &time, unsigned char *data, size_t size) : mTimeRange(time, time) {
    LeakDetector::get().increment("Record");
    mData.reset(new std::vector<unsigned char>(size));
    for (size_t i = 0; i < size; i++)
        (*mData)[i] = data[i];
}


Record::Record(const cor::BigNumberRange &timeRange, size_t size) : mTimeRange(timeRange) {
    LeakDetector::get().increment("Record");
    mData.reset(new std::vector<unsigned char>);
    mData->resize(size);
}


Record::Record(const cor::BigNumberRange &timeRange, const std::vector<unsigned char> &data) : mTimeRange(timeRange) {
    LeakDetector::get().increment("Record");
    mData.reset(new std::vector<unsigned char>);
    mData->resize(data.size());
    for (size_t i = 0; i < mData->size(); i++)
        (*mData)[i] = data[i];
}


Record::Record(const cor::BigNumberRange &timeRange, unsigned char *data, size_t size) : mTimeRange(timeRange) {
    LeakDetector::get().increment("Record");
    mData.reset(new std::vector<unsigned char>(size));
    for (size_t i = 0; i < size; i++)
        (*mData)[i] = data[i];
}


Record::~Record() {
    LeakDetector::get().decrement("Record");
}


void Record::setTime(const BigNumber &t) {
    mTimeRange.first() = t;
    mTimeRange.final() = t;
}


void Record::setTimeRange(const cor::BigNumberRange &timeRange) {
    mTimeRange = timeRange;
}


std::string Record::printTime(bool decimal) const {
    // BigNumberRange has no calendar-aware formatting of its own; route
    // through cor::Time/cor::TimeRange (which BigNumber/BigNumberRange
    // convert to implicitly) to keep the 'decimal' formatting behavior
    if (mTimeRange.isDegenerate())
        return cor::Time(mTimeRange.first()).print(decimal);
    else
        return cor::TimeRange(mTimeRange).print(decimal);
}


bool Record::hasIdenticalPayload(const Record &other) const {
    if (mDataObject != other.mDataObject)
        return false;
    return (*mData == *other.mData);
}


std::string Record::toString() const {
    std::string s;
    for (size_t i = 0; i < mData->size(); i++)
        s.push_back((*mData)[i]);
    return s;
}


void Record::fromString(const std::string &s) {
    mData->resize(s.size());
    for (size_t i = 0; i < mData->size(); i++)
        (*mData)[i] = s[i];
}


// convert payload to JSON
void Record::toJson(Json::Value &v) const {
    Json::Reader reader;
    if (!reader.parse(reinterpret_cast<const char *>(mData->data()),
                      reinterpret_cast<const char *>(mData->data() + mData->size()),
                      v)) {
        throw cor::Exception("Payload of record could not be interpreted as JSON: %s\n",
                             reader.getFormattedErrorMessages().c_str());
    }
}


// create payload from JSON
void Record::fromJson(const Json::Value &v) {
    Json::FastWriter writer;
    fromString(writer.write(v));
}


double Record::toDouble() const {
    return cor::unpackDouble(mData->data());
}


void Record::fromDouble(const double &d) {
    mData->resize(sizeof(double));
    cor::packDouble(mData->data(), d);
}


bool operator==(const Record &r1, const Record &r2) {
    if (r1.mTimeRange != r2.mTimeRange)
        return false;
    return r1.hasIdenticalPayload(r2);
}


bool operator!=(const Record &r1, const Record &r2) {
    return !(r1 == r2);
}


/** RecordVector implementation
 *
 */

RecordVector::RecordVector() : std::vector<Record>() {
    LeakDetector::get().increment("RecordVector");
}


RecordVector::RecordVector(const RecordVector &other) : std::vector<Record>(other) {
    LeakDetector::get().increment("RecordVector");
}


RecordVector::RecordVector(size_t size) : std::vector<Record>(size) {
    LeakDetector::get().increment("RecordVector");
}


RecordVector::~RecordVector() {
    LeakDetector::get().decrement("RecordVector");
}


void RecordVector::append(const nabu::RecordVector &other) {
    size_t oSize = size();
    resize(oSize + other.size());

    for (size_t i = oSize, j = 0; i < oSize + other.size(); i++, j++) {
        (*this)[i] = other[j];
    }
}


std::string RecordVector::print(bool asStringPayload) const {
    std::ostringstream oss;
    std::string r;
    for (size_t i = 0; i < size(); i++) {
        // time
        if ((*this)[i].getTime().valid())
            oss << (*this)[i].printTime(true) << std::endl;
        else
            oss << "Record " << i << " has invalid time!" << std::endl;

        // searchable JSON
        if (!(*this)[i].mDataObject.isNull()) {
            Json::StyledStreamWriter writer;
            writer.write(oss, (*this)[i].mDataObject);
        }

        // payload
        if (asStringPayload) {
            if ((*this)[i].getTime().valid())
                oss << (*this)[i].printTime(true) << ": " << (*this)[i].toString() << std::endl;
            else
                oss << "Record " << i << " has invalid time!" << std::endl;
        }
    }

    return oss.str();
}


size_t RecordVector::totalSize() const {
    size_t total = 0;
    for (size_t i = 0; i < size(); i++)
        total += (*this)[i].mData->size();
    return total;
}


void RecordVector::testNonOverlap() const {
    size_t last;
    cor::BigNumberRange tr; // invalid
    for (size_t i = 0; i < size(); i++) {
        const Record &r = (*this)[i];
        if (!tr.valid()) {
            tr = r.mTimeRange;
            last = i;
        } else {
            if (tr.final() >= r.mTimeRange.first()) // overlap
            {
                throw cor::Exception("record %ld (%s) overlaps prior record %ld (%s)",
                                     i, r.mTimeRange.print().c_str(),
                                     last, tr.print().c_str());
            }
            tr = r.mTimeRange;
            last = i;
        }
    }
}


void RecordVector::testOutOfOrder(const std::string &where) const {
    BigNumber guard = BigNumber::invalid();
    for (size_t i = 0; i < size(); i++) {
        if (guard.valid()) {
            if ((*this)[i].getTime() <= guard)
                throw cor::Exception("At %s: record %ld (%s) <= %s",
                                     where.c_str(),
                                     i,
                                     cor::Time((*this)[i].getTime()).print(true).c_str(),
                                     cor::Time(guard).print(true).c_str());
        }
        guard = (*this)[i].getTime();
    }
}


void RecordVector::getTimeRanges(cor::TimeRangeSet &timeRangeSet) const {
    for (size_t i = 0; i < size(); i++) {
        timeRangeSet.insert((*this)[i].mTimeRange);
    }
}


void RecordVector::fromTimeRanges(const cor::TimeRangeSet &timeRangeSet) {
    resize(timeRangeSet.size());
    cor::TimeRangeSet::const_iterator i = timeRangeSet.begin();
    for (size_t j = 0; i != timeRangeSet.end(); i++, j++)
        (*this)[j] = Record(*i, 0);
}


RecordMap::RecordMap() {
    LeakDetector::get().increment("RecordMap");
}


RecordMap::RecordMap(const RecordMap &other) : std::map<ColumnName, RecordVector>(other) {
    LeakDetector::get().increment("RecordMap");
}


RecordMap::~RecordMap() {
    LeakDetector::get().decrement("RecordMap");
}


cor::TimeRange RecordMap::extents() const {
    cor::TimeRange tr;
    const_iterator i = begin();
    for (; i != end(); i++) {
        if (!i->second.empty()) {
            cor::TimeRange ctr = cor::TimeRange(i->second.front().getTime(), i->second.back().getTime());
            if (!tr.valid())
                tr = ctr;
            else
                tr = tr.unionOf(ctr);
        }
    }
    return tr;
}


std::string RecordMap::print() const {
    std::ostringstream oss;
    const_iterator i = begin();
    for (; i != end(); i++) {
        //printf("%s\n", i->first.getLiteral().c_str());
        oss << i->first.getLiteral() << std::endl;
        oss << i->second.print() << std::endl;;
    }
    return oss.str();
}


std::string RecordMap::printSummary() const {
    std::ostringstream oss;

    const_iterator i = begin();
    for (; i != end(); i++) {
        //printf("%s ", i->first.getLiteral().c_str());
        oss << i->first.getLiteral() << " ";
        if (i->second.empty())
            oss << "(empty)" << std::endl;
        else {
            cor::TimeRange tr(i->second.front().mTimeRange.first(),
                              i->second.back().mTimeRange.final());
            printf(" [%zu] - %s\n", i->second.size(), tr.print().c_str());
            oss << " [" << i->second.size() << "] - " << tr.print() << std::endl;
        }
    }
    return oss.str();
}


bool RecordMap::contentsEmpty() const {
    const_iterator i = begin();
    for (; i != end(); i++)
        if (!i->second.empty())
            return false;

    return true;
}
}
