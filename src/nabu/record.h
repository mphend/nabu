//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//

#pragma once

#include <memory>
#include <vector>

#include <json/json.h>
#include <mcor/big_number_range.h>
#include <mcor/mfile.h>
#include <mcor/timerange.h>

#include "column_name.h"


namespace nabu
{

/** class Record : a time-stamped block of opaque binary data
 *
 */

struct Record
{
    Record();
    Record(const BigNumber& time, size_t size);
    Record(const BigNumber& time, const std::vector<unsigned char>& data);
    Record(const BigNumber& time, unsigned char* data, size_t size);
    Record(const cor::BigNumberRange& timeRange, size_t size);
    Record(const cor::BigNumberRange& timeRange, const std::vector<unsigned char>& data);
    Record(const cor::BigNumberRange& timeRange, unsigned char* data, size_t size);

    ~Record();

    // Right now, Record has data members for all record types: point-in-time,
    // or time range, searchable or non-searchable. The specific record type
    // is used to render to and from disk, so disk space is minimized, but
    // to avoid C++ type proliferation the union-of-all approach to member data
    // is used. Some day, if this causes undesired memory waste, some dynamic
    // cast scheme could be used to slim things down.
    cor::BigNumberRange mTimeRange; // first == final for point-in-time records
    Json::Value mDataObject;   // null object for non-searchable records
    std::shared_ptr<std::vector<unsigned char>> mData;

    void setTime(const BigNumber& t);
    void setTimeRange(const cor::BigNumberRange& timeRange);

    const BigNumber& getTime() const { return mTimeRange.first(); }

    std::string printTime(bool decimal = false) const;

    // returns true if everything except time is identical, false otherwise
    bool hasIdenticalPayload(const Record& other) const;

    bool valid() const { return mTimeRange.valid(); }

    // ==== convenience methods for common, generic payload types

    // convert payload to string
    std::string toString() const;
    // create payload from string
    void fromString(const std::string& s);

    // convert payload to JSON
    void toJson(Json::Value& v) const;
    // create payload from JSON
    void fromJson(const Json::Value& v);

    // convert payload to double
    double toDouble() const;
    // create payload from double
    void fromDouble(const double& d);
};

bool operator==(const Record& r1, const Record& r2);
bool operator!=(const Record& r1, const Record& r2);


/** class RecordVector : a vector of Records
 *
 */
class RecordVector : public std::vector<Record>
{
public:
    RecordVector();
    RecordVector(const RecordVector& other);
    RecordVector(size_t size);
    virtual ~RecordVector();

    void append(const RecordVector& other);

    // print the vector, optionally including the (assumed) string-type payload
    std::string print(bool asStringPayload = false) const;

    // the total size, in bytes, of the data of all records
    size_t totalSize() const;

    // tests for overlap of records, throws if found
    void testNonOverlap() const;

    // tests for out-of-order records, throws if found
    void testOutOfOrder(const std::string& where) const;

    // extract just the time ranges for the records
    void getTimeRanges(cor::TimeRangeSet& timeRangeSet) const;

    // create dataless entries from time ranges
    void fromTimeRanges(const cor::TimeRangeSet& timeRangeSet);
};


/** class RecordMap : a map of RecordVectors keyed on ColumnName
 *
 */
class RecordMap : public std::map<ColumnName, RecordVector>
{
public:
    RecordMap();
    RecordMap(const RecordMap& other);
    virtual ~RecordMap();

    // compute the total time range extents of all data in the map
    cor::TimeRange extents() const;

    // print the entire contents
    std::string print() const;
    // print the size and time range of each entry
    std::string printSummary() const;

    // returns true if this contains any records (that at least one
    // key exists that holds a non-empty RecordVector)
    bool contentsEmpty() const;

};

typedef std::map<nabu::ColumnName, cor::TimeRange> RangeMap;

}