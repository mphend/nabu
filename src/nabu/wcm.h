//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//

#pragma once

#include <map>
#include <set>
#include <string>
#include <vector>

#include <mcor/timerange.h>

#include <nabu/column_name.h>


namespace nabu
{

class IOOperation;


/** class WrittenColumnsMap : publishes the time ranges that have been
 *  written to each column
 */
class WrittenColumnsMap : public std::map<ColumnName, cor::TimeRangeSet>
{
public:
    WrittenColumnsMap();
    ~WrittenColumnsMap();

    // integrate time ranges
    void merge();
    // add columns and integrate time ranges
    void merge(const WrittenColumnsMap& other);
    // add columns and integrate time ranges, and limit the contents of this
    // object to not extend outside of limit or include keys not in columnSet
    // If columnSet is empty, no filtering based on column name is done.
    void merge(const WrittenColumnsMap& other,
               const cor::TimeRange& limit,
               const std::set<ColumnName>& columnSet);

    // Remove columns in this that are not in columnSet
    void intersect(const std::set<ColumnName>& columnSet);

    // set the map to the set of columns all with the given time range
    void set(const std::set<ColumnName>& columnSet, const cor::TimeRange& tr);

    std::string print() const;

    // return the total time extents
    cor::TimeRange extents() const;

    // return the keys of the map
    void getKeys(std::vector<nabu::ColumnName>&) const;

    // construct from JSON
    void fromJson(const Json::Value& v);
    // render to JSON
    void toJson(Json::Value& v) const;
};

}

