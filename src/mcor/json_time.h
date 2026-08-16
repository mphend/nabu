//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//

#pragma once


#include <mcor/mtime.h>
#include <mcor/timerange.h>

#include <json/value.h>


namespace Json
{

void TimeToJson(const cor::Time& t, Json::Value& v);
Json::Value TimeToJson(const cor::Time& t);
cor::Time TimeFromJson(const Json::Value& v);

void TimeRangeToJson(const cor::TimeRange& tr, Json::Value& v);
Json::Value TimeRangeToJson(const cor::TimeRange& tr);
cor::TimeRange TimeRangeFromJson(const Json::Value& v);

}

