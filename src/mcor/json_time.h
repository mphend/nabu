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

void timeToJson(const cor::Time& t, Json::Value& v);
Json::Value timeToJson(const cor::Time& t);
cor::Time timeFromJson(const Json::Value& v);

void timeRangeToJson(const cor::TimeRange& tr, Json::Value& v);
Json::Value timeRangeToJson(const cor::TimeRange& tr);
cor::TimeRange timeRangeFromJson(const Json::Value& v);

}

