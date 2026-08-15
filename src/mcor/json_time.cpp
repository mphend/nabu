//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//


#include "json_time.h"
#include <json/writer.h>

#define DEBUG 0
#define DEBUG_LOCAL(fmt, ...) \
            do { if (DEBUG) fprintf(stderr, fmt, __VA_ARGS__); } while (0)


namespace Json {
void TimeToJson(const cor::Time& t, Json::Value& v)
{
    if (!t.Valid())
    {
        v["invalid"] = true;
    }
    else
    {
        BigTime bt = t.ToBigTime();
        //std::cout << "TimeToJson: "  << ts.tv_sec << ", " << ts.tv_nsec << std::endl;
        v["sec"] = Json::Value::Int64(bt.mSeconds);
        v["asec"] = Json::Value::Int64(bt.mAttoSeconds);
    }
}

Json::Value
TimeToJson(const cor::Time& t)
{
    Json::Value r;
    TimeToJson(t, r);
    return r;
}

cor::Time TimeFromJson(const Json::Value& v)
{
    if (v.isMember("invalid"))
        return cor::Time(cor::Time::eInvalid);

    BigTime bt;
    bt.mSeconds = v["sec"].asInt64();
    bt.mAttoSeconds = v["asec"].asInt64();

    return cor::Time(bt);
}

void TimeRangeToJson(const cor::TimeRange& tr, Json::Value& v)
{
    if (!tr.Valid())
    {
        v["invalid"] = true;
    }
    else
    {
        TimeToJson(tr.First(), v["first"]);
        TimeToJson(tr.Final(), v["final"]);
    }
}

Json::Value
TimeRangeToJson(const cor::TimeRange& tr)
{
    Json::Value r;
    TimeRangeToJson(tr, r);
    return r;
}

cor::TimeRange TimeRangeFromJson(const Json::Value& v)
{
    if (v.isMember("invalid"))
        return cor::TimeRange();
    
    cor::Time f = TimeFromJson(v["first"]);
    cor::Time e = TimeFromJson(v["final"]);
    return cor::TimeRange(f,e);
}


    
}
