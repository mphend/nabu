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
void timeToJson(const cor::Time &t, Json::Value &v) {
    if (!t.valid()) {
        v["invalid"] = true;
    } else {
        BigTime bt = t.toBigTime();
        //std::cout << "TimeToJson: "  << ts.tv_sec << ", " << ts.tv_nsec << std::endl;
        v["sec"] = Json::Value::Int64(bt.mSeconds);
        v["asec"] = Json::Value::Int64(bt.mAttoSeconds);
    }
}


Json::Value timeToJson(const cor::Time &t) {
    Json::Value r;
    timeToJson(t, r);
    return r;
}


cor::Time timeFromJson(const Json::Value &v) {
    if (v.isMember("invalid"))
        return cor::Time(cor::Time::eInvalid);

    BigTime bt;
    bt.mSeconds = v["sec"].asInt64();
    bt.mAttoSeconds = v["asec"].asInt64();

    return cor::Time(bt);
}


void timeRangeToJson(const cor::TimeRange &tr, Json::Value &v) {
    if (!tr.valid()) {
        v["invalid"] = true;
    } else {
        timeToJson(tr.first(), v["first"]);
        timeToJson(tr.final(), v["final"]);
    }
}


Json::Value
timeRangeToJson(const cor::TimeRange &tr) {
    Json::Value r;
    timeRangeToJson(tr, r);
    return r;
}


cor::TimeRange timeRangeFromJson(const Json::Value &v) {
    if (v.isMember("invalid"))
        return cor::TimeRange();

    cor::Time f = timeFromJson(v["first"]);
    cor::Time e = timeFromJson(v["final"]);
    return cor::TimeRange(f, e);
}
}
