//
// handler.cpp
//
//

#include <errno.h>
#include <json/reader.h>
#include <sstream>

#include <interweb/base64url.h>
#include <mcor/mexception.h>
#include <mcor/strutil.h>

#include "exception.h"
#include "handler.h"

#include "mcor/json_time.h"

namespace fcgi {


bool
ParameterMap::GetBool(const std::string& key) const
{
    const_iterator i = find(key);
    if (i == end())
        throw Exception(400, "missing required parameter '%s'", key.c_str());

    return GetBool(key, false); // second arg will be unused
}


bool
ParameterMap::GetBool(const std::string& key, bool def) const
{
    const_iterator i = find(key);
    if (i == end())
        return def;

    if (cor::iEquals(i->second, "true"))
        return true;
    if (cor::iEquals(i->second, "false"))
        return false;

    std::istringstream iss(i->second);
    bool b;
    iss >> b;
    if (iss.fail() || iss.bad())
    {
        throw Exception(400, "invalid boolean value '%s' for required parameter '%s'", i->second.c_str(), key.c_str());
    }
    return b;
}


int
ParameterMap::GetInteger(const std::string& key) const
{
    const_iterator i = find(key);
    if (i == end())
        throw Exception(400, "missing required parameter '%s'", key.c_str());

    return GetInteger(key, 0); // second arg will be unused
}


int
ParameterMap::GetInteger(const std::string& key, int def) const
{
    const_iterator i = find(key);
    if (i == end())
        return def;

    std::istringstream iss(i->second);
    int r;
    iss >> r;
    if (iss.fail() || iss.bad())
    {
        throw Exception(400, "invalid integer value '%s' for required parameter '%s'", i->second.c_str(), key.c_str());
    }
    return r;
}


std::string
ParameterMap::GetString(const std::string& key) const
{
    const_iterator i = find(key);
    if (i == end())
        throw Exception(400, "missing required parameter '%s'", key.c_str());

    return GetString(key, ""); // second arg will be unused
}


std::string
ParameterMap::GetString(const std::string& key, const std::string& def) const
{
    const_iterator i = find(key);
    if (i == end())
        return def;

    return i->second;
}

cor::Time
ParameterMap::GetTime(const std::string &key) const
{
    Json::Value v = GetJson(key);

    return Json::timeFromJson(v);
}

cor::Time
ParameterMap::GetTime(const std::string &key, const cor::Time& def) const
{
    Json::Value v = GetJson(key, Json::timeToJson(def));

    return Json::timeFromJson(v);
}

cor::TimeRange
ParameterMap::GetTimeRange(const std::string &key) const
{
    Json::Value v = GetJson(key);

    return Json::timeRangeFromJson(v);
}

cor::TimeRange
ParameterMap::GetTimeRange(const std::string &key, const cor::TimeRange& def) const
{
    Json::Value v = GetJson(key, Json::timeRangeToJson(def));

    return Json::timeRangeFromJson(v);
}

Json::Value
ParameterMap::GetJson(const std::string& key) const
{
    const_iterator i = find(key);
    if (i == end())
        throw Exception(400, "missing required parameter '%s'", key.c_str());

    return GetJson(key, Json::Value()); // second arg will be unused
}


Json::Value
ParameterMap::GetJson(const std::string& key, const Json::Value& def) const
{
    const_iterator i = find(key);
    if (i == end())
        return def;

    Json::Value r;
    if (!Json::Reader().parse(base64url_decode(i->second), r))
        throw Exception(400, "invalid json in parameter '%s'", key.c_str());
    return r;
}

}

