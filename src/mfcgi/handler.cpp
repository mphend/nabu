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
ParameterMap::getBool(const std::string& key) const
{
    const_iterator i = find(key);
    if (i == end())
        throw Exception(400, "missing required parameter '%s'", key.c_str());

    return getBool(key, false); // second arg will be unused
}


bool
ParameterMap::getBool(const std::string& key, bool def) const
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
ParameterMap::getInteger(const std::string& key) const
{
    const_iterator i = find(key);
    if (i == end())
        throw Exception(400, "missing required parameter '%s'", key.c_str());

    return getInteger(key, 0); // second arg will be unused
}


int
ParameterMap::getInteger(const std::string& key, int def) const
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
ParameterMap::getString(const std::string& key) const
{
    const_iterator i = find(key);
    if (i == end())
        throw Exception(400, "missing required parameter '%s'", key.c_str());

    return getString(key, ""); // second arg will be unused
}


std::string
ParameterMap::getString(const std::string& key, const std::string& def) const
{
    const_iterator i = find(key);
    if (i == end())
        return def;

    return i->second;
}

cor::Time
ParameterMap::getTime(const std::string &key) const
{
    Json::Value v = getJson(key);

    return Json::timeFromJson(v);
}

cor::Time
ParameterMap::getTime(const std::string &key, const cor::Time& def) const
{
    Json::Value v = getJson(key, Json::timeToJson(def));

    return Json::timeFromJson(v);
}

cor::TimeRange
ParameterMap::getTimeRange(const std::string &key) const
{
    Json::Value v = getJson(key);

    return Json::timeRangeFromJson(v);
}

cor::TimeRange
ParameterMap::getTimeRange(const std::string &key, const cor::TimeRange& def) const
{
    Json::Value v = getJson(key, Json::timeRangeToJson(def));

    return Json::timeRangeFromJson(v);
}

Json::Value
ParameterMap::getJson(const std::string& key) const
{
    const_iterator i = find(key);
    if (i == end())
        throw Exception(400, "missing required parameter '%s'", key.c_str());

    return getJson(key, Json::Value()); // second arg will be unused
}


Json::Value
ParameterMap::getJson(const std::string& key, const Json::Value& def) const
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

