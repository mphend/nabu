//
// json_parameters.cpp
//

#include <mcor/mexception.h>
#include <mcor/json_time.h>

#include "exception.h"
#include "json_parameters.h"

namespace fcgi {

JsonParameterMap::~JsonParameterMap()
{}

JsonParameterMap::JsonParameterMap(const Json::Value& json) : mConfig(json)
{
    if (!mConfig.getJson().isObject())
        throw Exception(400, "parameter error: no Object");
}

JsonParameterMap::JsonParameterMap(Request& request)
{
    Json::Value json;
    request.getReader().read(json);
    mConfig.merge(json);

    if (!mConfig.getJson().isObject())
        throw Exception(400, "parameter error: no Object");
}

bool
JsonParameterMap::getBool(const std::string& key) const
{
    try
    {
        return mConfig.readBool(key);
    }
    catch (const cor::Exception& ex)
    {
        throw Exception(400, "parameter error: expected boolean '%s'", key.c_str());
    }
}


bool
JsonParameterMap::getBool(const std::string& key, bool def) const
{
    try
    {
        return mConfig.readBool(key);
    }
    catch (const cor::Exception& ex)
    {
        return def;
    }
}


int
JsonParameterMap::getInteger(const std::string& key) const
{
    try
    {
        return mConfig.readInt(key);
    }
    catch (const cor::Exception& ex)
    {
        throw Exception(400, "parameter error: expected integer '%s'", key.c_str());
    }
}


int
JsonParameterMap::getInteger(const std::string& key, int def) const
{
    try
    {
        return mConfig.readInt(key);
    }
    catch (const cor::Exception& ex)
    {
        return def;
    }
}


std::string
JsonParameterMap::getString(const std::string& key) const
{
    try
    {
        return mConfig.readString(key);
    }
    catch (const cor::Exception& ex)
    {
        throw Exception(400, "parameter error: expected string at '%s'", key.c_str());
    }
}


std::string
JsonParameterMap::getString(const std::string& key, const std::string& def) const
{
    try
    {
        return mConfig.readString(key);
    }
    catch (const cor::Exception& ex)
    {
        return def;
    }
}

cor::Time
JsonParameterMap::getTime(const std::string& key) const
{
    try
    {
        const Json::Value& json = mConfig.getJson()[key];
        if (!json.isObject())
            throw cor::Exception("no object");

        return Json::timeFromJson(json);
    }
    catch (const cor::Exception& ex)
    {
        throw Exception(400, "parameter error: expected time at '%s'", key.c_str());
    }
}


cor::Time
JsonParameterMap::getTime(const std::string& key, const cor::Time& def) const
{
    try
    {
        const Json::Value& json = mConfig.getJson()[key];
        if (!json.isObject())
            throw cor::Exception("no object");

        return Json::timeFromJson(json);
    }
    catch (const cor::Exception& ex)
    {
        return def;
    }
}

cor::TimeRange
JsonParameterMap::getTimeRange(const std::string& key) const
{
    try
    {
        const Json::Value& json = mConfig.getJson()[key];
        if (!json.isObject())
            throw cor::Exception("no object");

        return Json::timeRangeFromJson(json);
    }
    catch (const cor::Exception& ex)
    {
        throw Exception(400, "parameter error: expected time at '%s'", key.c_str());
    }
}

cor::TimeRange
JsonParameterMap::getTimeRange(const std::string& key, const cor::TimeRange& def) const
{
    try
    {
        const Json::Value& json = mConfig.getJson()[key];
        if (!json.isObject())
            throw cor::Exception("no object");

        return Json::timeRangeFromJson(json);
    }
    catch (const cor::Exception& ex)
    {
        return def;
    }
}

}

