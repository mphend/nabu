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
    if (!mConfig.GetJson().isObject())
        throw Exception(400, "parameter error: no Object");
}

JsonParameterMap::JsonParameterMap(Request& request)
{
    Json::Value json;
    request.GetReader().Read(json);
    mConfig.Merge(json);

    if (!mConfig.GetJson().isObject())
        throw Exception(400, "parameter error: no Object");
}

bool
JsonParameterMap::GetBool(const std::string& key) const
{
    try
    {
        return mConfig.ReadBool(key);
    }
    catch (const cor::Exception& ex)
    {
        throw Exception(400, "parameter error: expected boolean '%s'", key.c_str());
    }
}


bool
JsonParameterMap::GetBool(const std::string& key, bool def) const
{
    try
    {
        return mConfig.ReadBool(key);
    }
    catch (const cor::Exception& ex)
    {
        return def;
    }
}


int
JsonParameterMap::GetInteger(const std::string& key) const
{
    try
    {
        return mConfig.ReadInt(key);
    }
    catch (const cor::Exception& ex)
    {
        throw Exception(400, "parameter error: expected integer '%s'", key.c_str());
    }
}


int
JsonParameterMap::GetInteger(const std::string& key, int def) const
{
    try
    {
        return mConfig.ReadInt(key);
    }
    catch (const cor::Exception& ex)
    {
        return def;
    }
}


std::string
JsonParameterMap::GetString(const std::string& key) const
{
    try
    {
        return mConfig.ReadString(key);
    }
    catch (const cor::Exception& ex)
    {
        throw Exception(400, "parameter error: expected string at '%s'", key.c_str());
    }
}


std::string
JsonParameterMap::GetString(const std::string& key, const std::string& def) const
{
    try
    {
        return mConfig.ReadString(key);
    }
    catch (const cor::Exception& ex)
    {
        return def;
    }
}

cor::Time
JsonParameterMap::GetTime(const std::string& key) const
{
    try
    {
        const Json::Value& json = mConfig.GetJson()[key];
        if (!json.isObject())
            throw cor::Exception("no object");

        return Json::TimeFromJson(json);
    }
    catch (const cor::Exception& ex)
    {
        throw Exception(400, "parameter error: expected time at '%s'", key.c_str());
    }
}


cor::Time
JsonParameterMap::GetTime(const std::string& key, const cor::Time& def) const
{
    try
    {
        const Json::Value& json = mConfig.GetJson()[key];
        if (!json.isObject())
            throw cor::Exception("no object");

        return Json::TimeFromJson(json);
    }
    catch (const cor::Exception& ex)
    {
        return def;
    }
}

cor::TimeRange
JsonParameterMap::GetTimeRange(const std::string& key) const
{
    try
    {
        const Json::Value& json = mConfig.GetJson()[key];
        if (!json.isObject())
            throw cor::Exception("no object");

        return Json::TimeRangeFromJson(json);
    }
    catch (const cor::Exception& ex)
    {
        throw Exception(400, "parameter error: expected time at '%s'", key.c_str());
    }
}

cor::TimeRange
JsonParameterMap::GetTimeRange(const std::string& key, const cor::TimeRange& def) const
{
    try
    {
        const Json::Value& json = mConfig.GetJson()[key];
        if (!json.isObject())
            throw cor::Exception("no object");

        return Json::TimeRangeFromJson(json);
    }
    catch (const cor::Exception& ex)
    {
        return def;
    }
}

}

