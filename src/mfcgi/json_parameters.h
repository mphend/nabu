//
// json_parameters.h : convenient parsing of message body (JSON) into simple
//      and common argument types (int, bool, etc.)
//
//
//
#pragma once

#include <string>

#include <mcor/json_config.h>
#include <mcor/mtime.h>
#include <mcor/timerange.h>

#include "request.h"

namespace fcgi {


/** Class JsonParameterMap : map of key=value parameters from the
 *  json body of a request, plus convenience methods to access common
 *  types
 *
 */
class JsonParameterMap
{
public:
    // if json is not an Object, throws 400
    JsonParameterMap(const Json::Value& json);
    JsonParameterMap(Request& request);
    virtual ~JsonParameterMap();

    // return bool; if missing, throw 400
    bool getBool(const std::string& key) const;
    // return bool; if missing, use default
    bool getBool(const std::string& key, bool def) const;

    // return integer; if missing, throw 400
    int getInteger(const std::string& key) const;
    // return bool; if missing, use default
    int getInteger(const std::string& key, int def) const;

    // return string; if missing, throw 400
    std::string getString(const std::string& key) const;
    // return string; if missing, use default
    std::string getString(const std::string& key, const std::string& def) const;

    // return time; if missing, throw 400
    cor::Time getTime(const std::string& key) const;
    // return time; if missing, use default
    cor::Time getTime(const std::string& key, const cor::Time& def) const;

    // return timerange; if missing, throw 400
    cor::TimeRange getTimeRange(const std::string& key) const;
    // return time; if missing, use default
    cor::TimeRange getTimeRange(const std::string& key, const cor::TimeRange& def) const;

protected:
    cor::JsonConfig mConfig;
};


}
