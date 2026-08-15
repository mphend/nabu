//
// json_parameters.h : convenient parsing of message body (JSON) into simple
//      and common argument types (int, bool, etc.)
//
//
//
#ifndef GICM_FCGI_JSON_PARAMETERS_H
#define GICM_FCGI_JSON_PARAMETERS_H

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
    bool GetBool(const std::string& key) const;
    // return bool; if missing, use default
    bool GetBool(const std::string& key, bool def) const;

    // return integer; if missing, throw 400
    int GetInteger(const std::string& key) const;
    // return bool; if missing, use default
    int GetInteger(const std::string& key, int def) const;

    // return string; if missing, throw 400
    std::string GetString(const std::string& key) const;
    // return string; if missing, use default
    std::string GetString(const std::string& key, const std::string& def) const;

    // return time; if missing, throw 400
    cor::Time GetTime(const std::string& key) const;
    // return time; if missing, use default
    cor::Time GetTime(const std::string& key, const cor::Time& def) const;

    // return timerange; if missing, throw 400
    cor::TimeRange GetTimeRange(const std::string& key) const;
    // return time; if missing, use default
    cor::TimeRange GetTimeRange(const std::string& key, const cor::TimeRange& def) const;

protected:
    cor::JsonConfig mConfig;
};


}

#endif
