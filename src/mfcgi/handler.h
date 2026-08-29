//
// handler.h : wrapper for FastCGI interface to web server
//
//
//
#pragma once

#include <map>
#include <string>

#include <mcor/mtime.h>
#include <mcor/timerange.h>

#include "request.h"
#include "url_matcher.h"

namespace fcgi {


/** Class ParameterMap : map of key=value parameters from the
 *  URI, plus convenience methods to access common types
 *
 *  Note that this part of the URI (the query) is case SENSITIVE.
 *
 */
class ParameterMap : public std::map<std::string, std::string>
{
public:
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
    // return timerange; if missing, use default
    cor::TimeRange getTimeRange(const std::string& key, const cor::TimeRange& def) const;

    // return Json; if missing, throw 400
    Json::Value getJson(const std::string& key) const;
    // return Json; if missing, use default
    Json::Value getJson(const std::string& key, const Json::Value& def) const;
};


/** class Handler : a callback for a URL pattern
 *
 *  Subclasses are responsible for generating the entire response.
 *
 *  Ex:
 *      fcgi::Header responseHeader;
        responseHeader.Set("content-Type", "text/plain");
        responseHeader.print(request.getWriter()); // output header first

        std::string s = "Hello, World";
        request.getWriter().Write(s.c_str(), s.size()); // output remainder
 *
 *
 */
class Handler
{
public:
    // descriptiveName is for debug purposes only
    Handler(const std::string& descriptiveName) : mDescriptiveName(descriptiveName)
    {}
    virtual ~Handler()
    {}

    // keyedFields is a map of URL components that were matched via
    // wildcard. Keys are lower-case only.
    // parameters is the map of URL query parameters
    virtual void process(Request& request,
                         const KeyedFieldMap& keyedFields,
                         const ParameterMap& parameters) = 0;

    // produce a log-type entry about this request
    virtual std::string debugString([[maybe_unused]] Request& request,
                            [[maybe_unused]] const KeyedFieldMap& keyedFields,
                            [[maybe_unused]] const ParameterMap& parameters)
    {
        return mDescriptiveName;
    }

    std::string description() const { return mDescriptiveName; }

protected:
    const std::string mDescriptiveName;
};


}
