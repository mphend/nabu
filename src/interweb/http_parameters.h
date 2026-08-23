//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//

#pragma once

#include <map>
#include <string>

#include <json/value.h>
#include <mcor/mtime.h>
#include <mcor/timerange.h>


namespace http {


/** Class ParameterMap : map of key=value parameters
 *
 */
class ParameterMap : private std::map<std::string, std::string>
{
public:
    void SetBool(const std::string& key, bool b);
    void SetInteger(const std::string& key, int i);
    void SetString(const std::string& key, const std::string& value);
    // encodes using setJson
    void SetTime(const std::string& key, const cor::Time& t);
    // encodes using setJson
    void SetTimeRange(const std::string& key, const cor::TimeRange& tr);
    // this base64 encodes the JSON into a string
    void setJson(const std::string& key, const Json::Value& v);

    std::string print() const;

    // encode the parameters into a URL with the given base
    std::string BuildURI(const std::string& baseUrl) const;
};


} // end namespace
