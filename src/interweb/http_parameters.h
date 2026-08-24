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


/** Class ParameterMap : map of key=value parameters embedded in URL
 *
 */
class ParameterMap : private std::map<std::string, std::string>
{
public:
    void setBool(const std::string& key, bool b);
    void setInteger(const std::string& key, int i);
    void setString(const std::string& key, const std::string& value);
    // encodes using setJson
    void setTime(const std::string& key, const cor::Time& t);
    // encodes using setJson
    void setTimeRange(const std::string& key, const cor::TimeRange& tr);
    // this base64 encodes the JSON into a string
    void setJson(const std::string& key, const Json::Value& v);

    std::string print() const;

    // encode the parameters into a URL with the given base
    std::string buildURI(const std::string& baseUrl) const;
};


} // end namespace
