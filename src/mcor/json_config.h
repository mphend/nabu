//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//

#pragma once

#include <json/json.h>

#include <mcor/mtime.h>


namespace cor
{

/** Class JsonConfig
 *
 */
class JsonConfig
{
public:
    JsonConfig();
    JsonConfig(const Json::Value& value);

    virtual ~JsonConfig()
    {}

    // Overwrites or adds keys
    void merge(const std::string& file);
    void merge(const Json::Value& value);
    // returns whether file was found
    bool mergeIfExists(const std::string& file);

    std::string print();

    // Convenience methods to fetch a value; will throw if value is not at
    // expected key, or is not of the expected type.

    int readInt(const std::string& key) const;
    bool readBool(const std::string& key) const;
    double readDouble(const std::string& key) const;
    std::string readString(const std::string& key) const;
    // format is %Y-%m-%d %H:%M:%S
    cor::Time readDate(const std::string& key) const;

    // return if key exists
    bool hasMember(const std::string& key) const;
    // Create a sub-configuration from JSON at given key
    JsonConfig subConfig(const std::string& key) const;
    // Get the JSON node at the key
    const Json::Value& getJson(const std::string& key) const;
    // Get the JSON at root
    const Json::Value& getJson() const;

protected:
    mutable Json::Value mImp;
};

// Convenience methods to fetch a value; will throw if value is not at
// expected key, or is not of the expected type.
int readInt(const std::string& key, const Json::Value& v);
bool readBool(const std::string& key, const Json::Value& v);
double readDouble(const std::string& key, const Json::Value& v);
std::string readString(const std::string& key, const Json::Value& v);
// format is %Y-%m-%d %H:%M:%S
cor::Time readDate(const std::string& key, const Json::Value& v);


} // end namespace
