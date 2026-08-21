//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//
//

#pragma once

#include <map>
#include <string>


namespace cor {


/** class StringMap : keyed map of strings with convenience methods to
 *  convert to types
 *
 */
class StringMap : public std::map<std::string, std::string>
{
public:
    StringMap();
    virtual ~StringMap();

    // insert a key/value pair in a case-insensitive manner
    virtual void insertString(const std::string& key, const std::string& value);
    virtual void insertInt(const std::string& key, int& value);
    virtual void insertBool(const std::string& key, bool& value); // zero or non-zero
    virtual void insertDouble(const std::string& key, double& value);

    // lookup of keys; throws if not found or of not expected type
    virtual std::string readString(const std::string& key) const;
    virtual int readInt(const std::string& key) const;
    virtual bool readBool(const std::string& key) const;
    virtual double readDouble(const std::string& key) const;

    // convert to string
    virtual std::string print() const;

    // convert to string representation of a JSON array of key=value strings
    // ala,
    // [ "foo=bar", "baz=goo", ... ]
    virtual std::string toQuasiJson() const;
    // insert a single "foo=bar" string
    virtual void insertQuasiJson(const std::string& item);
};

}

