//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//

#pragma once

#include <string>

#include <json/value.h>

#include <mcor/muuid.h>

#include "address_resolver.h"

namespace nabu {

/** Class Config
 *      The configuration of the database data. This is only things like the radix scheme
 *      and the fingerprint to relate two instances, stuff that is part of how Nabu works.
 *      Most things are either part of the data store itself (like column names), or part
 *      of the server (like timeout policies).
 *
 */


class Config
{
public:
    Config(const std::string& rootDirectory);
    ~Config();

    // returns whether a config appears to exist or not
    bool exists() const;
    static bool exists(const std::string& rootDirectory);

    // locates and reads the configuration file
    void parse();

    // create an initial configuration file; will throw if one already exits
    void create(const AddressResolver& addressResolver, const muuid::uuid& fingerprint);

    // create an initial configuration file if one does not already exist;
    // returns true if a new file is created, false otherwise
    bool tryCreate(const AddressResolver& addressResolver, const muuid::uuid& fingerprint);

    // ---- configuration access

    AddressResolver getAddressResolver() const;

    muuid::uuid getFingerprint() const;

private:
    std::string mRootDirectory;
    Json::Value mValue;

    std::string getConfigFileName() const;

    std::string readString(const std::string& key) const;

};

}

