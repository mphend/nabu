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

#include "time_scheme.h"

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
    bool Exists() const;
    static bool Exists(const std::string& rootDirectory);

    // locates and reads the configuration file
    void Parse();

    // create an initial configuration file; will throw if one already exits
    void Create(const UtcTimeScheme& timeScheme, const muuid::uuid& fingerprint);

    // create an initial configuration file if one does not already exist;
    // returns true if a new file is created, false otherwise
    bool TryCreate(const UtcTimeScheme& timeScheme, const muuid::uuid& fingerprint);

    // ---- configuration access

    UtcTimeScheme GetTimeScheme() const;

    muuid::uuid GetFingerprint() const;

private:
    std::string mRootDirectory;
    Json::Value mValue;

    std::string GetConfigFileName() const;

    std::string ReadString(const std::string& key) const;

};

}

