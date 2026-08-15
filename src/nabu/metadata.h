//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//

#ifndef GICM_NABU_METADATA_H
#define GICM_NABU_METADATA_H

#include <nabu/version.h>

class MD5state_st;

namespace nabu
{

// a single metadata entry; the hierarchical path, and the version
//
//
struct MetaData
{
    MetaData(const TimePath& path, const Version& version);
    MetaData();
    virtual ~MetaData();

    TimePath mPath;
    Version mVersion;

    void MD5Update(struct MD5state_st& ctx) const;

    std::string Print() const;

    void ToJson(Json::Value& json) const;
    void FromJson(const Json::Value& json);

    bool operator==(const MetaData& other) const;
    bool operator!=(const MetaData& other) const;
};



} // end namespace

#endif
