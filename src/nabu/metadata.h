//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//

#pragma once

#include <nabu/chunk_path.h>
#include <nabu/version.h>

class MD5state_st;

namespace nabu
{

// a single metadata entry; the hierarchical path, and the version
//
//
struct MetaData
{
    MetaData(const ChunkRow& path, const Version& version);
    MetaData();
    virtual ~MetaData();

    ChunkRow mPath;
    Version mVersion;

    void MD5Update(EVP_MD_CTX* ctx) const;

    std::string print() const;

    void toJson(Json::Value& json) const;
    void fromJson(const Json::Value& json);

    bool operator==(const MetaData& other) const;
    bool operator!=(const MetaData& other) const;
};

} // end namespace

