//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//

#pragma once

#include "chunk_path.h"
#include "metakey.h"
#include "version.h"

namespace nabu
{

class TableAddress
{
public:
    TableAddress();
    TableAddress(const MetaKey& column, const ChunkRow& path, const Version& version);
    TableAddress(const TableAddress& other);
    ~TableAddress();

    std::string getLiteral() const;
    bool isRoot() const;

    void toJson(Json::Value& v) const;
    void fromJson(const Json::Value& v);

    // returns whether this address is the root of a brand-new database
    //bool IsBrandNewRoot() const;

    // component access
    const MetaKey& getColumn() const { return mColumn; }
    const ChunkRow& getTimePath() const { return mTimePath; }
    const Version& getVersion() const { return mVersion; }
    uint64_t getHash() const;

    void setColumn(const MetaKey& m);
    void setTimePath(const ChunkRow& tp);
    void setVersion(const Version& v);
    // create a new unique version
    void newVersion();
    void zero() { mVersion = Version(); rehash(); }

    friend bool operator >(const TableAddress& t1, const TableAddress& t2);
    friend bool operator >=(const TableAddress& t1, const TableAddress& t2);
    friend bool operator <(const TableAddress& t1, const TableAddress& t2);
    friend bool operator <=(const TableAddress& t1, const TableAddress& t2);
    friend bool operator ==(const TableAddress& t1, const TableAddress& t2);
    friend bool operator !=(const TableAddress& t1, const TableAddress& t2);

private:
    MetaKey mColumn;
    ChunkRow mTimePath;
    Version mVersion;
    mutable uint64_t mHash;

    void rehash() const;
};

bool operator >(const TableAddress& t1, const TableAddress& t2);
bool operator >=(const TableAddress& t1, const TableAddress& t2);
bool operator <(const TableAddress& t1, const TableAddress& t2);
bool operator <=(const TableAddress& t1, const TableAddress& t2);
bool operator ==(const TableAddress& t1, const TableAddress& t2);
bool operator !=(const TableAddress& t1, const TableAddress& t2);
std::ostream& operator<<(std::ostream& os, const TableAddress& g);

}
