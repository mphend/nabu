//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//

#pragma once

#include "chunk_path.h"
#include "column.h"
#include "version.h"

namespace nabu
{

class TableAddress
{
public:
    TableAddress();
    TableAddress(const ColumnId& column, const ChunkRow& path, const Version& version);
    TableAddress(const TableAddress& other);
    ~TableAddress();

    std::string getLiteral() const;
    // true for the single root table: no column resolved yet, and no path
    // into the column-hash chain either
    bool isRoot() const;

    void toJson(Json::Value& v) const;
    void fromJson(const Json::Value& v);

    // returns whether this address is the root of a brand-new database
    //bool IsBrandNewRoot() const;

    // component access
    const ColumnId& getColumn() const { return mColumn; }
    const ChunkRow& getTimePath() const { return mTimePath; }
    const Version& getVersion() const { return mVersion; }
    uint64_t getHash() const;

    // 'layer' is a hint carried alongside this address for the benefit of
    // whoever constructs a MetaDataTableImp at it (see Cache::find()/at()) --
    // it is entirely derivable from the rest of this address plus whichever
    // AddressResolver applies (see the now-removed MetaDataTableImp::layerOf()),
    // so it is deliberately NOT part of this address's identity: it plays no
    // part in getHash(), the comparison operators below, or toJson()/fromJson().
    // Unset (kInvalidLayer) until a caller who already knows the correct
    // value (e.g. one layer below a table it already holds, or a column's
    // own layerCount(0) when entering that column's tree fresh) calls
    // setLayer(); Cache::find()/at() throw if asked to construct a fresh
    // table from an address whose layer was never set.
    static constexpr size_t kInvalidLayer = (size_t) -1;
    size_t getLayer() const { return mLayer; }
    void setLayer(size_t layer) { mLayer = layer; }

    void setColumn(const ColumnId& m);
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
    ColumnId mColumn;
    ChunkRow mTimePath;
    Version mVersion;
    size_t mLayer;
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
