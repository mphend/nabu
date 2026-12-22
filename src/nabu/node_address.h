//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//

#pragma once

#include "chunk_path.h"
#include "column_name.h"
#include "version.h"

namespace nabu
{

// which on-disk format a NodeAddress refers to (see node_address.cpp)
enum class AddressKind { eInvalid, eGeneric, eDirectory };

// identifies any content-hashed node in the tree, data or metadata alike
// (see node_address.cpp)
class NodeAddress
{
public:
    NodeAddress();
    NodeAddress(const ChunkRow& path, const Version& version);
    NodeAddress(const NodeAddress& other);
    ~NodeAddress();

    std::string getLiteral() const;
    // true for the single root table: no path into the column-hash layers yet
    bool isRoot() const;

    void toJson(Json::Value& v) const;
    void fromJson(const Json::Value& v);

    // component access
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

    // same deliberate exclusion from this address's own identity as 'layer'
    // above, for the same reason -- see AddressKind's comment. Unset
    // (eInvalid) until a caller who already knows the correct value calls
    // setKind().
    AddressKind getKind() const { return mKind; }
    void setKind(AddressKind kind) { mKind = kind; }

    // which column's own tree this address sits in; empty for any
    // hash-layer node (the global root, a per-label root, or either
    // set of hash layers' own intermediate/leaf nodes -- see isDirectory()), set
    // once a caller has descended into a specific column's resolved tree.
    // Like layer/kind above, this is a construction-time hint excluded
    // from this address's own identity (getHash(), the comparison
    // operators, toJson()/fromJson()) -- but unlike them, it is also
    // required as an input wherever this node's *content* hash (its
    // Version) is computed (MetaDataMapImp::hash(), DataFile::write()),
    // because FileNamer no longer segregates files by column: without the
    // fold, two different columns' nodes with identical content -- not an
    // unusual case, e.g. two freshly-created, still-empty trees, or two
    // columns whose data happens to be byte-identical -- would collide on
    // the same Version, hence the same filename.
    const ColumnName& getColumn() const { return mColumn; }
    void setColumn(const ColumnName& column) { mColumn = column; }

    void setTimePath(const ChunkRow& tp);
    void setVersion(const Version& v);
    // create a new unique version
    void newVersion();
    void zero() { mVersion = Version(); rehash(); }

    friend bool operator >(const NodeAddress& t1, const NodeAddress& t2);
    friend bool operator >=(const NodeAddress& t1, const NodeAddress& t2);
    friend bool operator <(const NodeAddress& t1, const NodeAddress& t2);
    friend bool operator <=(const NodeAddress& t1, const NodeAddress& t2);
    friend bool operator ==(const NodeAddress& t1, const NodeAddress& t2);
    friend bool operator !=(const NodeAddress& t1, const NodeAddress& t2);

private:
    ChunkRow mTimePath;
    Version mVersion;
    size_t mLayer;
    AddressKind mKind;
    ColumnName mColumn;
    mutable uint64_t mHash;

    void rehash() const;
};

bool operator >(const NodeAddress& t1, const NodeAddress& t2);
bool operator >=(const NodeAddress& t1, const NodeAddress& t2);
bool operator <(const NodeAddress& t1, const NodeAddress& t2);
bool operator <=(const NodeAddress& t1, const NodeAddress& t2);
bool operator ==(const NodeAddress& t1, const NodeAddress& t2);
bool operator !=(const NodeAddress& t1, const NodeAddress& t2);
std::ostream& operator<<(std::ostream& os, const NodeAddress& g);

}
