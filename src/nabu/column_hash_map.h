//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//

#pragma once

#include <map>
#include <memory>
#include <string>

#include <json/json.h>
#include <mcor/hash_md5.h>

#include "version.h"

namespace nabu
{


/** struct DirectoryEntry : one named entity's record, as stored at a
 *  hash-keyed directory leaf -- the tree's own record of a column or a
 *  label, replacing the old on-disk ColumnTable JSON glob (for columns)
 *  and the per-label .head symlink (for labels) as source of truth.
 *  'mPolicy' is opaque JSON the tree itself never interprets: a column's
 *  AddressResolver scheme, or a label's branch-vs-tag type. Fixed at
 *  mName's first commit and never changed afterward.
 */
struct DirectoryEntry
{
    std::string mName;
    Version mVersion;
    Json::Value mPolicy;

    void toJson(Json::Value& json) const;
    void fromJson(const Json::Value& json);
};


/** class DirectoryImp : the leaf of either hash-resolution chain (see
 *  MetaDataTableImp::isDirectory()) -- the column-hash chain's leaf (one
 *  per label, enumerating that label's columns) and the label-hash
 *  chain's leaf (the single one, enumerating the database's labels) share
 *  this one format, now that both are just named entities distinguished
 *  only by an opaque policy blob.
 *
 *  Two Chunk-keyed layers select a bucket from a hash, but bits of a hash
 *  are not unique -- distinct names can land in the same bucket. This
 *  table holds the full hash of every name that resolved to this bucket,
 *  so that a lookup by full hash always finds the right one even when
 *  others collided into the same two Chunks. Persisted in the same ASCII
 *  style as MetaDataMapImp.
 */
class DirectoryImp : public std::map<cor::HashValue, DirectoryEntry>
{
public:
    DirectoryImp();
    virtual ~DirectoryImp();

    // 'depth'/'kind' are this node's own layer and AddressKind
    // (MetaDataTableImp::getNodeAddress().getLayer()/getKind(), passed as
    // plain size_t so this header need not depend on node_address.h),
    // folded into the content hash and persisted checksum -- see the
    // comment above MetaDataMapImp::hash()'s definition for why.

    // written first to 'tempName' (next to 'filename' if empty), then
    // renamed into place
    void persist(const std::string& filename, size_t depth, size_t kind,
                 const std::string& tempName = std::string()) const;
    void persistDocument(std::string& document, size_t depth, size_t kind) const;
    void load(const std::string& filename, size_t depth, size_t kind) {
        size_t d = depth; size_t k = kind; loadImp(filename, d, k, false);
    }
    void loadDocument(const std::string& document, size_t depth, size_t kind);

    // compute the hash of the contents (for this table's own Version)
    void hash(unsigned char (*hash)[EVP_MAX_MD_SIZE], size_t depth, size_t kind) const;

    void toJson(Json::Value& json) const;
    void fromJson(const Json::Value& json);

    // used for metadata file repair; ignores the MD5 and does not
    // validate depth/kind -- see MetaDataMapImp::loadPermissive()'s comment
    void loadPermissive(const std::string& filename, size_t& depth, size_t& kind) {
        loadImp(filename, depth, kind, true);
    }

    std::string print() const;

protected:
    typedef std::map<cor::HashValue, DirectoryEntry> Base;

    void persistDocument(std::ostream& os, size_t depth, size_t kind) const;
    void loadDocument(std::istream& is, size_t& depth, size_t& kind, bool permissive);
    void loadImp(const std::string& filename, size_t& depth, size_t& kind, bool permissive);
};

typedef std::shared_ptr<DirectoryImp> Directory;

} // end namespace
