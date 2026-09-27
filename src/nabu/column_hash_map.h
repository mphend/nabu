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


/** class ColumnHashMapImp : the leaf of the column-hash resolution chain.
 *
 *  Two Chunk-keyed layers select a bucket from a ColumnId's hash, but bits
 *  of a hash are not unique -- distinct columns can land in the same
 *  bucket. This table holds the full hash of every column that resolved to
 *  this bucket, so that a lookup by full hash always finds the right
 *  column even when others collided into the same two Chunks. Persisted
 *  as a ".clm" file, in the same ASCII style as MetaDataMapImp.
 */
class ColumnHashMapImp : public std::map<cor::HashValue, Version>
{
public:
    ColumnHashMapImp();
    virtual ~ColumnHashMapImp();

    // used for persisting on local filesystem
    void persist(const std::string& filename) const;
    void persistDocument(std::string& document) const;
    void load(const std::string& filename) { loadImp(filename, false); }
    void loadDocument(const std::string& document);

    // compute the hash of the contents (for this table's own Version)
    void hash(unsigned char (*hash)[EVP_MAX_MD_SIZE]) const;

    void toJson(Json::Value& json) const;
    void fromJson(const Json::Value& json);

    // used for metadata file repair; ignores the MD5
    void loadPermissive(const std::string& filename) { loadImp(filename, true); }

    std::string print() const;

protected:
    typedef std::map<cor::HashValue, Version> Base;

    void persistDocument(std::ostream& os) const;
    void loadDocument(std::istream& is, bool permissive);
    void loadImp(const std::string& filename, bool permissive);
};

typedef std::shared_ptr<ColumnHashMapImp> ColumnHashMap;

} // end namespace
