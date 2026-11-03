//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//

#pragma once

#include <fstream>
#include <string>
#include <map>
#include <memory>

#include "chunk_path.h"
#include "filenamer.h"
#include "metadata.h"


namespace nabu
{


/** Metadata keyed by Chunk, with file based persistence.
 *
 *  Keyed by int32_t rather than Chunk (uint32_t) itself: every entry's key
 *  is a Chunk value produced by AddressResolver -- ordinary small
 *  non-negative numbers for every layer except the coarsest one, which can
 *  be negative (any moment before the resolver's origin) and is stored via
 *  twos-complement truncation to Chunk's 32 bits. MetaDataTableImp::
 *  advance() relies on this map's own key ordering to mean chronological
 *  order (lower_bound()/upper_bound()/++/--); unsigned comparison of that
 *  truncated value sorts every negative-origin key after every positive
 *  one, backwards from chronological order, right at the one place it
 *  would matter (crossing the origin). Signed comparison of the identical
 *  bits sorts correctly on both sides of that boundary, and is a no-op for
 *  every other (always small, non-negative) layer.
 */
class MetaDataMapImp : public std::map<int32_t, MetaData>
{
public:
    MetaDataMapImp();
    virtual ~MetaDataMapImp();

    // used for persisting on local filesystem
    void persist(const std::string& filename) const;
    void persistDocument(std::string& document) const;
    void load(const std::string& filename) { loadImp(filename, false); }
    void loadDocument(const std::string& document);

    // compute the hash of the contents
    void hash(unsigned char (*hash)[EVP_MAX_MD_SIZE]) const;

    // serialization over network
    void toJson(Json::Value& json) const;
    void fromJson(const Json::Value& json);

    // used for metadata file repair; ignores the MD5
    void loadPermissive(const std::string& filename)  { loadImp(filename, true); }

    std::string print() const;

protected:
    typedef std::map<int32_t, MetaData> Base;

    void persistDocument(std::ostream& os) const;
    void loadDocument(std::istream& is, bool permissive);
    void loadImp(const std::string& filename, bool permissive);
};

typedef std::shared_ptr<MetaDataMapImp> MetaDataMap;

} // end namespace
