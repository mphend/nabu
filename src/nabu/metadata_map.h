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

    // 'depth' is this node's own layer and 'kind' its AddressKind
    // (MetaDataTableImp::getNodeAddress().getLayer()/getKind()); 'column' is
    // the owning column's name, empty for any chain-level node (see
    // NodeAddress::getColumn()) -- all three passed as plain types so this
    // header need not depend on node_address.h. See the comment above
    // persistDocument()'s definition for why a node's content is no longer
    // sufficient on its own.

    // used for persisting on local filesystem
    // written first to 'tempName' (next to 'filename' if empty), then
    // renamed into place
    void persist(const std::string& filename, size_t depth, size_t kind, const std::string& column,
                 const std::string& tempName = std::string()) const;
    void persistDocument(std::string& document, size_t depth, size_t kind, const std::string& column) const;
    void load(const std::string& filename, size_t depth, size_t kind, const std::string& column) {
        size_t d = depth; size_t k = kind; std::string c = column; loadImp(filename, d, k, c, false);
    }
    void loadDocument(const std::string& document, size_t depth, size_t kind, const std::string& column);

    // compute the hash of the contents
    void hash(unsigned char (*hash)[EVP_MAX_MD_SIZE], size_t depth, size_t kind, const std::string& column) const;

    // serialization over network
    void toJson(Json::Value& json) const;
    void fromJson(const Json::Value& json);

    // used for metadata file repair; ignores the MD5 and does not validate
    // depth/kind/column (a corrupted/misnamed file's real values may not be
    // known in advance) -- all are overwritten with whatever the file
    // actually contains, so a caller without them in hand yet (e.g. repair
    // tooling) can recover and reuse them
    void loadPermissive(const std::string& filename, size_t& depth, size_t& kind, std::string& column) {
        loadImp(filename, depth, kind, column, true);
    }

    std::string print() const;

protected:
    typedef std::map<int32_t, MetaData> Base;

    void persistDocument(std::ostream& os, size_t depth, size_t kind, const std::string& column) const;
    // see loadPermissive() above re: depth/kind/column's dual in/out role
    void loadDocument(std::istream& is, size_t& depth, size_t& kind, std::string& column, bool permissive);
    void loadImp(const std::string& filename, size_t& depth, size_t& kind, std::string& column, bool permissive);
};

typedef std::shared_ptr<MetaDataMapImp> MetaDataMap;

} // end namespace
