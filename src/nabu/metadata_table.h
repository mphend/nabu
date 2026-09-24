//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//
#pragma once

#include <string>
#include <map>
#include <memory>
#include <set>

#include <mcor/mfile.h>
#include <mcor/timerange.h>

#include "address_resolver.h"
#include "async_status.h"
#include "interface_types.h"
#include "chunk_path.h"
#include "garbage.h"
#include "metadata_map.h"
#include "metakey.h"
#include "table_address.h"
#include "version.h"


namespace nabu
{

class Database;

/** class MetaDataTableImp : a MetaKey (time path or column name) keyed table of versions
 *  of either other MetaDataTables or data files themselves.
 *
 */
class MetaDataTableImp
{
public:
    MetaDataTableImp();
    MetaDataTableImp(const AddressResolver& addressResolver,
                     const TableAddress& address,
                     size_t layer);
    virtual ~MetaDataTableImp();

    bool valid() const { return (bool)mMetaDataMap; }

    // returns the version for entry at path
    // 'lookupKey' is for this object
    // 'fullPath' is the full time path of the data requested
    Version lookupVersion(const DatabaseImp& database, const MetaKey& lookupKey, const nabu::ChunkRow& fullPath);

    // return the extents of data for the given version
    enum Side {eEarliest, eLatest, eBoth};
    cor::TimeRange extents(const DatabaseImp& database, const Version& version, Side side);

    // ---- methods for root instances only

    // return the extents of writable data for given column. If there
    // is no data, TimeRange will be Invalid
    cor::TimeRange rootWriteExtents(DatabaseImp& database, const MetaKey& column);

    // commit the given changes (from an IOOperation) to metadata and persist
    void rootCommit(DatabaseImp& database,
                    const MetaKey& column,
                    const std::map<ChunkRow, Garbage::Entry>& writtenLeaves,
                    const cor::TimeRange& extent);

    // sets timePath to point to first data in column either before
    // (eIterateBackwards) or after (eIterateForwards) the time 'mark'
    // returns true if any data exists, false otherwise
    bool rootFind(const DatabaseImp& database,
                  ChunkRow& timePath,
                  const MetaKey& column,
                  IterationDirection direction,
                  const cor::Time& mark) const;
    bool rootNext(const DatabaseImp& database, ChunkRow& timePath, const MetaKey& column) const
    {
        return rootAdvance(database, timePath, column, eIterateForwards);
    }
    bool rootPrevious(const DatabaseImp& database, ChunkRow& timePath, const MetaKey& column) const
    {
        return rootAdvance(database, timePath, column, eIterateBackwards);
    }
    bool rootAdvance(const DatabaseImp& database, ChunkRow& timePath, const MetaKey& column, IterationDirection direction) const;

    // returns the columns, if any, under column, which must be address-type
    // metakey.
    void rootgetColumns(const MetaKey& column, std::vector<MetaKey>& columns);

    // returns whether the column exists
    bool hasColumn(const MetaKey& column) const;

    // return the table at the given column and metadata table, loading it from
    // disk if possible. If there is no such table, a new one is returned.
    std::shared_ptr<MetaDataTableImp> getTable(const Database& database,
                                               const MetaKey& column,
                                               const MetaData& metaData) const;

    struct VersionPair
    {
        Version mOld;
        Version mNew;
    };
    typedef std::map<TableAddress, VersionPair> TouchedMetaDataMap;
    // Update metadata for the given written leaf and its version.
    // 'touched' map is keyed by layer number to visit the deepest
    // metadata first for interruption safety
    void commit(const DatabaseImp& database,
                const MetaKey& column,
                const ChunkRow& writtenLeaf,
                const Version& leafVersion,
                std::map<size_t, TouchedMetaDataMap>& touched);
    // remove metadata for given leafs; returns number of leafs removed
    size_t remove(const DatabaseImp& database,
                  const MetaKey& column,
                  const ChunkRow& erasedLeaf,
                  std::map<size_t, TouchedMetaDataMap>& touched,
                  std::set<Garbage::Entry>& removedFiles);

    // initialize a timePath by finding the given item at start; index into
    // ChunkRow start is passed in for efficiency (so to not have to manipulate it)
    bool find(const DatabaseImp& database,
              ChunkRow& timePathReversed,
              size_t index,
              IterationDirection direction,
              const ChunkRow& start) const;

    // advance timePath to either the next or previous valid value
    bool advance(const DatabaseImp& database, ChunkRow& timePath, size_t index, IterationDirection direction) const;

    void printAll(const DatabaseImp& database, std::ostream& os, unsigned indent = 0);

    size_t size() const { return mMetaDataMap->size(); }
    // descends tree to compute total size from this node down
    size_t totalSize(const DatabaseImp& database);
    size_t empty() const { return mMetaDataMap->empty(); }

    // save this object to a file
    void persist(const Database& database);
    // loads this object; returns true if successful, false if this metadata does
    // not exist
    bool load(const Database& database);

    void fromJson(const Json::Value& root);
    void toJson(Json::Value& root) const;
    void loadDocument(const std::string& document);
    void saveDocument(std::string& document) const;

    std::string getLiteral() const { return getTableAddress().getLiteral(); }

    const ChunkRow& getPath() const { return mTableAddress.getTimePath(); }
    const MetaKey& getColumn() const { return mTableAddress.getColumn(); }
    const TableAddress& getTableAddress() const { return mTableAddress; }

    MetaDataTableImp* replicate();

    // return whether this is a root or not
    virtual bool isRoot() const { return mIsRoot; }
    virtual bool isLeaf() const { return mLayer == 1; }

    // iterate contents and delete any node not otherwise in use in the database;
    // returns number of nodes removed
    size_t deleteUnused(DatabaseImp& database);

    CopyStats rootPullUniqueNodes(const Database& source,
                                  DatabaseImp& destination);
    CopyStats pullUniqueNodes(const Database& source,
                              DatabaseImp& destination);

    CopyStats rootPushUniqueNodes(const DatabaseImp& source,
                              Database& destination);
    CopyStats pushUniqueNodes(const DatabaseImp& source,
                              Database& destination);

    // count the number of missing files referenced by this table and its
    // children; the number could be higher, since once metadata is corrupted,
    // all bets are off.
    void rootCountMissing(const DatabaseImp& database, AsyncStatus& stats);
    void countMissing(const DatabaseImp& database, AsyncStatus& stats);

    // compute the hash of the table
    void hash(Version& version) const;

    // compute the hash of the table and set the version to it
    void hashVersion();

    // returns the metadata layer addressed by tableAddress (root is highest);
    // used by Cache to determine the layer of a freshly-loaded table
    static size_t layerOf(const AddressResolver& addressResolver, const TableAddress& tableAddress);

protected:
    // There is no mutex or other synchronization for the data of this
    // class. See .cpp file for details.
    AddressResolver mAddressResolver;
    TableAddress mTableAddress;

    // layer of this object itself
    size_t mLayer;
    bool mIsRoot; // is a root
    size_t getNumberOfLayers() const;

    // some semantics on layers to avoid confusion
    size_t layerOfThis() const { return mLayer; }
    size_t layerAddressed() const { return mLayer - 1; }

    // metadata contents
    MetaDataMap mMetaDataMap;
};

typedef std::shared_ptr<MetaDataTableImp> MetaDataTable;

} // end namespace
