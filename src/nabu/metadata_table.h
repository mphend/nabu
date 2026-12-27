//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//
#pragma once

#include <functional>
#include <string>
#include <map>
#include <memory>
#include <set>

#include <mcor/mfile.h>
#include <mcor/timerange.h>

#include "address_resolver.h"
#include "async_status.h"
#include "column.h"
#include "column_hash_map.h"
#include "interface_types.h"
#include "chunk_path.h"
#include "garbage.h"
#include "metadata_map.h"
#include "node_address.h"
#include "version.h"


namespace nabu
{

class Database;
class MetaDataTableImp;
typedef std::shared_ptr<MetaDataTableImp> MetaDataTable;

// a Chunk-keyed table of versions of either other MetaDataTables,
// hash-keyed directory leaves, or data files themselves (see
// metadata_table.cpp for the full class overview)
class MetaDataTableImp
{
public:
    MetaDataTableImp();
    // 'address' must already carry its own layer (see NodeAddress::setLayer())
    MetaDataTableImp(const NodeAddress& address);
    virtual ~MetaDataTableImp();

    bool valid() const;

    // returns the version at 'fullPath' from wherever this table sits in
    // its tree (column-hash layers or a resolved column's time-tree).
    // 'resolver' must be the same one the whole tree was entered with --
    // this column's own resolver for a resolved column's tree, or any
    // resolver at all for the column-hash layers (see treeDepth())
    Version lookupVersion(const DatabaseImp& database, const AddressResolver& resolver, Chunk lookupKey,
                         const nabu::ChunkRow& fullPath);

    // return the extents of data for the given version
    enum Side {eEarliest, eLatest, eBoth};
    cor::TimeRange extents(const DatabaseImp& database, const Version& version, Side side);

    // ---- methods for root instances only

    // entry point mirroring the above, but starting at root (see
    // metadata_table.cpp); column's own AddressResolver is unused when
    // column's name is empty
    Version lookupVersion(const DatabaseImp& database, const ColumnName& columnName, const AddressResolver& resolver, const nabu::ChunkRow& fullPath);

    // returns columnName's own topmost time-tree version, or an invalid
    // Version if the column has never been written (see metadata_table.cpp)
    Version lookupColumn(const Database& database, const ColumnName& columnName);

    // same walk as lookupColumn(), but returning the column's full
    // directory entry (name, version, policy)
    DirectoryEntry lookupColumnEntry(const Database& database, const ColumnName& columnName);

    // collects every column reachable from this label's own column-hash
    // layers into entries. Valid only on a per-label root (isRoot())
    void rootEnumerateColumns(const Database& database, std::vector<DirectoryEntry>& entries) const;

    // returns labelName's own current head Version, or an invalid Version
    // if no such label exists. Valid only on the single global root
    Version lookupLabel(const Database& database, const std::string& labelName);

    // collects every label reachable from the label-hash layers into
    // entries. Valid only on the single global root
    void rootEnumerateLabels(const Database& database, std::vector<DirectoryEntry>& entries) const;

    // true if 'target' is this node's own address, or is found anywhere in
    // the label-hash layers reached by descending from this (which must be
    // the global root); see metadata_table.cpp
    bool globalRootReaches(const Database& database, const NodeAddress& target) const;

    // return the extents of writable data for given column. If there
    // is no data, TimeRange will be Invalid
    cor::TimeRange rootWriteExtents(DatabaseImp& database, const ColumnName& columnName, const AddressResolver& resolver);

    // commit the given changes (from an IOOperation) to metadata and
    // persist; see metadata_table.cpp
    void rootCommit(DatabaseImp& database,
                    const ColumnName& columnName, const AddressResolver& resolver,
                    const std::map<ChunkRow, Garbage::Entry>& writtenLeaves,
                    const cor::TimeRange& extent,
                    GarbageIntent& intent);

    // creates a column, with no data, in this freshly replicated root;
    // throws if it already exists
    void rootCreateColumn(DatabaseImp& database, const ColumnName& columnName, const AddressResolver& resolver,
                          GarbageIntent& intent);

    // removes an empty column's directory entry from this freshly
    // replicated root; throws if it has no entry, or still has data
    void rootRemoveColumn(DatabaseImp& database, const ColumnName& columnName, GarbageIntent& intent);

    // commits a single label's version change into the label-hash layers.
    // Valid only on the single global root (must already be a freshly
    // replicated node, exactly as rootCommit() expects of its own 'this');
    // see metadata_table.cpp
    void rootCommitLabel(DatabaseImp& database,
                         const std::string& labelName,
                         const Version& newLabelVersion,
                         const Json::Value& policy,
                         GarbageIntent& intent);

    // sets timePath to point to first data in column either before
    // (eIterateBackwards) or after (eIterateForwards) the time 'mark'
    // returns true if any data exists, false otherwise
    bool rootFind(const DatabaseImp& database,
                  ChunkRow& timePath,
                  const ColumnName& columnName, const AddressResolver& resolver,
                  IterationDirection direction,
                  const cor::Time& mark);
    // advance timePath in the positive direction in the given column
    bool rootNext(const DatabaseImp& database, ChunkRow& timePath, const ColumnName& columnName, const AddressResolver& resolver)
    {
        return rootAdvance(database, timePath, columnName, resolver, eIterateForwards);
    }
    // advance timePath in the negative direction in the given column
    bool rootPrevious(const DatabaseImp& database, ChunkRow& timePath, const ColumnName& columnName, const AddressResolver& resolver)
    {
        return rootAdvance(database, timePath, columnName, resolver, eIterateBackwards);
    }
    // advance timePath in the direction of iteration in the given column
    bool rootAdvance(const DatabaseImp& database, ChunkRow& timePath, const ColumnName& columnName, const AddressResolver& resolver, IterationDirection direction);

    // returns whether the column has ever had data committed
    bool hasColumn(const DatabaseImp& database, const ColumnName& columnName);

    // return the table one layer below this table, loading it from disk
    // if possible. If there is no such table, a new one is returned. Only
    // ever called from within a resolved column's own tree (see
    // metadata_table.cpp), never on a hash-layer node.
    MetaDataTable getTable(const Database& database,
                           const MetaData& metaData) const;
    // like the above, but for first entering a column's own tree from its
    // directory entry, where the depth is that column's own layerCount(0)
    // rather than one layer below an already-held table
    MetaDataTable getTable(const Database& database,
                           const ColumnName& columnName, const AddressResolver& resolver,
                           const MetaData& metaData) const;

    struct VersionPair
    {
        Version mOld;
        Version mNew;
    };
    typedef std::map<NodeAddress, VersionPair> TouchedMetaDataMap;
    // Update metadata for the given written leaf and its version.
    // 'touched' map is keyed by layer number to visit the deepest
    // metadata first for interruption safety
    void commit(const DatabaseImp& database,
                const ChunkRow& writtenLeaf,
                const Version& leafVersion,
                std::map<size_t, TouchedMetaDataMap>& touched);
    // remove metadata for given leafs; returns number of leafs removed
    size_t remove(const DatabaseImp& database,
                  const ChunkRow& erasedLeaf,
                  std::map<size_t, TouchedMetaDataMap>& touched,
                  std::set<Garbage::Entry>& removedFiles);

    // initialize a timePath by finding the given item at start; index into
    // ChunkRow start is passed in for efficiency (so to not have to manipulate it).
    // 'resolver' must be this column's own resolver -- unlike the other
    // instance methods here, this one still needs it directly (lastChunk(),
    // setToLast()), not just to feed getTable().
    bool find(const DatabaseImp& database,
              const AddressResolver& resolver,
              ChunkRow& timePathReversed,
              size_t index,
              IterationDirection direction,
              const ChunkRow& start) const;

    // advance timePath to either the next or previous valid value
    bool advance(const DatabaseImp& database, ChunkRow& timePath, size_t index, IterationDirection direction) const;

    void printAll(const DatabaseImp& database, std::ostream& os, unsigned indent = 0);

    size_t size() const;
    // descends tree to compute total size from this node down; for root,
    // use rootTotalSize() to also cover every known column's own tree
    // (see metadata_table.cpp)
    size_t totalSize(const DatabaseImp& database);
    // mirrors totalSize(), but for walking a set of hash layers
    size_t hashLayerTotalSize(const DatabaseImp& database);
    // like totalSize(), but also walks each column in columnTable (resolved
    // via lookupColumn()) into its own time-tree -- the only way to reach
    // per-column data from root, since the .clm leaf alone cannot
    size_t rootTotalSize(const DatabaseImp& database);
    size_t empty() const;

    // save this object to a file
    // records this node as new in 'intent', then writes it
    void persist(const Database& database, GarbageIntent& intent);
    // loads this object; returns true if successful, false if this metadata does
    // not exist
    bool load(const Database& database);

    void fromJson(const Json::Value& root);
    void toJson(Json::Value& root) const;
    void loadDocument(const std::string& document);
    void saveDocument(std::string& document) const;

    std::string getLiteral() const { return getNodeAddress().getLiteral(); }

    const ChunkRow& getPath() const { return mNodeAddress.getTimePath(); }
    const NodeAddress& getNodeAddress() const { return mNodeAddress; }

    MetaDataTableImp* replicate();

    // true only for the single, fixed entry point of the column-hash layers
    virtual bool isRoot() const { return mNodeAddress.isRoot(); }
    // true for a time-tree table one level above the actual data files --
    // only ever evaluated within a resolved column's own tree (see the
    // class comment); a walk of hash layers never calls this
    virtual bool isLeaf() const { return mNodeAddress.getLayer() == 1; }
    // true at the hash-keyed leaf of either set of hash layers -- the only place
    // mDirectory (rather than mMetaDataMap) holds this node's contents
    bool isDirectory() const { return mNodeAddress.getKind() == AddressKind::eDirectory; }

    // Walks each column in this root's own column directory into its
    // time-tree and deletes it too, if unused.
    // Valid only on root MetaDataTable
    size_t rootDeleteUnused(DatabaseImp& database, GarbageCheck& check);

    // each column in this root's own column directory has its time-tree
    // synced too -- the column-hash layers' own sync (below) cannot reach
    // per-column data on its own (see totalSize())
    CopyStats rootPullUniqueNodes(const Database& source,
                                  DatabaseImp& destination);
    CopyStats pullUniqueNodes(const Database& source,
                              DatabaseImp& destination);
    // mirrors pullUniqueNodes(), but for walking a set of hash layers (see the
    // class comment) rather than a resolved column's own tree
    CopyStats hashLayerPullUniqueNodes(const Database& source,
                              DatabaseImp& destination);

    CopyStats rootPushUniqueNodes(const DatabaseImp& source,
                              Database& destination);
    CopyStats pushUniqueNodes(const DatabaseImp& source,
                              Database& destination);
    // mirrors pushUniqueNodes(), but for walking a set of hash layers
    CopyStats hashLayerPushUniqueNodes(const DatabaseImp& source,
                              Database& destination);

    // count the number of missing files referenced by this table and its
    // children; the number could be higher, since once metadata is corrupted,
    // all bets are off. Each column in this root's own column directory
    // has its time-tree checked too (see totalSize())
    void rootCountMissing(const DatabaseImp& database, AsyncStatus& stats);
    void countMissing(const DatabaseImp& database, AsyncStatus& stats);
    // mirrors countMissing(), but for walking a set of hash layers
    void hashLayerCountMissing(const DatabaseImp& database, AsyncStatus& stats);

    // compute the hash of the table
    void hash(Version& version) const;

    // compute the hash of the table and set the version to it
    void hashVersion();

protected:
    // There is no mutex or other synchronization for the data of this
    // class. See .cpp file for details.
    //

    // the address of this table
    NodeAddress mNodeAddress;

    // This is called by rootDeleteUnused, and iterates contents and delete any
    // node not otherwise in use in the database.
    // Returns number of nodes removed. Stops at a directory leaf without
    // descending into any column's own tree
    size_t deleteUnused(DatabaseImp& database, GarbageCheck& check);
    // mirrors deleteUnused(), but for walking a set of hash layers
    size_t hashLayerDeleteUnused(DatabaseImp& database, GarbageCheck& check);

    // walks the column-hash layers to 'columnName''s directory leaf,
    // applies 'edit' to it, and re-persists the layers up to root
    void updateColumnEntry(DatabaseImp& database,
                           const ColumnName& columnName,
                           GarbageIntent& intent,
                           const std::function<void(DirectoryImp&, const cor::HashValue&)>& edit);
    // re-persists the hash layers replicated below this node, leaf last
    // in 'holders', each reached from its parent by the same index of 'keys'
    void commitHashLayers(DatabaseImp& database,
                          const std::vector<MetaDataTable>& holders,
                          const std::vector<Version>& oldVersions,
                          const std::vector<Chunk>& keys,
                          GarbageIntent& intent);

    // recursive worker for rootEnumerateColumns(); no isRoot() check, so
    // it can be called on any node of the column-hash layers.
    // 'skipCollected' skips child tables that no longer exist instead of
    // throwing, for garbage collector walks.
    void enumerateColumns(const Database& database, std::vector<DirectoryEntry>& entries,
                          bool skipCollected = false) const;

    // recursive worker for rootEnumerateLabels(); no isRoot() check, so it
    // can be called on any node of the label-hash layers
    void enumerateLabels(const Database& database, std::vector<DirectoryEntry>& entries) const;

    // number of layers in whichever tree this table belongs to; 'resolver'
    // must be this column's own resolver (ignored for the column-hash layers,
    // whose depth is fixed -- see AddressResolver::columnHashDepth())
    size_t treeDepth(const AddressResolver& resolver) const;

    // some semantics on layers to avoid confusion
    size_t layerOfThis() const { return mNodeAddress.getLayer(); }
    size_t layerAddressed() const { return mNodeAddress.getLayer() - 1; }

    // metadata contents: mMetaDataMap for every node except a hash-layer
    // leaf (isDirectory()), which uses mDirectory instead
    MetaDataMap mMetaDataMap;
    Directory mDirectory;
};

} // end namespace
