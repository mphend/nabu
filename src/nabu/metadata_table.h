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
#include "column.h"
#include "column_hash_map.h"
#include "interface_types.h"
#include "chunk_path.h"
#include "garbage.h"
#include "metadata_map.h"
#include "table_address.h"
#include "version.h"


namespace nabu
{

class Database;
class MetaDataTableImp;
typedef std::shared_ptr<MetaDataTableImp> MetaDataTable;

/** class MetaDataTableImp : a Chunk-keyed table of versions of either other
 *  MetaDataTables, ".clm"-style hash tables, or data files themselves.
 *
 *  Every node belongs to one of three chains, distinguished by
 *  getTableAddress().getColumn() and, within the empty-column case, by
 *  layer (see isLabelHashLeaf()/isColumnHashLeaf()):
 *
 *   - the label-hash chain (column empty, layer in
 *     [AddressResolver::labelHashLeafLayer(), AddressResolver::globalRootLayer()]):
 *     the single global root (DatabaseImp::updateGlobalRoot()), and
 *     labelChainDepth() Chunk-keyed layers below it, selecting a bucket
 *     from a label name's hash. Deliberately placed one layer above the
 *     column-hash chain's own root layer (not contiguous with it) so a
 *     per-label root and a label-hash leaf, both empty-column, are never
 *     confused. The deepest layer (isLabelHashLeaf()) is a hash-keyed leaf
 *     (mColumnHashMap, reused -- see below) keyed by the full hash of the
 *     name; its entries hold the Version of that label's own root (the
 *     top of the column-hash chain below).
 *   - the column-hash chain (column empty, layer in
 *     [0, AddressResolver::columnChainDepth()]):
 *     a label's own root, and columnChainDepth() Chunk-keyed layers below
 *     it, selecting a bucket from a ColumnId's hash. This root is the
 *     single, fixed entry point for every per-label lookup (the only
 *     meaning of TableAddress::isRoot()/MetaDataTableImp::isRoot()). The
 *     deepest layer (isColumnHashLeaf()) is a ".clm" file (mColumnHashMap)
 *     keyed by the full hash, so that distinct columns colliding on the
 *     same Chunk path are still told apart; its entries hold the Version
 *     of that column's own topmost time-tree table.
 *   - an ordinary tree table (column is a resolved ColumnId):
 *     Chunk-keyed exactly as before, down to isLeaf() (whose entries
 *     address DataFiles rather than further tables). The table at the top
 *     of this chain (getTableAddress().getLayer() == that column's own
 *     AddressResolver::layerCount(0)) is reached via the Version held in a
 *     ".clm" leaf entry -- it is not otherwise special.
 *
 *  mColumnHashMap holds this node's contents at either hash chain's leaf
 *  (isHashLeaf()) -- the same HashValue->Version shape serves both; only
 *  mMetaDataMap's Chunk-keyed entries differ in meaning between the three
 *  chains, never its format.
 */
class MetaDataTableImp
{
public:
    MetaDataTableImp();
    // 'address' must already carry its own layer (see TableAddress::setLayer())
    MetaDataTableImp(const TableAddress& address);
    virtual ~MetaDataTableImp();

    bool valid() const;

    // returns the version at 'fullPath' from wherever this table sits in
    // its chain (column-hash chain or a resolved column's time-tree).
    // 'resolver' must be the same one the whole chain was entered with --
    // this column's own resolver for a resolved column's tree, or any
    // resolver at all for the column-hash chain (see chainDepth())
    Version lookupVersion(const DatabaseImp& database, const AddressResolver& resolver, Chunk lookupKey,
                         const nabu::ChunkRow& fullPath);

    // return the extents of data for the given version
    enum Side {eEarliest, eLatest, eBoth};
    cor::TimeRange extents(const DatabaseImp& database, const Version& version, Side side);

    // ---- methods for root instances only

    // entry point mirroring the above, but starting at root: resolves
    // 'column' (if not empty) via the column-hash chain first. Used by
    // garbage-collection/sync code that only has a bare TableAddress to
    // check for reachability. column's own AddressResolver is unused when
    // column.getId() is empty.
    Version lookupVersion(const DatabaseImp& database, const Column& column, const nabu::ChunkRow& fullPath);

    // resolves columnId through the column-hash chain down to the ".clm"
    // leaf, returning the Version of that column's own topmost time-tree
    // table, or an invalid Version if the column has never been written.
    // Takes the general Database interface (rather than DatabaseImp) since
    // this is also used to resolve a column on a possibly-remote source
    // during sync.
    Version lookupColumn(const Database& database, const ColumnId& columnId);

    // resolves labelName through the label-hash chain (the database-wide
    // chain one level above columnChainDepth()) down to its hash-keyed
    // leaf, returning that label's own current head Version, or an
    // invalid Version if no such label exists. Valid only on the single
    // global root (see DatabaseImp::updateGlobalRoot()).
    Version lookupLabel(const Database& database, const std::string& labelName);

    // true if 'target' is this node's own address, or is found anywhere
    // in the label-hash chain reached by descending from this (which must
    // be the global root). Deliberately narrow -- just this one small,
    // fixed-shape chain, not a full reachability walk through every
    // label's own tree into it (that is M7's job) -- used only to keep
    // DatabaseImp::versionInUse()/cleanOrphans() from treating the global
    // root's own files as unreachable.
    bool globalRootReaches(const Database& database, const TableAddress& target) const;

    // return the extents of writable data for given column. If there
    // is no data, TimeRange will be Invalid
    cor::TimeRange rootWriteExtents(DatabaseImp& database, const Column& column);

    // commit the given changes (from an IOOperation) to metadata and persist.
    // column's own resolver becomes this column's resolver if it does not
    // already exist (ignored for an existing column, whose own
    // previously-established resolver -- loaded via columnTop -- is used
    // instead)
    void rootCommit(DatabaseImp& database,
                    const Column& column,
                    const std::map<ChunkRow, Garbage::Entry>& writtenLeaves,
                    const cor::TimeRange& extent);

    // commits a single label's version change into the label-hash chain.
    // Valid only on the single global root (must already be a freshly
    // replicated node, exactly as rootCommit() expects of its own 'this').
    // Mirrors rootCommit()'s column-hash-chain-update block one layer up:
    // walks root -> intermediate Chunk layer(s) -> hash-keyed leaf, and
    // updates (or, if newLabelVersion is invalid, erases -- supporting
    // label deletion) the leaf entry for labelName, propagating the
    // hashed/persisted version of each touched node back up. Like
    // rootCommit(), it does not hash/persist 'this' (the root) itself --
    // that is the caller's job (see DatabaseImp::updateGlobalRoot()).
    void rootCommitLabel(DatabaseImp& database,
                         const std::string& labelName,
                         const Version& newLabelVersion);

    // sets timePath to point to first data in column either before
    // (eIterateBackwards) or after (eIterateForwards) the time 'mark'
    // returns true if any data exists, false otherwise
    bool rootFind(const DatabaseImp& database,
                  ChunkRow& timePath,
                  const Column& column,
                  IterationDirection direction,
                  const cor::Time& mark);
    // advance timePath in the positive direction in the given column
    bool rootNext(const DatabaseImp& database, ChunkRow& timePath, const Column& column)
    {
        return rootAdvance(database, timePath, column, eIterateForwards);
    }
    // advance timePath in the negative direction in the given column
    bool rootPrevious(const DatabaseImp& database, ChunkRow& timePath, const Column& column)
    {
        return rootAdvance(database, timePath, column, eIterateBackwards);
    }
    // advance timePath in the direction of iteration in the given column
    bool rootAdvance(const DatabaseImp& database, ChunkRow& timePath, const Column& column, IterationDirection direction);

    // returns whether the column has ever had data committed
    bool hasColumn(const DatabaseImp& database, const ColumnId& column);

    // return the table at the given column and metadata table, loading it from
    // disk if possible. If there is no such table, a new one is returned.
    // This overload is for ordinary descent within an already-entered chain:
    // the child is always exactly one layer below this table, so no
    // AddressResolver is needed to determine it. The overload below takes a
    // Column instead, needed when first entering a column's own tree from
    // root, where the depth is that column's own layerCount(0).
    MetaDataTable getTable(const Database& database,
                           const ColumnId& column,
                           const MetaData& metaData) const;
    MetaDataTable getTable(const Database& database,
                           const Column& column,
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
    // instance methods here, this one still needs it directly (periodAt(),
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
    // descends tree to compute total size from this node down. For root,
    // this only covers the column-hash chain itself (root, its Chunk
    // layer(s), the .clm leaf) -- a .clm leaf's entries are hash -> Version
    // only, so there is no column identity to descend further with here;
    // use rootTotalSize() to also cover every known column's own tree.
    size_t totalSize(const DatabaseImp& database);
    // like totalSize(), but also walks each column in columnTable (resolved
    // via lookupColumn()) into its own time-tree -- the only way to reach
    // per-column data from root, since the .clm leaf alone cannot
    size_t rootTotalSize(const DatabaseImp& database, const ColumnTable& columnTable);
    size_t empty() const;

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
    const ColumnId& getColumn() const { return mTableAddress.getColumn(); }
    const TableAddress& getTableAddress() const { return mTableAddress; }

    MetaDataTableImp* replicate();

    // true only for the single, fixed entry point of the column-hash chain
    virtual bool isRoot() const { return mTableAddress.isRoot(); }
    // true for a time-tree table one level above the actual data files
    virtual bool isLeaf() const { return !isColumnChain() && (mTableAddress.getLayer() == 1); }
    // true anywhere in either hash chain (column-hash or label-hash),
    // as opposed to a resolved column's own tree
    bool isColumnChain() const { return mTableAddress.getColumn().empty(); }
    // true for the full-hash-keyed ".clm" leaf of the column-hash chain
    bool isColumnHashLeaf() const { return isColumnChain() && (mTableAddress.getLayer() == 0); }
    // true for the full-hash-keyed leaf of the label-hash chain -- the
    // database-wide chain whose layer sits one above columnChainDepth()
    // (see AddressResolver::labelHashLeafLayer() for why: so a per-label
    // root is never confused with a label-hash leaf despite both having
    // an empty column)
    bool isLabelHashLeaf() const {
        return isColumnChain() && (mTableAddress.getLayer() == AddressResolver::labelHashLeafLayer());
    }
    // true at the full-hash-keyed leaf of either chain -- the only two
    // places mColumnHashMap (rather than mMetaDataMap) holds this node's
    // contents
    bool isHashLeaf() const { return isColumnHashLeaf() || isLabelHashLeaf(); }

    // Walks each column in columnTable (resolved via lookupColumn()) into its own
    // time-tree and deletes it too, if unused.
    // Valid only on root MetaDataTable
    size_t rootDeleteUnused(DatabaseImp& database, const ColumnTable& columnTable);

    // columnTable resolves (via lookupColumn()) each known column's own
    // time-tree so it is synced too -- the column-hash chain's own sync
    // (below) cannot reach per-column data on its own (see totalSize())
    CopyStats rootPullUniqueNodes(const Database& source,
                                  DatabaseImp& destination,
                                  const ColumnTable& columnTable);
    CopyStats pullUniqueNodes(const Database& source,
                              DatabaseImp& destination);

    CopyStats rootPushUniqueNodes(const DatabaseImp& source,
                              Database& destination,
                              const ColumnTable& columnTable);
    CopyStats pushUniqueNodes(const DatabaseImp& source,
                              Database& destination);

    // count the number of missing files referenced by this table and its
    // children; the number could be higher, since once metadata is corrupted,
    // all bets are off. columnTable resolves each known column's own
    // time-tree so it is checked too (see totalSize())
    void rootCountMissing(const DatabaseImp& database, AsyncStatus& stats, const ColumnTable& columnTable);
    void countMissing(const DatabaseImp& database, AsyncStatus& stats);

    // compute the hash of the table
    void hash(Version& version) const;

    // compute the hash of the table and set the version to it
    void hashVersion();

protected:
    // There is no mutex or other synchronization for the data of this
    // class. See .cpp file for details.
    //

    // the address of this table
    TableAddress mTableAddress;

    // This is called by rootDeleteUnused, and iterates contents and delete any
    // node not otherwise in use in the database.
    // Returns number of nodes removed. Stops at a ".clm" leaf without
    // descending into any column's own tree
    size_t deleteUnused(DatabaseImp& database);

    // number of layers in whichever chain this table belongs to; 'resolver'
    // must be this column's own resolver (ignored for the column-hash chain,
    // whose depth is fixed -- see AddressResolver::columnChainDepth())
    size_t chainDepth(const AddressResolver& resolver) const;

    // some semantics on layers to avoid confusion
    size_t layerOfThis() const { return mTableAddress.getLayer(); }
    size_t layerAddressed() const { return mTableAddress.getLayer() - 1; }

    // metadata contents: mMetaDataMap for every node except a hash-chain
    // leaf (isHashLeaf()), which uses mColumnHashMap instead -- the same
    // class/format serves the column-hash chain's leaf and the
    // label-hash chain's leaf alike
    MetaDataMap mMetaDataMap;
    ColumnHashMap mColumnHashMap;
};

} // end namespace
