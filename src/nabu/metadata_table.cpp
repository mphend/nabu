//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//

#include <functional>
#include <algorithm>

#include <mcor/json_config.h>

#include "cache.h"
#include "context.h"
#include "database_imp.h"
#include "exception.h"
#include "garbage_intent.h"
#include "io_op_imp.h"
#include "leak_detector.h"
#include "metadata_table.h"
#include "profiler.h"

#define DEBUG 0
#define DEBUG_LOCAL(fmt, ...) \
            do { if (DEBUG) fprintf(stderr, fmt, __VA_ARGS__); } while (0)

namespace nabu {

namespace {
// constructs the address of a node one layer below a hash-layer node
// already being walked (root -> intermediate Chunk layer(s) -> directory
// leaf). 'kind' is eDirectory only for the one step that lands exactly on
// the hash layers' own leaf -- this cannot be inferred from the address
// alone (see MetaDataTableImp::getTable()'s comment), so every caller
// walking hash layers supplies it explicitly, already knowing which set
// of hash layers, and how deep, it is walking.
NodeAddress hashLayerChildAddress(const ChunkRow &path, const Version &version, size_t layer, AddressKind kind) {
    NodeAddress ta(path, version);
    ta.setLayer(layer);
    ta.setKind(kind);
    return ta;
}
}

void print(const MetaDataTableImp::TouchedMetaDataMap &map) {
    for (MetaDataTableImp::TouchedMetaDataMap::const_iterator i = map.begin(); i != map.end(); ++i) {
        printf("%s  (%s -> %s)\n", i->first.getLiteral().c_str(),
               i->second.mOld.getLiteral().c_str(), i->second.mNew.getLiteral().c_str());
    }
}


// class MetaDataTableImp : a Chunk-keyed table of versions of either other
// MetaDataTables, hash-keyed directory leaves, or data files themselves.
//
// NodeAddress carries no identity beyond (timepath, version) plus two
// construction-time hints: layer (depth from root) and AddressKind.
// AddressKind is a minimal 2-valued discriminator, not a "which tree"
// marker -- address resolution itself has no awareness of walking a
// label, a column, or a numeric time coordinate; a node's role is
// entirely a matter of which entry point and which recursive walk
// reached it, known by the caller, never inspected from the address
// alone (see getTable()'s two overloads and the hashLayer-prefixed sweep
// methods for where that caller knowledge is supplied explicitly):
//
//  - eGeneric: an ordinary Chunk-bucket node -- mMetaDataMap holds
//    (bucket -> child version). This covers every root, every
//    intermediate layer of either set of hash layers, and every node of a
//    resolved column's own tree down to (but not including) its
//    leaf-adjacent layer, whose entries address DataFiles directly
//    rather than further tables (isLeaf()).
//  - eDirectory: the hash-keyed leaf of a set of hash layers --
//    mDirectory holds (full hash -> DirectoryEntry{name, version,
//    policy}), so that distinct names colliding on the same Chunk-bucket
//    path are still told apart. The label-hash layers' single leaf
//    enumerates the database's labels; each label's own column-hash
//    leaf enumerates that label's columns. Same format, same
//    class (isDirectory()) -- labels and columns differ only in the
//    opaque 'policy' blob a caller who already knows which one it's
//    looking at chooses to interpret.
//
// Two sets of hash layers share the eGeneric/eDirectory shape above a resolved
// column's own tree: the label-hash layers (the single global root, see
// DatabaseImp::updateGlobalRoot()) and, one level down from each label's
// own root, that label's column-hash layers (the single, fixed entry
// point for every per-label lookup -- the only meaning of
// NodeAddress::isRoot()/MetaDataTableImp::isRoot()). Methods that walk
// one of these sets of hash layers (hashLayerDeleteUnused(), hashLayerPullUniqueNodes(),
// hashLayerPushUniqueNodes(), hashLayerCountMissing(), hashLayerTotalSize()) are
// named distinctly from their resolved-column-tree counterparts
// (deleteUnused(), pullUniqueNodes(), etc.) rather than sharing one
// method disambiguated by a flag or inferred from the node's own
// address -- a hash layer's children are always more metadata, never
// raw data, which a resolved column's tree's children can be once
// isLeaf() is reached.

// Note about lack of a Mutex or ReadWrite lock:
//
// This class does not need a mutex to protect its data, because it is
// only written on Commit, and otherwise read-only. The Commit occurs
// when the version of the table is first created, and during this
// commit the Branch's ReadWrite lock is held, guaranteeing single
// access. Threads that enter after that lock is released will
// call Commit on a different version (instance) of the table.
//
// Please note there is a tricky read-modify-write locking problem on
// data leaves that are accessed by two or more partial writers. That
// is addressed in branch_imp.h with some comments describing the
// need and solution rationale. The above comment just addresses the metadata
// itself.

MetaDataTableImp::MetaDataTableImp() {
}


MetaDataTableImp::MetaDataTableImp(const NodeAddress &address) : mNodeAddress(address) {
    LeakDetector::get().increment("MetaDataTableImp");

    // DEFENSIVE
    if (mNodeAddress.getLayer() == NodeAddress::kInvalidLayer)
        throw cor::Exception("MetaDataTableImp() -- table address '%s' has no layer set",
                             mNodeAddress.getLiteral().c_str());
    if (mNodeAddress.getKind() == AddressKind::eInvalid)
        throw cor::Exception("MetaDataTableImp() -- table address '%s' has no kind set",
                             mNodeAddress.getLiteral().c_str());

    if (isDirectory())
        mDirectory.reset(new DirectoryImp());
    else
        mMetaDataMap.reset(new MetaDataMapImp());

    DEBUG_LOCAL("MetaDataTableImp constructor -- %s layer %zu\n", mNodeAddress.getLiteral().c_str(),
                mNodeAddress.getLayer());
}


MetaDataTableImp::~MetaDataTableImp() {
    LeakDetector::get().decrement("MetaDataTableImp");
    DEBUG_LOCAL("MetaDataTableImp destructor -- %s layer %zu\n", mNodeAddress.getLiteral().c_str(), mNodeAddress.getLayer());
}


bool MetaDataTableImp::valid() const {
    if (isDirectory())
        return (bool) mDirectory;
    return (bool) mMetaDataMap;
}


size_t MetaDataTableImp::treeDepth(const AddressResolver &resolver) const {
    return mNodeAddress.getColumn().empty() ? AddressResolver::columnHashDepth() : resolver.layerCount(0);
}


Version MetaDataTableImp::lookupVersion(const DatabaseImp &database,
                                const AddressResolver &resolver,
                                Chunk lookupKey,
                                const nabu::ChunkRow &fullPath) {
    try {
        DEBUG_LOCAL("MetaDataTableImp::LookupVersion -- %s (layer %zu), resolving %u:%s\n",
                    getLiteral().c_str(),
                    mNodeAddress.getLayer(),
                    lookupKey,
                    fullPath.getLiteral().c_str());

        CacheLocker cl(this);

        MetaDataMapImp::const_iterator i = mMetaDataMap->find(lookupKey);

        if (i == mMetaDataMap->end()) {
            //printf("MetaDataTableImp::LookupVersion -- no data at key %d\n", lookupKey);
            return Version(); // miss
        }

        // unless this is the requested version layer, invoke this call hierarchically
        // to the next layer down, with the correct key and version for that layer
        if ((treeDepth(resolver) - fullPath.size() + 1) == layerOfThis()) {
            return i->second.mVersion;
        } else {
            MetaDataTable sub = getTable(database, i->second);

            // DEFENSIVE
            if (sub.get() == this) {
                throw FatalException(database.getUrl(),
                                     "MetaDataTableImp::LookupVersion -- breaking infinite loop");
            }

            size_t pathIndex = layerAddressed() - 1; // next layer down's chunk
            pathIndex -= treeDepth(resolver) - fullPath.size(); // if partial address for non-leaf is requested
            Chunk subordinateKey = fullPath.at(pathIndex);
            return sub->lookupVersion(database, resolver, subordinateKey, fullPath);
        }
    } catch (cor::Exception &err) {
        err.setWhat("MetaDataTableImp::LookupVersion() -- %s", err.what());
        throw err;
    }
}


// resolves 'column' (if not empty) via the column-hash layers first, then
// descends into its own time-tree. Used by garbage-collection/sync code
// that only has a bare NodeAddress to check for reachability.
Version MetaDataTableImp::lookupVersion(const DatabaseImp &database,
                                const ColumnName &columnName, const AddressResolver &resolver,
                                const nabu::ChunkRow &fullPath) {
    try {
        CacheLocker cl(this);

        // DEFENSIVE
        if (!isRoot())
            throw cor::Exception(
                "MetaDataTableImp::LookupVersion -- arguments request root, but this is a non-root (%s) table\n",
                getLiteral().c_str());

        NodeAddress ta(fullPath, Version());
        // genuinely asking about this root itself -- both the column AND
        // the path must be empty; an empty path alone just means "this
        // column's own top table" (columnName non-empty), a
        // different node entirely that must not short-circuit here
        if (columnName.empty() && ta.isRoot())
            return mNodeAddress.getVersion();

        if (columnName.empty()) {
            // querying a node within the column-hash layers themselves (root, an
            // intermediate Chunk layer, or the directory leaf) -- used only
            // by garbage-collection/sync code walking a bare NodeAddress.
            // fullPath is whatever length that node's own path happens to
            // be (not necessarily the full hash depth), so the key to
            // consult at this node is always its last (coarsest-remaining)
            // entry -- see the analogous case just below.
            Chunk key = fullPath.back();
            // any resolver is fine here -- see treeDepth()
            return lookupVersion(database, resolver, key, fullPath);
        }

        Version topVersion = lookupColumn(database, columnName);
        if (!topVersion.valid())
            return Version(); // column has no data (or does not exist)

        // a path deeper than this column's tree names a node of a column of
        // the same name with another radix scheme (on another label), which
        // this column cannot hold; descending would run past this tree's
        // leaves and ask for tables under data-file versions
        if (fullPath.size() > resolver.layerCount(0))
            return Version();

        if (fullPath.empty())
            return topVersion;

        // fullPath may be shorter than a full leaf-depth path (e.g. when
        // querying an intermediate metadata table for garbage collection),
        // so the key to consult at columnTop is always fullPath's last
        // entry, not a fixed layer-derived index
        MetaDataTable columnTop = getTable(database, columnName, resolver, MetaData(ChunkRow(), topVersion));
        Chunk key = fullPath.back();
        return columnTop->lookupVersion(database, resolver, key, fullPath);
    } catch (cor::Exception &err) {
        err.setWhat("MetaDataTableImp::LookupVersion() -- %s", err.what());
        throw err;
    }
}


// takes the general Database interface (rather than DatabaseImp) since
// this is also used to resolve a column on a possibly-remote source
// during sync; thin wrapper over lookupColumnEntry() for callers that
// only need the version
Version MetaDataTableImp::lookupColumn(const Database &database, const ColumnName &columnName) {
    return lookupColumnEntry(database, columnName).mVersion;
}


// walks the column-hash layers down to columnName's hash-keyed leaf;
// returns a default (invalid-version) entry if the column has never
// been written
DirectoryEntry MetaDataTableImp::lookupColumnEntry(const Database &database, const ColumnName &columnName) {
    try {
        CacheLocker cl(this);

        // DEFENSIVE
        if (!isRoot())
            throw cor::Exception(
                "MetaDataTableImp::lookupColumnEntry() -- called on non-root table '%s'", getLiteral().c_str());

        // turn the column's name into a multi-tier address of bucket
        // numbers (chunks)
        ChunkRow columnRow = AddressResolver::resolveColumnRow(columnName);
        size_t depth = AddressResolver::columnHashDepth();

        // iterate the multi-tier address to find the version of the column root
        MetaDataTableImp *node = this;
        MetaDataTable holder; // keeps 'node' alive once we leave 'this'
        for (size_t d = 0; d < depth; d++) {
            Chunk key = columnRow.at(node->layerAddressed());
            MetaDataMapImp::const_iterator i = node->mMetaDataMap->find(key);
            if (i == node->mMetaDataMap->end())
                return DirectoryEntry(); // no such bucket yet -- column never written

            // the last hop lands exactly on the directory leaf
            AddressKind kind = (d == depth - 1) ? AddressKind::eDirectory : AddressKind::eGeneric;
            NodeAddress ta = hashLayerChildAddress(i->second.mPath, i->second.mVersion, node->layerAddressed(), kind);
            holder = Cache::get().findAndAssert(database, ta);
            node = holder.get();
        }

        // 'node' is now the column-hash leaf
        cor::HashValue hash = cor::Hash::of(columnName.getLiteral());
        DirectoryImp::const_iterator ci = node->mDirectory->find(hash);
        if (ci == node->mDirectory->end())
            return DirectoryEntry(); // collision bucket exists, but not for this column

        return ci->second;
    } catch (cor::Exception &err) {
        err.setWhat("MetaDataTableImp::lookupColumnEntry() -- %s", err.what());
        throw err;
    }
}


// walks root, intermediate Chunk layer(s), and every leaf; replaces the
// old on-disk ColumnTable glob as the way to enumerate a label's columns
// (see LabelState::getColumns())
void MetaDataTableImp::rootEnumerateColumns(const Database &database, std::vector<DirectoryEntry> &entries) const {
    try {
        CacheLocker cl(this);

        // DEFENSIVE
        if (!isRoot())
            throw cor::Exception(
                "MetaDataTableImp::rootEnumerateColumns() -- called on non-root table '%s'", getLiteral().c_str());

        enumerateColumns(database, entries);
    } catch (cor::Exception &err) {
        err.setWhat("MetaDataTableImp::rootEnumerateColumns() -- %s", err.what());
        throw err;
    }
}


// With 'skipCollected', a child table that no longer exists is skipped
// rather than thrown on: a garbage collector walk of an older root reaches
// nodes it shares with a newer root, whose walk may already have collected
// them. Those nodes' contents are the same in both roots (a node's version
// is the hash of its contents), so the newer root's walk already handled
// every column beneath them.
void MetaDataTableImp::enumerateColumns(const Database &database, std::vector<DirectoryEntry> &entries,
                                        bool skipCollected) const {
    CacheLocker cl(this);

    if (isDirectory()) {
        for (DirectoryImp::const_iterator i = mDirectory->begin(); i != mDirectory->end(); ++i)
            entries.push_back(i->second);
        return;
    }

    // the column-hash layers' leaf always sits at absolute layer 0 (unlike
    // the label-hash layers' -- see lookupLabel()), so the child is the
    // leaf exactly when this node's own child layer is 0
    AddressKind childKind = (layerAddressed() == 0) ? AddressKind::eDirectory : AddressKind::eGeneric;
    for (MetaDataMapImp::const_iterator i = mMetaDataMap->begin(); i != mMetaDataMap->end(); ++i) {
        NodeAddress ta = hashLayerChildAddress(i->second.mPath, i->second.mVersion, layerAddressed(), childKind);
        MetaDataTable child = skipCollected ? Cache::get().find(database, ta) :
                                              Cache::get().findAndAssert(database, ta);
        if (!child)
            continue; // already collected
        child->enumerateColumns(database, entries, skipCollected);
    }
}


// resolves labelName through the label-hash layers (the database-wide
// set one level above columnHashDepth()) down to its hash-keyed leaf
// (see DatabaseImp::updateGlobalRoot())
Version MetaDataTableImp::lookupLabel(const Database &database, const std::string &labelName) {
    try {
        CacheLocker cl(this);

        // DEFENSIVE
        if (!isRoot())
            throw cor::Exception(
                "MetaDataTableImp::lookupLabel() -- called on non-root table '%s'", getLiteral().c_str());

        // turn the label's name into a multi-tier address of bucket numbers
        // (chunks), exactly as lookupColumnEntry() does for a column's name
        ChunkRow labelRow = AddressResolver::resolveLabelRow(labelName);
        size_t depth = AddressResolver::labelHashDepth();

        // iterate the multi-tier address to find the version of the label's
        // own root. Indexed by (depth - d - 1), the hop count from root --
        // unlike the column-hash layers, these layers' leaf does not sit at
        // absolute layer 0 (see AddressResolver::labelHashLeafLayer()), so
        // node->layerAddressed() (the child's own absolute layer, used for
        // hashLayerChildAddress() below exactly as lookupColumnEntry() uses it)
        // does not coincide with labelRow's own (relative) indices here.
        MetaDataTableImp *node = this;
        MetaDataTable holder; // keeps 'node' alive once we leave 'this'
        for (size_t d = 0; d < depth; d++) {
            Chunk key = labelRow.at(depth - d - 1);
            MetaDataMapImp::const_iterator i = node->mMetaDataMap->find(key);
            if (i == node->mMetaDataMap->end())
                return Version(); // no such bucket yet -- label never created

            // the last hop lands exactly on the directory leaf
            AddressKind kind = (d == depth - 1) ? AddressKind::eDirectory : AddressKind::eGeneric;
            NodeAddress ta = hashLayerChildAddress(i->second.mPath, i->second.mVersion, node->layerAddressed(), kind);
            holder = Cache::get().findAndAssert(database, ta);
            node = holder.get();
        }

        // 'node' is now the label-hash leaf
        cor::HashValue hash = cor::Hash::of(labelName);
        DirectoryImp::const_iterator ci = node->mDirectory->find(hash);
        if (ci == node->mDirectory->end())
            return Version(); // collision bucket exists, but not for this label

        return ci->second.mVersion;
    } catch (cor::Exception &err) {
        err.setWhat("MetaDataTableImp::lookupLabel() -- %s", err.what());
        throw err;
    }
}


// walks root, intermediate Chunk layer(s), and the one leaf; replaces
// the old per-label ".head" symlink glob-scan as the way to enumerate
// every branch and tag (see DatabaseImp::initializeLabels())
void MetaDataTableImp::rootEnumerateLabels(const Database &database, std::vector<DirectoryEntry> &entries) const {
    try {
        CacheLocker cl(this);

        // DEFENSIVE
        if (!isRoot())
            throw cor::Exception(
                "MetaDataTableImp::rootEnumerateLabels() -- called on non-root table '%s'", getLiteral().c_str());

        enumerateLabels(database, entries);
    } catch (cor::Exception &err) {
        err.setWhat("MetaDataTableImp::rootEnumerateLabels() -- %s", err.what());
        throw err;
    }
}


void MetaDataTableImp::enumerateLabels(const Database &database, std::vector<DirectoryEntry> &entries) const {
    CacheLocker cl(this);

    if (isDirectory()) {
        for (DirectoryImp::const_iterator i = mDirectory->begin(); i != mDirectory->end(); ++i)
            entries.push_back(i->second);
        return;
    }

    // the label-hash layers' leaf always sits at labelHashLeafLayer()
    // (unlike the column-hash layers' -- see enumerateColumns())
    AddressKind childKind = (layerAddressed() == AddressResolver::labelHashLeafLayer()) ?
                            AddressKind::eDirectory : AddressKind::eGeneric;
    for (MetaDataMapImp::const_iterator i = mMetaDataMap->begin(); i != mMetaDataMap->end(); ++i) {
        NodeAddress ta = hashLayerChildAddress(i->second.mPath, i->second.mVersion, layerAddressed(), childKind);
        MetaDataTable child = Cache::get().findAndAssert(database, ta);
        child->enumerateLabels(database, entries);
    }
}


// deliberately narrow -- just these few fixed-shape hash layers, not a
// full reachability walk through every label's own tree into it (that
// is M7's job) -- used only to keep
// DatabaseImp::versionInUse()/cleanOrphans() from treating the global
// root's own files as unreachable
bool MetaDataTableImp::globalRootReaches(const Database &database, const NodeAddress &target) const {
    if (mNodeAddress == target)
        return true;

    // a directory leaf holds HashValue -> DirectoryEntry entries, not
    // further table addresses to descend into
    if (isDirectory())
        return false;

    // only ever called on the global root and its own label-hash layers
    // (never a label's column-hash layers or a resolved column's tree -- see the
    // class comment), whose leaf always sits at labelHashLeafLayer()
    AddressKind childKind = (layerAddressed() == AddressResolver::labelHashLeafLayer()) ?
                            AddressKind::eDirectory : AddressKind::eGeneric;
    for (MetaDataMapImp::const_iterator i = mMetaDataMap->begin(); i != mMetaDataMap->end(); ++i) {
        NodeAddress ta = hashLayerChildAddress(i->second.mPath, i->second.mVersion, layerAddressed(), childKind);
        MetaDataTable child = Cache::get().findAndAssert(database, ta);
        if (child->globalRootReaches(database, target))
            return true;
    }
    return false;
}


cor::TimeRange MetaDataTableImp::extents(const DatabaseImp &database, const Version &version, Side side) {
    try {
        DEBUG_LOCAL("MetaDataTableImp::Extents layer %zu, table %s, request version %s, %s side\n",
                    mNodeAddress.getLayer(),
                    getLiteral().c_str(),
                    version.getLiteral().c_str(),
                    side == eEarliest ? "earliest" : side == eLatest ? "latest" : "both");

        CacheLocker cl(this);

        // DEFENSIVE
        if (mMetaDataMap->empty()) {
            throw cor::Exception("MetaDataTableImp::Extents() -- Empty metadata map at %s", getLiteral().c_str());
        }

        MetaDataMapImp::const_iterator firstEntry = mMetaDataMap->begin();
        MetaDataMapImp::const_iterator finalEntry = mMetaDataMap->end();
        finalEntry--;

        // unless we are a leaf, invoke this call hierarchically to the next layer
        // down, with the correct key and version for that layer
        if (isLeaf()) {
            cor::Time first, final;
            {
                if (side != eLatest) {
                    NodeAddress fda(firstEntry->second.mPath, firstEntry->second.mVersion);
                    fda.setColumn(mNodeAddress.getColumn());
                    std::string fileName = database.getFileNamer().nameOf(fda, FileType::eData);
                    getProfiler().start("Extents.ReadData");
                    DataFile dataFile(fileName);

                    dataFile.readHeaderOnly();
                    if (dataFile.getTimeRange().valid()) {
                        first = dataFile.getTimeRange().first();
                        final = dataFile.getTimeRange().final();
                    } else {
                        // old version; got to read the whole file
                        RecordVector records;
                        dataFile.read(records, eIterateForwards);
                        first = records.front().getTime();
                        final = records.back().getTime();
                    }
                    getProfiler().stop("Extents.ReadData");
                }

                if (side != eEarliest) {
                    NodeAddress fda(finalEntry->second.mPath, finalEntry->second.mVersion);
                    fda.setColumn(mNodeAddress.getColumn());
                    std::string fileName = database.getFileNamer().nameOf(fda, FileType::eData);
                    getProfiler().start("Extents.ReadData");
                    DataFile dataFile(fileName);
                    dataFile.readHeaderOnly();

                    if (dataFile.getTimeRange().valid()) {
                        final = dataFile.getTimeRange().final();
                    } else {
                        // old version; got to read the whole file
                        RecordVector records;
                        dataFile.read(records, eIterateForwards);
                        final = records.back().getTime();
                    }

                    getProfiler().stop("Extents.ReadData");
                }
            }

            cor::TimeRange tr(first, final);
            //printf("%s: extents are %s\n", getLiteral().c_str(), tr.print().c_str());
            return tr;
        } else {
            MetaDataTable firstSub = getTable(database, firstEntry->second);
            MetaDataTable finalSub = getTable(database, finalEntry->second);

            // DEFENSIVE
            if ((firstSub.get() == this) || (finalSub.get() == this)) {
                throw FatalException(database.getUrl(),
                                     "MetaDataTableImp::Extents -- breaking infinite loop");
            }

            // optimize for single entry
            if (firstSub == finalSub)
                return cor::TimeRange(firstSub->extents(database, firstEntry->second.mVersion, side));

            if (side == eBoth)
                return cor::TimeRange(
                    firstSub->extents(database, firstEntry->second.mVersion, eEarliest).first(),
                    finalSub->extents(database, finalEntry->second.mVersion, eLatest).final());
            else if (side == eEarliest)
                return firstSub->extents(database, firstEntry->second.mVersion, eEarliest);
            // eLatest
            return finalSub->extents(database, finalEntry->second.mVersion, eLatest);
        }
    } catch (cor::Exception &err) {
        err.setWhat("MetaDataTable::Extents() -- %s", err.what());
        throw err;
    }
}


cor::TimeRange MetaDataTableImp::rootWriteExtents(DatabaseImp &database, const ColumnName &columnName, const AddressResolver &resolver) {
    try {
        DEBUG_LOCAL("MetaDataTableImp::RootWriteExtents %s\n",
                    columnName.getLiteral().c_str());

        CacheLocker cl(this);

        Version v = lookupColumn(database, columnName);
        if (!v.valid())
            return cor::TimeRange(); // no data

        MetaDataTable sub = getTable(database, columnName, resolver, MetaData(ChunkRow(), v));
        cor::TimeRange tr = sub->extents(database, v, eBoth);

        return tr;
    } catch (cor::Exception &err) {
        err.setWhat("MetaDataTableImp::RootWriteExtents() %s -- %s", columnName.getLiteral().c_str(), err.what());
        printAll(database, std::cout);
        throw err;
    }
}


// an existing column may have no data (an invalid version), so this
// checks for the directory entry itself
bool MetaDataTableImp::hasColumn(const DatabaseImp &database, const ColumnName &columnName) {
    CacheLocker cl(this);
    return !lookupColumnEntry(database, columnName).mName.empty();
}


namespace {
// the two column-relative helpers rootFind()/rootAdvance() delegate to, and
// which rootCommit() also uses directly against a columnTop it already
// holds, so the column resolution done once by rootCommit() is not redone
bool rootFindImp(const DatabaseImp &database, const AddressResolver &addressResolver,
                 ChunkRow &timePath, const MetaDataTable &columnTop,
                 IterationDirection direction, const cor::Time &mark) {
    timePath.clear();

    ChunkRow start = addressResolver.resolveRow(0, mark);

    bool r = columnTop->find(database, addressResolver, timePath, 0, direction, start);

    timePath.reverse();
    return r;
}


bool rootAdvanceImp(const DatabaseImp &database, ChunkRow &timePath,
                    const MetaDataTable &columnTop, IterationDirection direction) {
    std::reverse(timePath.begin(), timePath.end());

    // DEFENSIVE
    if (timePath.empty())
        throw cor::Exception("Empty timePath passed to MetaDataTableImp::RootNext");

    bool r = columnTop->advance(database, timePath, 0, direction);
    std::reverse(timePath.begin(), timePath.end());
    return r;
}
}


bool MetaDataTableImp::rootFind(const DatabaseImp &database,
                           ChunkRow &timePath,
                           const ColumnName &columnName, const AddressResolver &resolver,
                           IterationDirection direction,
                           const cor::Time &mark) {
    try {
        DEBUG_LOCAL("MetaDataTableImp::RootFind %s %s %s\n",
                    columnName.getLiteral().c_str(),
                    direction == eIterateForwards? "after" : "before",
                    mark.print().c_str());

        CacheLocker cl(this);

        Version v = lookupColumn(database, columnName);
        if (!v.valid())
            return false;

        MetaDataTable columnTop = getTable(database, columnName, resolver, MetaData(ChunkRow(), v));

        return rootFindImp(database, resolver, timePath, columnTop, direction, mark);
    } catch (cor::Exception &err) {
        err.setWhat("MetaDataTableImp::RootFind() -- %s", err.what());
        throw err;
    }
}


bool MetaDataTableImp::rootAdvance(const DatabaseImp &database,
                              ChunkRow &timePath,
                              const ColumnName &columnName, const AddressResolver &resolver,
                              IterationDirection direction) {
    DEBUG_LOCAL("MetaDataTableImp::RootAdvance  %s:%s %s\n",
                columnName.getLiteral().c_str(),
                timePath.getLiteral().c_str(),
                direction == eIterateForwards ? "forwards" : "backwards");

    try {
        CacheLocker cl(this);

        Version v = lookupColumn(database, columnName);
        if (!v.valid())
            return false;

        MetaDataTable columnTop = getTable(database, columnName, resolver, MetaData(ChunkRow(), v));

        return rootAdvanceImp(database, timePath, columnTop, direction);
    } catch (cor::Exception &err) {
        err.setWhat("MetaDataTable::RootAdvance() -- %s", err.what());
        throw err;
    }
}


// an ordinary descent step: the child inherits this node's own column
// (see NodeAddress::getColumn()) and is always eGeneric. A descent
// through hash layers (including the step onto its directory leaf) is
// always done by constructing the child's address directly instead,
// since only the caller -- already walking one specific, known set of
// hash layers -- knows which
// depth is the leaf (see rootCommit()'s column-hash-layer update block
// for the pattern, and the hashLayer-prefixed sweep methods /
// lookupColumnEntry() / lookupLabel() / enumerateColumns() /
// globalRootReaches() for callers that use it).
MetaDataTable MetaDataTableImp::getTable(const Database &database, const MetaData &metaData) const {
    NodeAddress ta(metaData.mPath, metaData.mVersion);
    ta.setColumn(mNodeAddress.getColumn());
    // the child is always exactly one layer below this table, and always
    // eGeneric -- see the comment on this method's declaration
    ta.setLayer(layerAddressed());
    ta.setKind(AddressKind::eGeneric);
    MetaDataTable sub = Cache::get().findAndAssert(database, ta);

    return sub;
}


MetaDataTable MetaDataTableImp::getTable(const Database &database, const ColumnName &columnName, const AddressResolver &resolver, const MetaData &metaData) const {
    NodeAddress ta(metaData.mPath, metaData.mVersion);
    ta.setColumn(columnName);
    // entering this column's own tree fresh, at its topmost table
    ta.setLayer(resolver.layerCount(0));
    ta.setKind(AddressKind::eGeneric);
    MetaDataTable sub = Cache::get().findAndAssert(database, ta);

    return sub;
}


void MetaDataTableImp::commit(const DatabaseImp &database,
                         const ChunkRow &writtenLeaf,
                         const Version &leafVersion,
                         std::map<size_t, TouchedMetaDataMap> &touched) {
    try {
        Context ctx("MetaDataTable::Commit %s, leaf %s", mNodeAddress.getColumn().getLiteral().c_str(),
                    writtenLeaf.getLiteral().c_str());
        CacheLocker cl(this);

        DEBUG_LOCAL("MetaDataTableImp::Commit layer %zu\n", mNodeAddress.getLayer());
        DEBUG_LOCAL("    committing leaf %s:%s\n", mNodeAddress.getColumn().getLiteral().c_str(),
                    writtenLeaf.getLiteral().c_str());

        // * This is always called on the newly replicated node
        // * Walk the tree of written nodes, updating leaf metadata versions
        //   and adding paths to visited metadata tables along with the
        //   incremented version number for that table to a set in the process
        // * Iterate the set and persist each table with the version

        Chunk localKey = writtenLeaf.at(layerAddressed());

        MetaDataMapImp::iterator i = mMetaDataMap->find(localKey);

        if (i == mMetaDataMap->end()) {
            nabu::ChunkRow newNodeTimePath = writtenLeaf.rootDownTo(layerAddressed());

            (*mMetaDataMap)[localKey] = MetaData(newNodeTimePath, Version());
            i = mMetaDataMap->find(localKey);
        }

        if (!isLeaf()) {
            MetaDataTable sub;
            sub = getTable(database, i->second);

            // DEFENSIVE -- avoid infinite recursion
            if (sub.get() == this) {
                throw FatalException(database.getUrl(),
                                     "MetaDataTableImp::Commit -- breaking infinite loop");
            }

            NodeAddress subAddress = sub->getNodeAddress();

            NodeAddress addressOnly = subAddress;
            addressOnly.zero();
            if (touched[layerAddressed()].find(addressOnly) == touched[layerAddressed()].end()) {
                NodeAddress newVersion = subAddress;
                newVersion.newVersion();
                VersionPair entry;
                entry.mOld = subAddress.getVersion();
                entry.mNew = newVersion.getVersion();
                touched[layerAddressed()][addressOnly] = entry;

                DEBUG_LOCAL("Creating new table %s from old table %s\n",
                            newVersion.getLiteral().c_str(), subAddress.getLiteral().c_str());

                // create new table with next version, and put it in the cache.
                // Remove 'sub' from the cache first: a brand-new bucket's
                // placeholder shares the same (empty timepath prefix,
                // invalid Version()) identity regardless of which column
                // or bucket it belongs to (Cache's identity excludes
                // column -- see NodeAddress::getColumn()), so leaving it
                // behind would let a later, unrelated commit's own
                // brand-new placeholder alias onto this one.
                MetaDataTable advanced(sub->replicate()); // replicate a new one
                advanced->mNodeAddress = newVersion; // with a new version
                // and update the version in this container so that it will be
                // used hereafter
                i->second.mVersion = advanced->mNodeAddress.getVersion();
                Cache::get().remove(sub);
                sub = advanced;

                // Cache is disabled at this point (in RootCommit); this will be the
                // only copy of this table, to be potentially modified multiple times
                // by this Commit operation before finally being persisted in RootCommit
                Cache::get().put(advanced);
            }

            // 'sub' at this point refers to the new child table
            sub->commit(database, writtenLeaf, leafVersion, touched);
        } else {
            i->second.mVersion = leafVersion;
        }
    } catch (cor::Exception &err) {
        err.setWhat("MetaDataTableImp::Commit() -- %s", err.what());
        throw err;
    }
}


size_t MetaDataTableImp::remove(const DatabaseImp &database,
                         const ChunkRow &erasedLeaf,
                         std::map<size_t, TouchedMetaDataMap> &touched,
                         std::set<Garbage::Entry> &removedFiles) {
    try {
        Context ctx("MetaDataTable::Remove %s, leaf %s", mNodeAddress.getColumn().getLiteral().c_str(),
                    erasedLeaf.getLiteral().c_str());
        CacheLocker cl(this);

        DEBUG_LOCAL("Remove layer %zu\n", mNodeAddress.getLayer());

        size_t r = 0;

        Chunk localKey = erasedLeaf.at(layerAddressed());

        MetaDataMapImp::iterator i = mMetaDataMap->find(localKey);

        if (i != mMetaDataMap->end()) {
            if (isLeaf()) {
                NodeAddress ta(erasedLeaf, i->second.mVersion);
                ta.setColumn(mNodeAddress.getColumn());
                DEBUG_LOCAL("Putting data at %s (%s) in garbage\n", erasedLeaf.getLiteral().c_str(),
                            ta.getLiteral().c_str());
                removedFiles.insert(Garbage::Entry(ta, FileType::eData));

                // DEFENSIVE; should exist
                if (mMetaDataMap->erase(localKey) != 1) {
                    throw cor::Exception(
                        "MetaDataTableImp::Remove() -- Erasure of leaf node '%s' had no entry in table %s",
                        std::to_string(localKey).c_str(), mNodeAddress.getLiteral().c_str());
                }

                r++;
            } else {
                MetaDataTable sub;
                sub = getTable(database, i->second);

                // DEFENSIVE -- avoid infinite recursion
                if (sub.get() == this) {
                    throw FatalException(database.getUrl(),
                                         "MetaDataTableImp::Remove -- breaking infinite loop");
                }

                NodeAddress subAddress = sub->getNodeAddress();
                NodeAddress addressOnly = subAddress;
                addressOnly.zero();

                // only increment version for removal once
                TouchedMetaDataMap &touchedThisLayer = touched[layerAddressed()];
                if (touchedThisLayer.find(addressOnly) == touchedThisLayer.end()) {
                    NodeAddress newVersion = subAddress;
                    newVersion.newVersion();
                    VersionPair entry;
                    entry.mOld = subAddress.getVersion();
                    entry.mNew = newVersion.getVersion();
                    touchedThisLayer[addressOnly] = entry;

                    DEBUG_LOCAL("Creating new table %s from old table %s\n",
                                newVersion.getLiteral().c_str(), subAddress.getLiteral().c_str());

                    // create new table with next version, and put it in the
                    // cache -- see the matching comment in commit() for why
                    // 'sub' must be removed from the cache first
                    MetaDataTable advanced(sub->replicate()); // replicate a new one
                    advanced->mNodeAddress = newVersion; // with a new version
                    // and update the version in this container so that it will be
                    // used hereafter
                    i->second.mVersion = advanced->mNodeAddress.getVersion();
                    Cache::get().remove(sub);
                    sub = advanced;

                    // Cache is disabled at this point (in RootCommit); this will be the
                    // only copy of this table, to be potentially modified multiple times
                    // before finally being persisted in RootCommit
                    Cache::get().put(advanced);
                }

                // 'sub' at this point refers to the new child table
                r += sub->remove(database, erasedLeaf, touched, removedFiles);

                if (sub->empty()) {
                    Version version = i->second.mVersion;
                    mMetaDataMap->erase(localKey); // i is now invalid

                    NodeAddress ta = sub->getNodeAddress();
                    //printf("Putting metadata %s in garbage\n", ta.getLiteral().c_str());
                    removedFiles.insert(Garbage::Entry(ta, FileType::eMetaData));

                    // DEFENSIVE
                    if (touchedThisLayer.find(addressOnly) == touchedThisLayer.end())
                        throw cor::Exception("Remove -- table not found\n");

                    NodeAddress oldTa = ta;
                    oldTa.setVersion(touchedThisLayer[addressOnly].mOld);
                    //printf("Putting metadata %s in garbage\n", oldTa.getLiteral().c_str());
                    removedFiles.insert(Garbage::Entry(oldTa, FileType::eMetaData));

                    // this metadata, now empty, might have been added to 'touched'
                    // already from a previous removal; so make sure it is no longer
                    // in this collection to avoid having it persisted
                    touchedThisLayer.erase(addressOnly);
                }
            }
        } else {
            // DEFENSIVE
            throw cor::Exception("Can't find local key %s for %s in table %s",
                                 std::to_string(localKey).c_str(),
                                 erasedLeaf.getLiteral().c_str(),
                                 getNodeAddress().getLiteral().c_str());
        }

        return r;
    } catch (cor::Exception &err) {
        err.setWhat("MetaDataTableImp::Remove() -- %s", err.what());
        throw err;
    }
}


// 'resolver' becomes the column's resolver if the column does not
// already exist; for an existing column it must be the resolver already
// recorded (see the DEFENSIVE check below)
void MetaDataTableImp::rootCommit(DatabaseImp &database,
                             const ColumnName &columnName, const AddressResolver &resolver,
                             const std::map<ChunkRow, Garbage::Entry> &writtenLeaves,
                             const cor::TimeRange &extent,
                             GarbageIntent &intent) {
    try {
        Context ctx("MetaDataTable::RootCommit %s %s",
                    columnName.getLiteral().c_str(),
                    extent.print().c_str());
        DEBUG_LOCAL("MetaDataTableImp::RootCommit %s committing %zu leaves\n",
                    columnName.getLiteral().c_str(),
                    writtenLeaves.size());

        // DEFENSIVE
        if (!isRoot())
            throw cor::Exception("MetaDataTableImp::RootCommit() -- called on non-root table '%s'", getLiteral().c_str());

        // * This is always invoked on the newly replicated root node
        // * Resolve (or create) 'column's own topmost time-tree table
        // * Walk the tree of written nodes, updating leaf metadata versions
        //   and adding paths to visited metadata tables along with the
        //   incremented version number for that table to a set in the process
        // * Iterate the set and persist each table with the version
        // * Finally, walk the column-hash layers (this root, its
        //   intermediate Chunk layer(s), and the directory leaf), updating
        //   each with the new topmost-table version

        // this is the newly replicated node, so create a new (placeholder)
        // version; its final (hashed) version is assigned by LabelState::commit()
        mNodeAddress.newVersion();

        // an empty column is the bootstrap sentinel used to create the
        // (still-empty) root's very first persisted version -- there is no
        // column to resolve or commit
        if (columnName.empty())
            return;

        std::map<size_t, TouchedMetaDataMap> touchedMetaData;

        CacheDisabler cacheDisabled;

        // A column that exists but has no data has a directory entry with
        // an invalid version. 'hasEntry' (the column exists) and
        // 'newColumnTop' (it has no top table yet) are distinct: an
        // emptied column still has its entry, and with it the resolver
        // fixed at its creation, which a later write must not replace.
        DirectoryEntry oldEntry = lookupColumnEntry(database, columnName);
        bool hasEntry = !oldEntry.mName.empty();
        Version oldColumnTopVersion = oldEntry.mVersion;
        bool newColumnTop = !oldColumnTopVersion.valid();

        Json::Value columnPolicy;
        resolver.toJson(columnPolicy);
        // DEFENSIVE: leaves laid out with one resolver and indexed with
        // another would be unreachable. The recorded policy is compared
        // after a round trip through AddressResolver, since one read back
        // from disk holds signed integers where toJson() writes unsigned
        // ones, and Json::Value equality distinguishes the two.
        Json::Value recordedPolicy;
        if (hasEntry) {
            AddressResolver recorded;
            recorded.fromJson(oldEntry.mPolicy);
            recorded.toJson(recordedPolicy);
        }
        if (hasEntry && !(recordedPolicy == columnPolicy))
            throw FatalException(database.getUrl(),
                                 "MetaDataTable::RootCommit() -- column '%s' committed with a resolver other "
                                 "than its own (recorded %s, given %s)", columnName.getLiteral().c_str(),
                                 recordedPolicy.toStyledString().c_str(), columnPolicy.toStyledString().c_str());

        MetaDataTable columnTop;
        if (newColumnTop) {
            NodeAddress ta;
            ta.setColumn(columnName);
            ta.newVersion();
            ta.setLayer(resolver.layerCount(0));
            ta.setKind(AddressKind::eGeneric);
            columnTop = MetaDataTable(new MetaDataTableImp(ta));
            Cache::get().put(columnTop);
        } else {
            MetaDataTable existing = getTable(database, columnName, resolver, MetaData(ChunkRow(), oldColumnTopVersion));
            NodeAddress newTa = existing->getNodeAddress();
            newTa.newVersion();

            MetaDataTable advanced(existing->replicate());
            advanced->mNodeAddress = newTa;
            Cache::get().put(advanced);
            columnTop = advanced;
        }

        // record columnTop itself as a synthetic 'touched' entry, one layer
        // above every ordinary time-tree layer it will end up touching, so
        // the walk-up-and-persist loop below hashes/persists/renames it
        // through the exact same shared mechanism as everything beneath it
        {
            NodeAddress addressOnly = columnTop->getNodeAddress();
            addressOnly.zero();
            VersionPair entry;
            entry.mOld = oldColumnTopVersion; // invalid Version() for a column with no top table yet
            entry.mNew = columnTop->getNodeAddress().getVersion();
            touchedMetaData[resolver.layerCount(0)][addressOnly] = entry;
        }

        // commit written files
        {
            std::map<ChunkRow, Garbage::Entry>::const_iterator i = writtenLeaves.begin();

            for (; i != writtenLeaves.end(); i++) {
                columnTop->commit(database, i->first, i->second.mNodeAddress.getVersion(), touchedMetaData);
            }
        }

        std::set<Garbage::Entry> garbage;

        // commit removed files (a column with no top table yet has
        // nothing to remove)
        ChunkRow timePath;
        if (!columnTop->empty() &&
            rootFindImp(database, resolver, timePath, columnTop, eIterateForwards, extent.first())) {
            while (timePath.valid()) {
                // check for going past the extents
                cor::Time tpBegin = cor::Time(resolver.reconstruct(0, timePath).first());
                if (tpBegin > extent.final()) {
                    break;
                }

                // skip if this was written; otherwise it was erased
                if (writtenLeaves.find(timePath) != writtenLeaves.end()) {
                    rootAdvanceImp(database, timePath, columnTop, eIterateForwards);
                    continue;
                }

                // get next timePath now, because it will not exist after Remove
                ChunkRow next = timePath;
                rootAdvanceImp(database, next, columnTop, eIterateForwards);

                columnTop->remove(database, timePath, touchedMetaData, garbage);
                timePath = next;
            }
        }

        // make sure all data is on disk before touching metadata
        cor::filesystem::syncAll();

        // visit all touched metadata, starting with the deepest (closest to the data leaves) layer,
        // and working upward, exactly as before -- except the shallowest entry is now the
        // synthetic columnTop entry recorded above, rather than the old 'root'
        Version newColumnTopVersion;
        std::map<size_t, TouchedMetaDataMap>::const_iterator i = touchedMetaData.begin();
        for (; i != touchedMetaData.end(); i++) {
            TouchedMetaDataMap::const_iterator j = i->second.begin();
            for (; j != i->second.end(); j++) {
                MetaDataTable table;
                {
                    NodeAddress ta = j->first;
                    ta.setVersion(j->second.mNew);
                    // the touched map is keyed by layer -- i->first is
                    // exactly this address's own layer
                    ta.setLayer(i->first);
                    table = Cache::get().findAndAssert(database, ta);
                }

                bool isColumnTop;
                {
                    NodeAddress tableAddressOnly = table->getNodeAddress();
                    tableAddressOnly.zero();
                    NodeAddress columnTopAddressOnly = columnTop->getNodeAddress();
                    columnTopAddressOnly.zero();
                    isColumnTop = (tableAddressOnly == columnTopAddressOnly);
                }

                // A column whose data has all been removed (or a column
                // created by a write of nothing) keeps no top table: its
                // directory entry's version becomes invalid instead, the
                // representation of an existing but empty column. Tables
                // below columnTop never get here empty -- remove() prunes
                // them as they empty.
                if (isColumnTop && table->mMetaDataMap->empty()) {
                    NodeAddress garbageTA = table->getNodeAddress();
                    garbageTA.setVersion(j->second.mOld);
                    garbage.insert(Garbage::Entry(garbageTA, FileType::eMetaData));
                    Cache::get().remove(table);
                    newColumnTopVersion = Version();
                    continue;
                }

                // DEFENSIVE
                if (table->mMetaDataMap->empty()) {
                    throw cor::Exception("Persisting a table (%s) with no entries",
                                         table->mNodeAddress.getLiteral().c_str());
                }

                Version newVersion;
                table->hash(newVersion);

                // put old version in garbage (a brand-new column's placeholder
                // 'old' version is invalid, and simply will not match any file)
                NodeAddress garbageTA = table->getNodeAddress();
                garbageTA.setVersion(j->second.mOld);
                Garbage::Entry ge(garbageTA, FileType::eMetaData);
                garbage.insert(ge);

                // update table and clear it from cache (its name is being changed)
                Cache::get().remove(table);
                table->mNodeAddress.setVersion(newVersion);
                Cache::get().put(table);

                // persist the table
                table->persist(database, intent);

                // find portion of 'table's time path that will be the key for 'table' in its parent
                NodeAddress addressOnly = table->getNodeAddress();
                addressOnly.zero(); // zero out version, leaving just column+path

                // this table is columnTop itself: capture its final version
                // for the column-hash-layer update below, and stop -- there
                // is no further parent within this touched-map machinery
                if (isColumnTop) {
                    newColumnTopVersion = newVersion;
                    continue;
                }

                // 'table' is the direct child of columnTop iff its own
                // layer is exactly one below columnTop's -- i.e. there is
                // no intermediate table between them. This used to be
                // inferred from an arithmetic expression (layerCount(0) -
                // layer - 2) that implicitly assumed at most one
                // intermediate layer ever existed between a leaf and
                // columnTop (true of every column sharing the single
                // historical radix scheme); with columns now able to use
                // schemes with two or more intermediate layers, that
                // expression could be wrong by more than one level, and
                // the stale/short 'parentTimePath' it produced would never
                // match a real entry in 'inext' below. The actual parent
                // is always found by dropping exactly one (the finest)
                // Chunk from this table's own time path, so compute that
                // directly rather than re-deriving a drop count from
                // layerCount(0).
                bool parentIsColumnTop = (i->first == resolver.layerCount(0) - 1);

                ChunkRow parentTimePath;
                if (parentIsColumnTop) {
                    // parent is columnTop itself, whose time path is empty
                    parentTimePath = ChunkRow();
                } else {
                    // ordinary non-root table: its parent's time path is
                    // this table's own time path with its finest (own)
                    // Chunk dropped
                    parentTimePath = addressOnly.getTimePath().rootDownTo(1);
                }

                if (parentIsColumnTop) {
                    // parent is columnTop, which we already hold directly
                    // (not reached via the touched-map machinery)
                    Chunk entryKey = table->getNodeAddress().getTimePath().front();
                    MetaDataMapImp::iterator entryI = columnTop->mMetaDataMap->find(entryKey);
                    // DEFENSIVE; should be impossible
                    if (entryI == columnTop->mMetaDataMap->end()) {
                        throw FatalException(database.getUrl(),
                                             "MetaDataTable::RootCommit() -- missing child entry in columnTop");
                    }
                    entryI->second.mVersion = newVersion;
                    continue;
                }

                // inext points to parent level of touched metadata entries, relative to 'table'
                std::map<size_t, TouchedMetaDataMap>::const_iterator inext = i;
                inext++;
                if (inext != touchedMetaData.end()) {
                    NodeAddress parentTa = addressOnly;
                    parentTa.setTimePath(parentTimePath);

                    TouchedMetaDataMap::const_iterator it = inext->second.find(parentTa);
                    // DEFENSIVE; should be impossible
                    if (it == inext->second.end()) {
                        throw FatalException(database.getUrl(),
                                             "MetaDataTable::RootCommit() -- missing parent entry in TouchedMetaData");
                    }

                    // adjustedTa is the new table address; the UUID, not the data hash
                    NodeAddress adjustedTa(it->first);
                    adjustedTa.setVersion(it->second.mNew);
                    // inext->first is the parent's own layer
                    adjustedTa.setLayer(inext->first);

                    // adjustedTable is the parent table which needs the entry updated to the hash
                    MetaDataTable adjustedTable = Cache::get().findAndAssert(database, adjustedTa);

                    // entryKey is the chunk in the parent table that refers to the child whose
                    // version is being changed from UUID to data hash
                    Chunk entryKey = table->getNodeAddress().getTimePath().front();
                    MetaDataMapImp::iterator entryI = adjustedTable->mMetaDataMap->find(entryKey);
                    // DEFENSIVE; should be impossible
                    if (entryI == adjustedTable->mMetaDataMap->end()) {
                        throw FatalException(database.getUrl(),
                                             "MetaDataTable::RootCommit() -- missing child entry in parent table");
                    }

                    // finally, change the entry in the parent table; this changes the contents of the
                    // table, which will be rehashed in the next layer up, in the outer loop
                    entryI->second.mVersion = newVersion;
                }
            }
        }

        // ---- column-hash-layer update: the directory leaf's entry for
        // ---- this column gets the new columnTop version. A brand-new
        // ---- column writes its full identity once; an existing column's
        // ---- commit only ever changes its version (invalid once emptied)
        // ---- -- its name/scheme, once set, never change (see
        // ---- DirectoryEntry).
        updateColumnEntry(database, columnName, intent,
                          [&](DirectoryImp &directory, const cor::HashValue &hash) {
            if (!hasEntry) {
                DirectoryEntry entry;
                entry.mName = columnName.getLiteral();
                entry.mVersion = newColumnTopVersion;
                entry.mPolicy = columnPolicy;
                directory[hash] = entry;
            } else {
                directory[hash].mVersion = newColumnTopVersion;
            }
        });

        // queued once the commit is durable -- see LabelState::commitHead()
        intent.recordOld(garbage);
    } catch (cor::Exception &err) {
        err.setWhat("MetaDataTableImp::RootCommit() -- %s", err.what());
        throw err;
    }
}


// Walks root (this) -> intermediate Chunk layer(s) -> the column-hash
// directory leaf for 'columnName', replicating each node, lets 'edit'
// change the leaf's directory, then hashes/persists/renames the
// layers back up to (but not including) root, whose own entries are updated as
// it goes; root's own hash/persist is the caller's (LabelState's) job.
// New and old versions of the hash layer nodes are recorded in 'intent'. Shared by
// rootCommit() (a column's version changes), rootCreateColumn() and
// rootRemoveColumn().
void MetaDataTableImp::updateColumnEntry(DatabaseImp &database,
                                         const ColumnName &columnName,
                                         GarbageIntent &intent,
                                         const std::function<void(DirectoryImp &, const cor::HashValue &)> &edit) {
    ChunkRow columnRow = AddressResolver::resolveColumnRow(columnName);
    size_t depth = AddressResolver::columnHashDepth();

    MetaDataTableImp *node = this;
    std::vector<MetaDataTable> holders;
    std::vector<Version> oldVersions; // version each holder had before being replicated here
    std::vector<Chunk> keys;          // key of each holder in its parent
    for (size_t d = 0; d < depth; d++) {
        Chunk key = columnRow.at(node->layerAddressed());
        MetaDataMapImp::iterator ci = node->mMetaDataMap->find(key);

        // the last hop lands exactly on the directory leaf
        AddressKind kind = (d == depth - 1) ? AddressKind::eDirectory : AddressKind::eGeneric;

        MetaDataTable childOld;
        Version oldVersion; // invalid for a brand-new bucket
        if (ci == node->mMetaDataMap->end()) {
            // brand-new bucket at this depth
            ChunkRow childPath = columnRow.rootDownTo(depth - d - 1);

            NodeAddress ta = hashLayerChildAddress(childPath, Version(), node->layerAddressed(), kind);
            ta.newVersion();
            childOld = MetaDataTable(new MetaDataTableImp(ta));
        } else {
            NodeAddress ta = hashLayerChildAddress(ci->second.mPath, ci->second.mVersion, node->layerAddressed(), kind);
            childOld = Cache::get().findAndAssert(database, ta);
            oldVersion = childOld->getNodeAddress().getVersion();
        }

        MetaDataTable childNew(childOld->replicate());
        NodeAddress childNewTa = childOld->getNodeAddress();
        childNewTa.newVersion();
        childNew->mNodeAddress = childNewTa;
        Cache::get().put(childNew);

        (*node->mMetaDataMap)[key] = MetaData(childOld->getPath(), childNewTa.getVersion());

        holders.push_back(childNew);
        oldVersions.push_back(oldVersion);
        keys.push_back(key);
        node = childNew.get();
    }

    // 'node' is now the (replicated) column-hash leaf
    edit(*node->mDirectory, cor::Hash::of(columnName.getLiteral()));

    // root's own hash/persist happens in LabelState::commit()
    commitHashLayers(database, holders, oldVersions, keys, intent);
}


// Hashes and persists each node of the hash layers replicated below this
// node (root), from the leaf in 'holders' back up, pointing each parent
// at its child's new version as it goes; this node's own hash/persist is
// the caller's job. Every node it replaced has its old version recorded
// in 'intent', to be queued once the commit is durable.
//
// A node left empty -- a directory whose last entry was removed (a
// deleted label or column), or an intermediate layer node whose last child was -- is
// not persisted: its entry is erased from its parent instead, which can
// leave the parent empty in turn. The layers' files then depend only on
// the names they hold now, not on every name they ever held, so two
// databases with the same labels and heads have identical files (and a
// commit that adds then removes a name restores the earlier versions).
//
// Pruning deletes no file itself: a pruned node's old version is recorded
// like any replaced node's, and reaches the collector the same way, after
// the commit is durable and through its usual checks. A node that returns
// to an earlier version (the same content, so the same name) is claimed
// by persist() like any new file (see Garbage::claim()).
void MetaDataTableImp::commitHashLayers(DatabaseImp &database,
                                        const std::vector<MetaDataTable> &holders,
                                        const std::vector<Version> &oldVersions,
                                        const std::vector<Chunk> &keys,
                                        GarbageIntent &intent) {
    for (size_t n = holders.size(); n-- > 0;) {
        MetaDataTableImp *cur = holders[n].get();
        MetaDataTableImp *parent = (n == 0) ? this : holders[n - 1].get();

        if (oldVersions[n].valid()) {
            NodeAddress oldTa = cur->getNodeAddress();
            oldTa.setVersion(oldVersions[n]);
            intent.recordOld(Garbage::Entry(oldTa, cur->isDirectory() ? FileType::eColumnMap : FileType::eMetaData));
        }

        // the placeholder version cached on the way down
        Cache::get().remove(holders[n]);

        if (cur->empty()) {
            parent->mMetaDataMap->erase(keys[n]);
            continue;
        }

        Version freshVersion;
        cur->hash(freshVersion);
        cur->mNodeAddress.setVersion(freshVersion);
        Cache::get().put(holders[n]);
        cur->persist(database, intent);

        (*parent->mMetaDataMap)[keys[n]] = MetaData(cur->getPath(), freshVersion);
    }
}


// Creates 'columnName', with no data, and 'resolver' as the resolver it
// keeps for life. Called on a freshly replicated root, as rootCommit()
// is. The caller (LabelState::resolveColumn()) has already checked,
// under the same lock as this commit, that the column does not exist.
void MetaDataTableImp::rootCreateColumn(DatabaseImp &database,
                                        const ColumnName &columnName,
                                        const AddressResolver &resolver,
                                        GarbageIntent &intent) {
    try {
        Context ctx("MetaDataTable::RootCreateColumn %s", columnName.getLiteral().c_str());

        // DEFENSIVE
        if (!isRoot())
            throw cor::Exception("MetaDataTableImp::RootCreateColumn() -- called on non-root table '%s'",
                                 getLiteral().c_str());
        if (!lookupColumnEntry(database, columnName).mName.empty())
            throw cor::Exception("MetaDataTableImp::RootCreateColumn() -- column '%s' already exists",
                                 columnName.getLiteral().c_str());

        // placeholder version; the final (hashed) one is assigned by the caller
        mNodeAddress.newVersion();

        DirectoryEntry entry;
        entry.mName = columnName.getLiteral();
        resolver.toJson(entry.mPolicy);

        updateColumnEntry(database, columnName, intent,
                          [&](DirectoryImp &directory, const cor::HashValue &hash) {
            directory[hash] = entry;
        });
    } catch (cor::Exception &err) {
        err.setWhat("MetaDataTableImp::RootCreateColumn() -- %s", err.what());
        throw err;
    }
}


// Removes 'columnName''s directory entry. The column must already be
// empty: its data is erased first, through the ordinary write path
// (LabelState::deleteColumn()), which queues every file of it as
// garbage -- removing the entry of a column that still has data would
// leave that data unreachable and never collected. Called on a freshly
// replicated root, as rootCommit() is.
void MetaDataTableImp::rootRemoveColumn(DatabaseImp &database, const ColumnName &columnName,
                                        GarbageIntent &intent) {
    try {
        Context ctx("MetaDataTable::RootRemoveColumn %s", columnName.getLiteral().c_str());

        // DEFENSIVE
        if (!isRoot())
            throw cor::Exception("MetaDataTableImp::RootRemoveColumn() -- called on non-root table '%s'",
                                 getLiteral().c_str());
        DirectoryEntry existing = lookupColumnEntry(database, columnName);
        if (existing.mName.empty())
            throw cor::Exception("MetaDataTableImp::RootRemoveColumn() -- no column '%s'",
                                 columnName.getLiteral().c_str());
        if (existing.mVersion.valid())
            throw cor::Exception("MetaDataTableImp::RootRemoveColumn() -- column '%s' still has data",
                                 columnName.getLiteral().c_str());

        // placeholder version; the final (hashed) one is assigned by the caller
        mNodeAddress.newVersion();

        updateColumnEntry(database, columnName, intent,
                          [&](DirectoryImp &directory, const cor::HashValue &hash) {
            directory.erase(hash);
        });
    } catch (cor::Exception &err) {
        err.setWhat("MetaDataTableImp::RootRemoveColumn() -- %s", err.what());
        throw err;
    }
}


// mirrors rootCommit()'s column-hash-layer update block one layer up:
// walks root -> intermediate Chunk layer(s) -> hash-keyed leaf, and
// updates (or, if newLabelVersion is invalid, erases -- supporting label
// deletion) the leaf entry for labelName, propagating the
// hashed/persisted version of each touched node back up. Like
// rootCommit(), it does not hash/persist 'this' (the root) itself --
// that is the caller's job (see DatabaseImp::updateGlobalRoot()).
// 'policy' (this label's branch-vs-tag type) is written only if this is
// the label's first commit (a brand-new directory entry); an existing
// label's commit updates only its version, exactly as rootCommit()
// treats an existing column's scheme as fixed.
void MetaDataTableImp::rootCommitLabel(DatabaseImp &database,
                                       const std::string &labelName,
                                       const Version &newLabelVersion,
                                       const Json::Value &policy,
                                       GarbageIntent &intent) {
    try {
        Context ctx("MetaDataTable::RootCommitLabel %s", labelName.c_str());

        // DEFENSIVE
        if (!isRoot())
            throw cor::Exception("MetaDataTableImp::RootCommitLabel() -- called on non-root table '%s'",
                                 getLiteral().c_str());

        // this is the newly replicated global root, so create a new
        // (placeholder) version; its final (hashed) version is assigned
        // by DatabaseImp::updateGlobalRoot()
        mNodeAddress.newVersion();

        // walk root (this) -> intermediate Chunk layer(s) -> label-hash
        // leaf, updating each with labelName's new version -- mirrors
        // rootCommit()'s column-hash-layer update one layer up, with the
        // leaf placed at AddressResolver::labelHashLeafLayer() (not 0)
        ChunkRow labelRow = AddressResolver::resolveLabelRow(labelName);
        size_t depth = AddressResolver::labelHashDepth();

        // labelRow is indexed by (depth - d - 1), the hop count from root
        // -- see lookupLabel() for why that differs from these layers' own
        // absolute layer numbers (used below via hashLayerChildAddress())
        MetaDataTableImp *node = this;
        std::vector<MetaDataTable> holders;
        std::vector<Version> oldVersions; // version each holder had before being replicated here
        std::vector<Chunk> keys;          // key of each holder in its parent
        for (size_t d = 0; d < depth; d++) {
            Chunk key = labelRow.at(depth - d - 1);
            MetaDataMapImp::iterator ci = node->mMetaDataMap->find(key);

            // the last hop lands exactly on the directory leaf
            AddressKind kind = (d == depth - 1) ? AddressKind::eDirectory : AddressKind::eGeneric;

            MetaDataTable childOld;
            Version oldVersion; // invalid for a brand-new bucket
            if (ci == node->mMetaDataMap->end()) {
                // brand-new bucket at this depth
                ChunkRow childPath = labelRow.rootDownTo(depth - d - 1);

                NodeAddress ta = hashLayerChildAddress(childPath, Version(), node->layerAddressed(), kind);
                ta.newVersion();
                childOld = MetaDataTable(new MetaDataTableImp(ta));
            } else {
                NodeAddress ta = hashLayerChildAddress(ci->second.mPath, ci->second.mVersion, node->layerAddressed(), kind);
                childOld = Cache::get().findAndAssert(database, ta);
                oldVersion = childOld->getNodeAddress().getVersion();
            }

            MetaDataTable childNew(childOld->replicate());
            NodeAddress childNewTa = childOld->getNodeAddress();
            childNewTa.newVersion();
            childNew->mNodeAddress = childNewTa;
            Cache::get().put(childNew);

            (*node->mMetaDataMap)[key] = MetaData(childOld->getPath(), childNewTa.getVersion());

            holders.push_back(childNew);
            oldVersions.push_back(oldVersion);
            keys.push_back(key);
            node = childNew.get();
        }

        // 'node' is now the (replicated) label-hash leaf. A brand-new
        // label writes its full identity (name + policy) once; an
        // existing label's commit updates only its version, leaving its
        // policy untouched -- mirrors rootCommit()'s treatment of an
        // existing column's scheme.
        cor::HashValue hash = cor::Hash::of(labelName);
        if (newLabelVersion.valid()) {
            DirectoryImp::iterator ei = node->mDirectory->find(hash);
            if (ei == node->mDirectory->end()) {
                DirectoryEntry entry;
                entry.mName = labelName;
                entry.mVersion = newLabelVersion;
                entry.mPolicy = policy;
                (*node->mDirectory)[hash] = entry;
            } else {
                ei->second.mVersion = newLabelVersion;
            }
        } else {
            node->mDirectory->erase(hash); // label deleted -- clear its entry
        }

        // root's own hash/persist happens in DatabaseImp::updateGlobalRoot()
        commitHashLayers(database, holders, oldVersions, keys, intent);
    } catch (cor::Exception &err) {
        err.setWhat("MetaDataTableImp::RootCommitLabel() -- %s", err.what());
        throw err;
    }
}


size_t MetaDataTableImp::deleteUnused(DatabaseImp &database, GarbageCheck &check) {
    DEBUG_LOCAL("MetaDataTableImp::DeleteUnused() layer %zu\n", mNodeAddress.getLayer());

    size_t removed = 0;

    MetaDataMapImp::iterator i = mMetaDataMap->begin();
    for (; i != mMetaDataMap->end(); i++) {
        if (!isLeaf()) {
            NodeAddress ta(i->second.mPath, i->second.mVersion);
            ta.setColumn(mNodeAddress.getColumn());
            ta.setLayer(layerAddressed());
            ta.setKind(AddressKind::eGeneric);
            // Directly access cache, rather than using getTable, so that if the
            // table is already deleted, a new empty one will not be created
            MetaDataTable sub = Cache::get().at(database, ta);
            if (!sub)
                continue; // table already deleted

            if (!database.versionInUse(sub->getNodeAddress())) {
                removed += sub->deleteUnused(database, check);
                removed += check.remove(sub->getNodeAddress(), FileType::eMetaData);
                // remove the table from the cache
                Cache::get().remove(sub);
            }
        } else {
            NodeAddress ta(i->second.mPath, i->second.mVersion);
            ta.setColumn(mNodeAddress.getColumn());
            if (!database.versionInUse(ta))
                removed += check.remove(ta, FileType::eData);
        }
    }
    return removed;
}


size_t MetaDataTableImp::hashLayerDeleteUnused(DatabaseImp &database, GarbageCheck &check) {
    DEBUG_LOCAL("MetaDataTableImp::hashLayerDeleteUnused() layer %zu\n", mNodeAddress.getLayer());

    size_t removed = 0;

    // a directory leaf holds HashValue -> DirectoryEntry entries, not
    // further table addresses to descend into
    if (isDirectory())
        return removed;

    // only ever called walking the column-hash layers (see
    // rootDeleteUnused()), whose leaf always sits at absolute layer 0
    AddressKind childKind = (layerAddressed() == 0) ? AddressKind::eDirectory : AddressKind::eGeneric;

    MetaDataMapImp::iterator i = mMetaDataMap->begin();
    for (; i != mMetaDataMap->end(); i++) {
        NodeAddress ta = hashLayerChildAddress(i->second.mPath, i->second.mVersion, layerAddressed(), childKind);
        // Directly access cache, rather than Cache::get().findAndAssert(), so that
        // if the table is already deleted, a new empty one is not created
        MetaDataTable sub = Cache::get().at(database, ta);
        if (!sub)
            continue; // table already deleted

        if (!database.versionInUse(sub->getNodeAddress())) {
            removed += sub->hashLayerDeleteUnused(database, check);
            removed += check.remove(sub->getNodeAddress(),
                                    sub->isDirectory() ? FileType::eColumnMap : FileType::eMetaData);
            Cache::get().remove(sub);
        }
    }
    return removed;
}


size_t MetaDataTableImp::rootDeleteUnused(DatabaseImp &database, GarbageCheck &check) {
    DEBUG_LOCAL("MetaDataTableImp::rootDeleteUnused()%s\n", "");

    // DEFENSIVE
    if (!isRoot()) {
        throw cor::Exception("MetaDataTable::rootDeleteUnused -- table '%s' is not root", getLiteral().c_str());
    }

    size_t removed = 0;

    // the column-hash layers below cannot reach per-column data on their own
    // (a directory entry has no column context beyond its own name) -- so
    // walk each known column's own time-tree too, exactly as
    // rootPullUniqueNodes()/rootCountMissing()/rootTotalSize() do
    std::vector<DirectoryEntry> entries;
    enumerateColumns(database, entries, true);
    for (const DirectoryEntry &entry : entries) {
        const ColumnName columnName(entry.mName);
        const Version &v = entry.mVersion;
        if (!v.valid())
            continue; // column exists but has no data at this (possibly historical) root
        AddressResolver resolver;
        resolver.fromJson(entry.mPolicy);

        NodeAddress columnTopTa(ChunkRow(), v);
        columnTopTa.setColumn(columnName);
        columnTopTa.setLayer(resolver.layerCount(0));
        columnTopTa.setKind(AddressKind::eGeneric);
        // Directly access cache, rather than getTable(), so that a column top
        // already swept via another branch/tag sharing this column name is
        // not recreated empty
        MetaDataTable columnTop = Cache::get().at(database, columnTopTa);
        if (!columnTop)
            continue; // already deleted

        if (!database.versionInUse(columnTop->getNodeAddress())) {
            removed += columnTop->deleteUnused(database, check);
            removed += check.remove(columnTop->getNodeAddress(), FileType::eMetaData);
            Cache::get().remove(columnTop);
        }
    }

    // now that data has been deleted, do the same for the column-hash
    // layers themselves (root, its Chunk layer(s), and the directory leaf),
    // which is what this root holds
    removed += hashLayerDeleteUnused(database, check);

    return removed;
}


CopyStats MetaDataTableImp::rootPullUniqueNodes(const Database &source,
                                      DatabaseImp &destination) {
    DEBUG_LOCAL("MetaDataTableImp::RootPullUniqueNodes() remote '%s'\n",
                destination.getUrl().getLiteral().c_str());

    // DEFENSIVE
    if (!isRoot()) {
        throw cor::Exception("MetaDataTable::RootPullUniqueNodes -- table '%s' is not root", getLiteral().c_str());
    }

    CopyStats copied;
    if (!destination.versionInUse(getNodeAddress())) {
        copied += hashLayerPullUniqueNodes(source, destination);

        destination.copyFileFrom(source, getNodeAddress(), FileType::eMetaData);

        copied.mCopied++;
    }
    copied.mCompared++;

    // the column-hash layers above cannot reach per-column data on their own
    // (a directory entry has no column context beyond its own name) -- so
    // walk each known column's own time-tree independently, entered via
    // lookupColumn()
    std::vector<DirectoryEntry> entries;
    enumerateColumns(source, entries);
    for (const DirectoryEntry &entry : entries) {
        const ColumnName columnName(entry.mName);
        const Version &v = entry.mVersion;
        if (!v.valid())
            continue; // column exists but has no data yet on the source
        AddressResolver resolver;
        resolver.fromJson(entry.mPolicy);

        NodeAddress columnTopTa(ChunkRow(), v);
        columnTopTa.setColumn(columnName);
        columnTopTa.setLayer(resolver.layerCount(0));
        columnTopTa.setKind(AddressKind::eGeneric);
        if (!destination.versionInUse(columnTopTa)) {
            MetaDataTable columnTop = Cache::get().findAndAssert(source, columnTopTa);
            copied += columnTop->pullUniqueNodes(source, destination);

            destination.copyFileFrom(source, columnTopTa, FileType::eMetaData);

            copied.mCopied++;
        }
        copied.mCompared++;
    }

    return copied;
}


CopyStats MetaDataTableImp::pullUniqueNodes(const Database &source,
                                  DatabaseImp &destination) {
    DEBUG_LOCAL("MetaDataTableImp::PullUniqueNodes() layer %zu\n", mNodeAddress.getLayer());

    CopyStats copied;

    MetaDataMap diffs = MetaDataMap(new MetaDataMapImp());
    *diffs.get() = *mMetaDataMap.get();

    destination.getUnusedVersions(mNodeAddress, diffs);
    copied.mCompared++;

    MetaDataMapImp::iterator i = diffs->begin();
    for (; i != diffs->end(); i++) {
        if (!isLeaf()) {
            MetaDataTable sub = getTable(source, i->second);
            if (!destination.versionInUse(sub->getNodeAddress())) {
                copied += sub->pullUniqueNodes(source, destination);

                destination.copyFileFrom(source, sub->getNodeAddress(), FileType::eMetaData);
            }
        } else {
            NodeAddress ta(i->second.mPath, i->second.mVersion);
            ta.setColumn(mNodeAddress.getColumn());
            destination.copyFileFrom(source, ta, FileType::eData);
        }
    }

    copied.mCopied += diffs->size();
    return copied;
}


CopyStats MetaDataTableImp::hashLayerPullUniqueNodes(const Database &source,
                                  DatabaseImp &destination) {
    DEBUG_LOCAL("MetaDataTableImp::hashLayerPullUniqueNodes() layer %zu\n", mNodeAddress.getLayer());

    CopyStats copied;

    if (isDirectory()) {
        // a directory leaf has no further metadata children to descend into
        copied.mCompared++;
        return copied;
    }

    MetaDataMap diffs = MetaDataMap(new MetaDataMapImp());
    *diffs.get() = *mMetaDataMap.get();

    destination.getUnusedVersions(mNodeAddress, diffs);
    copied.mCompared++;

    // only ever called walking the column-hash layers (see
    // rootPullUniqueNodes()), whose leaf always sits at absolute layer 0
    AddressKind childKind = (layerAddressed() == 0) ? AddressKind::eDirectory : AddressKind::eGeneric;

    MetaDataMapImp::iterator i = diffs->begin();
    for (; i != diffs->end(); i++) {
        NodeAddress ta = hashLayerChildAddress(i->second.mPath, i->second.mVersion, layerAddressed(), childKind);
        if (!destination.versionInUse(ta)) {
            MetaDataTable sub = Cache::get().findAndAssert(source, ta);
            copied += sub->hashLayerPullUniqueNodes(source, destination);

            destination.copyFileFrom(source, ta, sub->isDirectory() ? FileType::eColumnMap : FileType::eMetaData);
        }
    }

    copied.mCopied += diffs->size();
    return copied;
}


CopyStats MetaDataTableImp::rootPushUniqueNodes(const DatabaseImp &source,
                                      Database &destination) {
    DEBUG_LOCAL("MetaDataTableImp::RootPushUniqueNodes() source '%s', destination '%s'\n",
                source.getLiteral().c_str(), destination.getLiteral().c_str());

    // DEFENSIVE
    if (!isRoot()) {
        throw cor::Exception("MetaDataTable::RootPushUniqueNodes -- table '%s' is not root", getLiteral().c_str());
    }

    CopyStats copied;
    if (!destination.versionInUse(getNodeAddress())) {
        copied += hashLayerPushUniqueNodes(source, destination);

        source.copyFileTo(destination, getNodeAddress(), FileType::eMetaData);

        copied.mCopied++;
    }
    copied.mCompared++;

    // see rootPullUniqueNodes() -- the column-hash layers alone cannot reach
    // per-column data, so walk each known column's own time-tree too
    std::vector<DirectoryEntry> entries;
    enumerateColumns(source, entries);
    for (const DirectoryEntry &entry : entries) {
        const ColumnName columnName(entry.mName);
        const Version &v = entry.mVersion;
        if (!v.valid())
            continue; // column exists but has no data yet on the source
        AddressResolver resolver;
        resolver.fromJson(entry.mPolicy);

        NodeAddress columnTopTa(ChunkRow(), v);
        columnTopTa.setColumn(columnName);
        columnTopTa.setLayer(resolver.layerCount(0));
        columnTopTa.setKind(AddressKind::eGeneric);
        if (!destination.versionInUse(columnTopTa)) {
            MetaDataTable columnTop = Cache::get().findAndAssert(source, columnTopTa);
            copied += columnTop->pushUniqueNodes(source, destination);

            source.copyFileTo(destination, columnTopTa, FileType::eMetaData);

            copied.mCopied++;
        }
        copied.mCompared++;
    }

    return copied;
}


CopyStats MetaDataTableImp::pushUniqueNodes(const DatabaseImp &source,
                                  Database &destination) {
    DEBUG_LOCAL("MetaDataTableImp::PushUniqueNodes() layer %zu, table %s\n", mNodeAddress.getLayer(), getLiteral().c_str());

    CopyStats copied;

    MetaDataMap diffs = MetaDataMap(new MetaDataMapImp());
    *diffs.get() = *mMetaDataMap.get();

    destination.getUnusedVersions(mNodeAddress, diffs);
    copied.mCompared++;

    MetaDataMapImp::iterator i = diffs->begin();
    for (; i != diffs->end(); i++) {
        if (!isLeaf()) {
            MetaDataTable sub = getTable(source, i->second);
            if (!destination.versionInUse(sub->getNodeAddress())) {
                copied += sub->pushUniqueNodes(source, destination);
                source.copyFileTo(destination, sub->getNodeAddress(), FileType::eMetaData);
            }
        } else {
            NodeAddress ta(i->second.mPath, i->second.mVersion);
            ta.setColumn(mNodeAddress.getColumn());
            source.copyFileTo(destination, ta, FileType::eData);
        }
    }

    copied.mCopied += diffs->size();

    return copied;
}


CopyStats MetaDataTableImp::hashLayerPushUniqueNodes(const DatabaseImp &source,
                                  Database &destination) {
    DEBUG_LOCAL("MetaDataTableImp::hashLayerPushUniqueNodes() layer %zu, table %s\n", mNodeAddress.getLayer(), getLiteral().c_str());

    CopyStats copied;

    if (isDirectory()) {
        copied.mCompared++;
        return copied;
    }

    MetaDataMap diffs = MetaDataMap(new MetaDataMapImp());
    *diffs.get() = *mMetaDataMap.get();

    destination.getUnusedVersions(mNodeAddress, diffs);
    copied.mCompared++;

    // only ever called walking the column-hash layers (see
    // rootPushUniqueNodes()), whose leaf always sits at absolute layer 0
    AddressKind childKind = (layerAddressed() == 0) ? AddressKind::eDirectory : AddressKind::eGeneric;

    MetaDataMapImp::iterator i = diffs->begin();
    for (; i != diffs->end(); i++) {
        NodeAddress ta = hashLayerChildAddress(i->second.mPath, i->second.mVersion, layerAddressed(), childKind);
        if (!destination.versionInUse(ta)) {
            MetaDataTable sub = Cache::get().findAndAssert(source, ta);
            copied += sub->hashLayerPushUniqueNodes(source, destination);
            source.copyFileTo(destination, ta, sub->isDirectory() ? FileType::eColumnMap : FileType::eMetaData);
        }
    }

    copied.mCopied += diffs->size();

    return copied;
}


void MetaDataTableImp::rootCountMissing(const DatabaseImp &database, AsyncStatus &stats) {
    DEBUG_LOCAL("MetaDataTableImp::rootCountMissing()%s\n", "");

    // DEFENSIVE
    if (!isRoot()) {
        throw cor::Exception("MetaDataTable::rootCountMissing -- table '%s' is not root", getLiteral().c_str());
    }

    std::string s = database.getFileNamer().nameOf(getNodeAddress(), FileType::eMetaData);
    stats.processedInc(1); // ++
    if (cor::filesystem::exists(s)) {
        hashLayerCountMissing(database, stats);
    } else {
        stats.countInc(1); // ++
        DEBUG_LOCAL("MetaDataTableImp::rootCountMissing() -- missing root metadata '%s'\n", s.c_str());
    }

    // the column-hash layers above cannot reach per-column data on their own
    // (see rootTotalSize()), so check each known column's own time-tree too
    std::vector<DirectoryEntry> entries;
    enumerateColumns(database, entries);
    for (const DirectoryEntry &entry : entries) {
        const ColumnName columnName(entry.mName);
        const Version &v = entry.mVersion;
        if (!v.valid())
            continue; // column exists but has no data yet
        AddressResolver resolver;
        resolver.fromJson(entry.mPolicy);

        NodeAddress columnTopTa(ChunkRow(), v);
        columnTopTa.setColumn(columnName);
        std::string cs = database.getFileNamer().nameOf(columnTopTa, FileType::eMetaData);
        stats.processedInc(1); // ++
        if (cor::filesystem::exists(cs)) {
            MetaDataTable columnTop = getTable(database, columnName, resolver, MetaData(ChunkRow(), v));
            columnTop->countMissing(database, stats);
        } else {
            stats.countInc(1); // ++
            DEBUG_LOCAL("MetaDataTableImp::rootCountMissing() -- missing column root '%s'\n", cs.c_str());
        }
    }
}


void MetaDataTableImp::countMissing(const DatabaseImp &database, AsyncStatus &stats) {
    DEBUG_LOCAL("MetaDataTableImp::countMissing() layer %zu\n", mNodeAddress.getLayer());

    MetaDataMapImp::iterator i = mMetaDataMap->begin();
    for (; i != mMetaDataMap->end(); i++) {
        if (!isLeaf()) {
            NodeAddress ta(i->second.mPath, i->second.mVersion);
            ta.setColumn(mNodeAddress.getColumn());
            std::string s = database.getFileNamer().nameOf(ta, FileType::eMetaData);
            stats.processedInc(1); // ++
            if (cor::filesystem::exists(s)) {
                DEBUG_LOCAL("File '%s' exists\n", s.c_str());
                MetaDataTable sub = getTable(database, i->second);

                // DEFENSIVE
                if (!sub) {
                    // this should be impossible unless the file is corrupted
                    throw cor::Exception("countMissing: NULL table returned");
                }
                sub->countMissing(database, stats);
            } else {
                printf("MetaDataTableImp::countMissing() -- missing metadata '%s'\n", s.c_str());
                stats.countInc(1); // ++
            }
        } else {
            NodeAddress ta(i->second.mPath, i->second.mVersion);
            ta.setColumn(mNodeAddress.getColumn());
            std::string s = database.getFileNamer().nameOf(ta, FileType::eData);
            if (!cor::filesystem::exists(s)) {
                printf("MetaDataTableImp::countMissing() -- missing data '%s'\n", s.c_str());
                stats.countInc(1); // ++
            }
            stats.processedInc(1); // ++
        }
    }
}


void MetaDataTableImp::hashLayerCountMissing(const DatabaseImp &database, AsyncStatus &stats) {
    DEBUG_LOCAL("MetaDataTableImp::hashLayerCountMissing() layer %zu\n", mNodeAddress.getLayer());

    if (isDirectory())
        return;

    // only ever called walking the column-hash layers (see
    // rootCountMissing()), whose leaf always sits at absolute layer 0
    AddressKind childKind = (layerAddressed() == 0) ? AddressKind::eDirectory : AddressKind::eGeneric;

    MetaDataMapImp::iterator i = mMetaDataMap->begin();
    for (; i != mMetaDataMap->end(); i++) {
        NodeAddress ta = hashLayerChildAddress(i->second.mPath, i->second.mVersion, layerAddressed(), childKind);
        std::string s = database.getFileNamer().nameOf(ta, childKind == AddressKind::eDirectory ? FileType::eColumnMap : FileType::eMetaData);
        stats.processedInc(1); // ++
        if (cor::filesystem::exists(s)) {
            DEBUG_LOCAL("File '%s' exists\n", s.c_str());
            MetaDataTable sub = Cache::get().findAndAssert(database, ta);
            sub->hashLayerCountMissing(database, stats);
        } else {
            printf("MetaDataTableImp::hashLayerCountMissing() -- missing metadata '%s'\n", s.c_str());
            stats.countInc(1); // ++
        }
    }
}


// 'depth' (this node's own layer) and 'kind' are folded into the content
// hash below -- see MetaDataMapImp::hash()'s comment for why: without
// them, a freshly created, still-empty node (e.g. a brand-new per-label
// root, or the global root right after bootstrapGlobalRoot()) hashes
// identically no matter which tree/depth/kind it belongs to, and
// NodeAddress's Cache identity (deliberately excluding both -- see
// NodeAddress::getLayer()/getKind()) then cannot tell two such nodes
// apart. 'column' is folded in for the same reason, now that FileNamer no
// longer segregates files by column (see NodeAddress::getColumn()).
void MetaDataTableImp::hash(Version &version) const {
    unsigned char hash[EVP_MAX_MD_SIZE];
    size_t depth = mNodeAddress.getLayer();
    size_t kind = (size_t) mNodeAddress.getKind();
    if (isDirectory())
        mDirectory->hash(&hash, depth, kind);
    else
        mMetaDataMap->hash(&hash, depth, kind, mNodeAddress.getColumn().getLiteral());
    version.fromHash(&hash);
}


void MetaDataTableImp::hashVersion() {
    Version version;
    hash(version);
    mNodeAddress.setVersion(version);
}


bool MetaDataTableImp::find(const DatabaseImp &database,
                       const AddressResolver &resolver,
                       ChunkRow &timePathReversed,
                       size_t index,
                       IterationDirection direction,
                       const ChunkRow &startIn) const {
    CacheLocker cl(this);

    DEBUG_LOCAL("MetaDataTableImp::find() -- index %zu, timePathReversed %s, start %s\n",
                index,
                timePathReversed.getLiteral().c_str(),
                startIn.getLiteral().c_str());

    ChunkRow start = startIn;

    // DEFENSIVE
    if (mMetaDataMap->empty()) {
        // this should never happen
        printf("MetaDataTableImp::find() -- No metadata in table!!!!!!\n");
        return false;
    }

    Chunk chunk = start.at(layerAddressed());
    MetaDataMapImp::iterator i;
    if (direction == eIterateForwards) {
        // find table entry greater or equal to chunk
        i = mMetaDataMap->lower_bound(chunk);
        if (i == mMetaDataMap->end()) {
            return false;
        }
    } else {
        // find table entry less than or equal to chunk
        i = mMetaDataMap->upper_bound(chunk);
        if (i == mMetaDataMap->begin()) {
            return false;
        }
        // if i == end(), then i-- will point to final member of table
        i--;
    }

    Chunk first = i->first;

    // compared as signed, the way the map orders its keys: the root layer's
    // chunk is negative before the origin, and compared unsigned, a root
    // of -1 found before a root of 0 looked like one after it, so the finer
    // layers kept the mark's own chunks, and a retry below rebuilt its path
    // from the mark's root rather than the one found
    const bool later = (int32_t) first > (int32_t) chunk;
    const bool earlier = (int32_t) first < (int32_t) chunk;

    // if the table entry chunk is greater than that of its timePath counterpart,
    // then a later time period is being considered, so zero out the remaining
    // components of timePath.
    // Ex.) if looking for June 13, 2020, and the first month in 2020 is August,
    // don't look for data from the 13th; look for data from the 1st. That is
    // the earliest data available after June 13 for that year.
    // Ex.) if the last month in 2020 is March, look for data from the 31st.
    // That is the latest data available before June 13 for that year.
    if (direction == eIterateForwards) {
        if (later) {
            start[layerAddressed()] = first;
            for (size_t i = 0; i < layerAddressed(); i++)
                start[i] = 0;
        }
    } else {
        if (earlier) {
            start[layerAddressed()] = first;
            for (size_t i = 0; i < layerAddressed(); i++)
                start[i] = resolver.lastChunk(0, i);
        }
    }

    timePathReversed.push_back(first);

    if (!isLeaf()) {
        MetaDataTable sub = getTable(database, i->second);
        // DEFENSIVE
#ifndef USE_INCREMENTING_NUMBERS
        if (sub->mNodeAddress.getVersion() == Version())
            throw cor::Exception("MetaDataTable::find() -- tried to create new table at '%s'",
                                 mNodeAddress.getColumn().getLiteral().c_str());
#endif
        bool r = sub->find(database, resolver, timePathReversed, index + 1, direction, start);

        // if 'start' was not found, then return the next node in the appropriate
        // direction, if any
        if (direction == eIterateForwards) {
            i++;
            if (!r && i != mMetaDataMap->end()) {
                // zero out remainder
                size_t remainder = layerAddressed() + 1;
                timePathReversed = start.zeroOut(remainder);
                start[layerAddressed()] = i->first;
                timePathReversed.push_back(i->first); // replace path
                sub = getTable(database, i->second);
                r = sub->find(database, resolver, timePathReversed, index + 1, direction, start);
            }
        } else {
            if (!r && i != mMetaDataMap->begin()) {
                i--;
                // zero out remainder
                size_t remainder = layerAddressed() + 1;
                timePathReversed = start.zeroOut(remainder);
                resolver.setToLast(start, 0, remainder);
                start[layerAddressed()] = i->first;
                timePathReversed.push_back(i->first); // replace path
                sub = getTable(database, i->second);
                r = sub->find(database, resolver, timePathReversed, index + 1, direction, start);
            }
        }
        return r;
    }

    // DEFENSIVE
#ifndef USE_INCREMENTING_NUMBERS
    if (i->second.mVersion.invalid()) {
        throw cor::Exception("MetaDataTableImp::find() -- returning entry (%s) with no version",
                             timePathReversed.getLiteral().c_str());
    }
#endif

    // leaf behavior
    return true;
}


bool MetaDataTableImp::advance(const DatabaseImp &database,
                          ChunkRow &timePath,
                          size_t index,
                          IterationDirection direction) const {
    CacheLocker cl(this);

    DEBUG_LOCAL("MetaDataTableImp::advance() %s, index %zu, timePath %s, direction %s\n",
                getLiteral().c_str(),
                index,
                timePath.getLiteral().c_str(),
                direction == eIterateBackwards ? "backwards" : "forwards");

    // this is when a node is entered for the first time;
    if (timePath.size() <= index) {
        if (mMetaDataMap->empty()) // table exists, but has no metadata entries
        {
            return false;
        }

        if (direction == eIterateForwards)
            timePath.push_back(mMetaDataMap->begin()->first);
        else
            timePath.push_back(mMetaDataMap->rbegin()->first);

        if (isLeaf())
            return true;
    }

    Chunk chunk = timePath[index];
    MetaDataMapImp::const_iterator i;
    if (direction == eIterateForwards)
        i = mMetaDataMap->lower_bound(chunk);
    else {
        i = mMetaDataMap->upper_bound(chunk);
        i--;
    }

    if (i == mMetaDataMap->end()) {
        return false;
    }

    if (!isLeaf()) {
        while (true) {
            timePath[index] = i->first;

            MetaData md = i->second;
            MetaDataTable sub = getTable(database, md);

            // DEFENSIVE
#ifndef USE_INCREMENTING_NUMBERS
            if (sub->mNodeAddress.getVersion() == Version())
                throw cor::Exception("MetaDataTable::advance() -- tried to create new table at '%s'",
                                     mNodeAddress.getColumn().getLiteral().c_str());
#endif

            // DEFENSIVE -- avoid infinite recursion
            if (sub.get() == this) {
                throw FatalException(database.getUrl(),
                                     "MetaDataTableImp::advance() -- infinite recursion detected");
            }

            if (sub->advance(database, timePath, index + 1, direction)) {
                return true;
            }

            // miss; advance to next item, if possible, or fail
            if (direction == eIterateForwards) {
                i++;
                if (i == mMetaDataMap->end()) {
                    break;
                }
            } else {
                if (i == mMetaDataMap->begin()) {
                    break;
                }
                i--;
            }
        }

        timePath.pop_back();
        return false;
    }

    // leaf behavior
    if (direction == eIterateForwards) {
        i++;
        if (i == mMetaDataMap->end()) {
            timePath.pop_back();
            return false;
        }
    } else {
        if (i == mMetaDataMap->begin()) {
            timePath.pop_back();
            return false;
        }
        i--;
    }
    timePath[index] = i->first;
    // DEFENSIVE
#ifndef USE_INCREMENTING_NUMBERS
    if (i->second.mVersion.invalid()) {
        throw cor::Exception("MetaDataTableImp::advance() -- returning entry (%s) with no version",
                             timePath.getLiteral().c_str());
    }
#endif

    return true;
}


void MetaDataTableImp::printAll(const DatabaseImp &database, std::ostream &os, unsigned indent) {
    CacheLocker cl(this);

    std::string sindent(indent, ' ');

    os << sindent << "Table " << getNodeAddress().getLiteral() << std::endl;

    // debug-only; its one caller (rootWriteExtents()'s catch block) only
    // ever dumps a resolved column's own tree, so recursion here assumes
    // that context (via the no-column getTable() overload) rather than
    // hash layers
    if (isDirectory()) {
        if (mDirectory->empty())
            os << std::endl << sindent << "    empty" << std::endl;
        else
            os << std::endl;
        for (DirectoryImp::const_iterator i = mDirectory->begin(); i != mDirectory->end(); i++) {
            os << sindent << i->first.print() << " is " << i->second.mName
               << " at version " << i->second.mVersion.getLiteral() << std::endl;
        }
        return;
    }

    if (mMetaDataMap->empty())
        os << std::endl << sindent << "    empty" << std::endl;
    else
        os << std::endl;
    for (MetaDataMapImp::const_iterator i = mMetaDataMap->begin(); i != mMetaDataMap->end(); i++) {
        os << sindent << i->first << " is at version " << i->second.mVersion.getLiteral() << std::endl;
        if (!isLeaf()) {
            MetaDataTable sub = getTable(database, i->second);

            // DEFENSIVE: avoid infinite recursion
            if (sub.get() == this) {
                throw FatalException(database.getUrl(),
                                     "MetaDataTableImp::printAll() -- infinite recursion detected");
            }
            sub->printAll(database, os, indent + 4);
        }
    }
}


// for root, this only covers the column-hash layers themselves (root, its
// Chunk layer(s), the leaf) -- a leaf's entries are hash -> Version only,
// so there is no column identity to descend further with here
size_t MetaDataTableImp::totalSize(const DatabaseImp &database) {
    DEBUG_LOCAL("MetaDataTableImp::totalSize() layer %zu\n", mNodeAddress.getLayer());
    CacheLocker cl(this);

    size_t count = 1; // one for this table itself

    if (isLeaf()) {
        count += mMetaDataMap->size();
        return count;
    }

    MetaDataMapImp::iterator i = mMetaDataMap->begin();
    for (; i != mMetaDataMap->end(); i++) {
        MetaDataTable sub = getTable(database, i->second);

        // DEFENSIVE
        if (!sub) {
            throw FatalException(database.getUrl(),
                                 "MetaDataTable::totalSize() -- empty table returned");
        }

        count += sub->totalSize(database);
    }
    return count;
}


size_t MetaDataTableImp::hashLayerTotalSize(const DatabaseImp &database) {
    DEBUG_LOCAL("MetaDataTableImp::hashLayerTotalSize() layer %zu\n", mNodeAddress.getLayer());
    CacheLocker cl(this);

    size_t count = 1; // one for this table itself

    if (isDirectory())
        // its entries are hash -> DirectoryEntry only, so there is no way
        // to reach the column each one refers to from here; nothing
        // beyond this leaf itself is walkable, matching hashLayerCountMissing()
        return count;

    // only ever called walking the column-hash layers (see
    // rootTotalSize()), whose leaf always sits at absolute layer 0
    AddressKind childKind = (layerAddressed() == 0) ? AddressKind::eDirectory : AddressKind::eGeneric;

    MetaDataMapImp::iterator i = mMetaDataMap->begin();
    for (; i != mMetaDataMap->end(); i++) {
        NodeAddress ta = hashLayerChildAddress(i->second.mPath, i->second.mVersion, layerAddressed(), childKind);
        MetaDataTable sub = Cache::get().findAndAssert(database, ta);

        count += sub->hashLayerTotalSize(database);
    }
    return count;
}


size_t MetaDataTableImp::rootTotalSize(const DatabaseImp &database) {
    // DEFENSIVE
    if (!isRoot()) {
        throw cor::Exception("MetaDataTable::rootTotalSize -- table '%s' is not root", getLiteral().c_str());
    }

    size_t count = hashLayerTotalSize(database); // the column-hash layers themselves

    std::vector<DirectoryEntry> entries;
    enumerateColumns(database, entries);
    for (const DirectoryEntry &entry : entries) {
        const ColumnName columnName(entry.mName);
        const Version &v = entry.mVersion;
        if (!v.valid())
            continue; // column exists but has no data yet
        AddressResolver resolver;
        resolver.fromJson(entry.mPolicy);

        MetaDataTable columnTop = getTable(database, columnName, resolver, MetaData(ChunkRow(), v));
        count += columnTop->totalSize(database);
    }
    return count;
}


void MetaDataTableImp::persist(const Database &database, GarbageIntent &intent) {
    DEBUG_LOCAL("MetaDataTableImp::persist() -- %s\n", getLiteral().c_str());
    Context ctx("MetaDataTable::persist");

    intent.recordNew(Garbage::Entry(mNodeAddress, isDirectory() ? FileType::eColumnMap : FileType::eMetaData));

    if (isDirectory())
        database.persistDirectory(mDirectory, mNodeAddress);
    else
        database.persistMetadata(mMetaDataMap, mNodeAddress);
}


MetaDataTableImp* MetaDataTableImp::replicate() {
    MetaDataTableImp *copy = new MetaDataTableImp(mNodeAddress);
    // do not just copy the smart pointer, allocate new contents and copy them
    if (isDirectory()) {
        copy->mDirectory.reset(new DirectoryImp());
        *(copy->mDirectory) = *mDirectory;
    } else {
        copy->mMetaDataMap.reset(new MetaDataMapImp());
        *(copy->mMetaDataMap) = *mMetaDataMap;
    }
    return copy;
}


size_t MetaDataTableImp::size() const {
    if (isDirectory())
        return mDirectory->size();
    return mMetaDataMap->size();
}


size_t MetaDataTableImp::empty() const {
    if (isDirectory())
        return mDirectory->empty();
    return mMetaDataMap->empty();
}


bool MetaDataTableImp::load(const Database &database) {
    const Version &version = mNodeAddress.getVersion();

    // DEFENSIVE
    if (!empty())
        throw cor::Exception("Load of version %s called on non-empty table %s\n", version.getLiteral().c_str(),
                             getLiteral().c_str());

    try {
        DEBUG_LOCAL("Metadata %s at version %s loading\n",
                    getLiteral().c_str(),
                    mNodeAddress.getVersion().getLiteral().c_str());

        if (isDirectory()) {
            if (!database.getDirectory(mDirectory, mNodeAddress))
                return false;
            return true;
        }

        if (!database.getMetadata(mMetaDataMap, mNodeAddress)) {
            DEBUG_LOCAL("--------- Metadata %s : no file\n", mNodeAddress.getTimePath().getLiteral().c_str());
            return false;
        }

        // create the metadata table objects, as necessary
        MetaDataMapImp::iterator ci = mMetaDataMap->begin();

        for (; ci != mMetaDataMap->end(); ci++) {
            // explicit Chunk cast: ci->first is MetaDataMapImp's signed
            // key_type (see metadata_map.h), and an ambiguous-overload
            // warning (operator+(Chunk, const ChunkRow&) vs. the builtin
            // int+int) results without it
            ChunkRow newPath = (Chunk) ci->first + mNodeAddress.getTimePath();

            DEBUG_LOCAL("MetaDataTableImp::load() -- creating new sub-table at key '%u', timepath '%s'\n",
                        (Chunk) ci->first, newPath.getLiteral().c_str());

            // every child's own path is its key prepended to this table's
            // path -- including root's children (the mid Chunk layer(s) of
            // the column-hash layers), which are ordinary nodes, not the
            // start of a fresh per-column numbering the way root's direct
            // entries used to be
            ci->second.mPath = newPath;
            DEBUG_LOCAL("Setting path for new entry to %s\n", ci->second.mPath.getLiteral().c_str());
        }

        DEBUG_LOCAL("Metadata %s loaded version %s\n",
                    mNodeAddress.getTimePath().getLiteral().c_str(),
                    version.getLiteral().c_str());
    } catch (cor::Exception &err) {
        err.setWhat("MetaDataTable::load() table '%s' : %s", getLiteral().c_str(), err.what());
        throw err;
    }

    DEBUG_LOCAL("MetaDataTableImp::load() -- complete for %s\n", getLiteral().c_str());
    return true;
}


void MetaDataTableImp::loadDocument(const std::string &document) {
    // DEFENSIVE!
    if (valid())
        throw cor::Exception("MetaDataTableImp::loadDocument() -- table is already valid");

    Json::Value v;
    Json::Reader reader;
    if (!reader.parse(document, v))
        throw cor::Exception("MetaDataTableImp::loadDocument() -- document is not JSON");

    fromJson(v);
}


void MetaDataTableImp::fromJson(const Json::Value &root) {
    mNodeAddress.fromJson(root["table"]);
    // NodeAddress::fromJson() does not restore layer/kind/column (see
    // NodeAddress::getLayer()/getKind()/getColumn()) since none are part
    // of the address's identity, so they are set here from their own
    // persisted fields instead.
    mNodeAddress.setLayer(cor::readInt("layer", root));
    mNodeAddress.setKind((AddressKind) cor::readInt("kind", root));
    mNodeAddress.setColumn(ColumnName(root["column"].asString()));
    // no longer persisted: this table's resolver is always its owning
    // column's (or, for the column-hash layers, any resolver at all -- see
    // treeDepth()), so there is nothing to load here. A "periods" key in
    // an old file, if present, is simply ignored.

    size_t depth = mNodeAddress.getLayer();
    size_t kind = (size_t) mNodeAddress.getKind();
    if (isDirectory()) {
        mDirectory.reset(new DirectoryImp());
        mDirectory->loadDocument(root["metadata"].asString(), depth, kind);
    } else {
        mMetaDataMap.reset(new MetaDataMapImp());
        mMetaDataMap->loadDocument(root["metadata"].asString(), depth, kind, mNodeAddress.getColumn().getLiteral());
    }
}


void MetaDataTableImp::toJson(Json::Value &root) const {
    root["layer"] = (unsigned int) mNodeAddress.getLayer();
    root["kind"] = (unsigned int) mNodeAddress.getKind();
    root["column"] = mNodeAddress.getColumn().getLiteral();
    mNodeAddress.toJson(root["table"]);
    std::string s;
    size_t depth = mNodeAddress.getLayer();
    size_t kind = (size_t) mNodeAddress.getKind();
    if (isDirectory())
        mDirectory->persistDocument(s, depth, kind);
    else
        mMetaDataMap->persistDocument(s, depth, kind, mNodeAddress.getColumn().getLiteral());
    root["metadata"] = s;
}


void MetaDataTableImp::saveDocument(std::string &document) const {
    Json::Value v;
    toJson(v);
    Json::FastWriter writer;
    document = writer.write(v);
}

} //  end namespace
