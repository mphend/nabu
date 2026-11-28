//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//

#include <algorithm>

#include <mcor/json_config.h>

#include "cache.h"
#include "context.h"
#include "database_imp.h"
#include "exception.h"
#include "io_op_imp.h"
#include "leak_detector.h"
#include "metadata_table.h"
#include "profiler.h"

#define DEBUG 0
#define DEBUG_LOCAL(fmt, ...) \
            do { if (DEBUG) fprintf(stderr, fmt, __VA_ARGS__); } while (0)

namespace nabu {

void print(const MetaDataTableImp::TouchedMetaDataMap &map) {
    for (MetaDataTableImp::TouchedMetaDataMap::const_iterator i = map.begin(); i != map.end(); ++i) {
        printf("%s  (%s -> %s)\n", i->first.getLiteral().c_str(),
               i->second.mOld.getLiteral().c_str(), i->second.mNew.getLiteral().c_str());
    }
}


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


MetaDataTableImp::MetaDataTableImp(const TableAddress &address) : mTableAddress(address) {
    LeakDetector::get().increment("MetaDataTableImp");

    // DEFENSIVE
    if (mTableAddress.getLayer() == TableAddress::kInvalidLayer)
        throw cor::Exception("MetaDataTableImp() -- table address '%s' has no layer set",
                             mTableAddress.getLiteral().c_str());

    if (isHashLeaf())
        mColumnHashMap.reset(new ColumnHashMapImp());
    else
        mMetaDataMap.reset(new MetaDataMapImp());

    DEBUG_LOCAL("MetaDataTableImp constructor -- %s layer %zu\n", mTableAddress.getLiteral().c_str(),
                mTableAddress.getLayer());
}


MetaDataTableImp::~MetaDataTableImp() {
    LeakDetector::get().decrement("MetaDataTableImp");
    DEBUG_LOCAL("MetaDataTableImp destructor -- %s layer %zu\n", mTableAddress.getLiteral().c_str(), mTableAddress.getLayer());
}


bool MetaDataTableImp::valid() const {
    if (isHashLeaf())
        return (bool) mColumnHashMap;
    return (bool) mMetaDataMap;
}


size_t MetaDataTableImp::chainDepth(const AddressResolver &resolver) const {
    return isColumnChain() ? AddressResolver::columnChainDepth() : resolver.layerCount(0);
}


Version MetaDataTableImp::lookupVersion(const DatabaseImp &database,
                                const AddressResolver &resolver,
                                Chunk lookupKey,
                                const nabu::ChunkRow &fullPath) {
    try {
        DEBUG_LOCAL("MetaDataTableImp::LookupVersion -- %s (layer %zu), resolving %u:%s\n",
                    getLiteral().c_str(),
                    mTableAddress.getLayer(),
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
        if ((chainDepth(resolver) - fullPath.size() + 1) == layerOfThis()) {
            return i->second.mVersion;
        } else {
            MetaDataTable sub = getTable(database, mTableAddress.getColumn(), i->second);

            // DEFENSIVE
            if (sub.get() == this) {
                throw FatalException(database.getUrl(),
                                     "MetaDataTableImp::LookupVersion -- breaking infinite loop");
            }

            size_t pathIndex = layerAddressed() - 1; // next layer down's chunk
            pathIndex -= chainDepth(resolver) - fullPath.size(); // if partial address for non-leaf is requested
            Chunk subordinateKey = fullPath.at(pathIndex);
            return sub->lookupVersion(database, resolver, subordinateKey, fullPath);
        }
    } catch (cor::Exception &err) {
        err.setWhat("MetaDataTableImp::LookupVersion() -- %s", err.what());
        throw err;
    }
}


Version MetaDataTableImp::lookupVersion(const DatabaseImp &database,
                                const Column &column,
                                const nabu::ChunkRow &fullPath) {
    try {
        CacheLocker cl(this);

        // DEFENSIVE
        if (!isRoot())
            throw cor::Exception(
                "MetaDataTableImp::LookupVersion -- arguments request root, but this is a non-root (%s) table\n",
                getLiteral().c_str());

        ColumnId columnId = column.getId();

        TableAddress ta(columnId, fullPath, Version());
        if (ta.isRoot())
            return mTableAddress.getVersion();

        if (columnId.empty()) {
            // querying a node within the column-hash chain itself (root, an
            // intermediate Chunk layer, or the .clm leaf) -- used only by
            // garbage-collection/sync code walking a bare TableAddress.
            // fullPath is whatever length that node's own path happens to
            // be (not necessarily the full chain depth), so the key to
            // consult at this node is always its last (coarsest-remaining)
            // entry -- see the analogous case just below.
            Chunk key = fullPath.back();
            // any resolver is fine here -- see chainDepth()
            return lookupVersion(database, column.getAddressResolver(), key, fullPath);
        }

        Version topVersion = lookupColumn(database, columnId);
        if (!topVersion.valid())
            return Version(); // column has never been written

        if (fullPath.empty())
            return topVersion;

        // fullPath may be shorter than a full leaf-depth path (e.g. when
        // querying an intermediate metadata table for garbage collection),
        // so the key to consult at columnTop is always fullPath's last
        // entry, not a fixed layer-derived index
        MetaDataTable columnTop = getTable(database, column, MetaData(ChunkRow(), topVersion));
        Chunk key = fullPath.back();
        return columnTop->lookupVersion(database, column.getAddressResolver(), key, fullPath);
    } catch (cor::Exception &err) {
        err.setWhat("MetaDataTableImp::LookupVersion() -- %s", err.what());
        throw err;
    }
}


Version MetaDataTableImp::lookupColumn(const Database &database, const ColumnId &columnId) {
    try {
        CacheLocker cl(this);

        // DEFENSIVE
        if (!isRoot())
            throw cor::Exception(
                "MetaDataTableImp::lookupColumn() -- called on non-root table '%s'", getLiteral().c_str());

        // turn the column ID, a long integer, into a multi-tier address of
        // bucket numbers (chunks)
        ChunkRow columnRow = AddressResolver::resolveColumnRow(columnId);

        // iterate the multi-tier address to find the version of the column root
        MetaDataTableImp *node = this;
        MetaDataTable holder; // keeps 'node' alive once we leave 'this'
        for (size_t depth = 0; depth < AddressResolver::columnChainDepth(); depth++) {
            Chunk key = columnRow.at(node->layerAddressed());
            MetaDataMapImp::const_iterator i = node->mMetaDataMap->find(key);
            if (i == node->mMetaDataMap->end())
                return Version(); // no such bucket yet -- column never written

            holder = node->getTable(database, ColumnId(), i->second);
            node = holder.get();
        }

        // 'node' is now the .clm leaf
        cor::HashValue hash = columnId.hash();
        ColumnHashMapImp::const_iterator ci = node->mColumnHashMap->find(hash);
        if (ci == node->mColumnHashMap->end())
            return Version(); // collision bucket exists, but not for this column

        return ci->second;
    } catch (cor::Exception &err) {
        err.setWhat("MetaDataTableImp::lookupColumn() -- %s", err.what());
        throw err;
    }
}


Version MetaDataTableImp::lookupLabel(const Database &database, const std::string &labelName) {
    try {
        CacheLocker cl(this);

        // DEFENSIVE
        if (!isRoot())
            throw cor::Exception(
                "MetaDataTableImp::lookupLabel() -- called on non-root table '%s'", getLiteral().c_str());

        // turn the label's name into a multi-tier address of bucket numbers
        // (chunks), exactly as lookupColumn() does for a ColumnId
        ChunkRow labelRow = AddressResolver::resolveLabelRow(labelName);
        size_t depth = AddressResolver::labelChainDepth();

        // iterate the multi-tier address to find the version of the label's
        // own root. Indexed by (depth - d - 1), the hop count from root,
        // rather than node->layerAddressed() -- unlike the column-hash
        // chain, this chain's leaf does not sit at absolute layer 0 (see
        // AddressResolver::labelHashLeafLayer()), so layerAddressed() does
        // not coincide with labelRow's own (relative) indices here.
        MetaDataTableImp *node = this;
        MetaDataTable holder; // keeps 'node' alive once we leave 'this'
        for (size_t d = 0; d < depth; d++) {
            Chunk key = labelRow.at(depth - d - 1);
            MetaDataMapImp::const_iterator i = node->mMetaDataMap->find(key);
            if (i == node->mMetaDataMap->end())
                return Version(); // no such bucket yet -- label never created

            holder = node->getTable(database, ColumnId(), i->second);
            node = holder.get();
        }

        // 'node' is now the label-hash leaf
        cor::HashValue hash = cor::Hash::of(labelName);
        ColumnHashMapImp::const_iterator ci = node->mColumnHashMap->find(hash);
        if (ci == node->mColumnHashMap->end())
            return Version(); // collision bucket exists, but not for this label

        return ci->second;
    } catch (cor::Exception &err) {
        err.setWhat("MetaDataTableImp::lookupLabel() -- %s", err.what());
        throw err;
    }
}


bool MetaDataTableImp::globalRootReaches(const Database &database, const TableAddress &target) const {
    if (mTableAddress == target)
        return true;

    // a hash-chain leaf holds HashValue -> Version entries, not further
    // table addresses to descend into
    if (isHashLeaf())
        return false;

    for (MetaDataMapImp::const_iterator i = mMetaDataMap->begin(); i != mMetaDataMap->end(); ++i) {
        MetaDataTable child = getTable(database, ColumnId(), i->second);
        if (child->globalRootReaches(database, target))
            return true;
    }
    return false;
}


cor::TimeRange MetaDataTableImp::extents(const DatabaseImp &database, const Version &version, Side side) {
    try {
        DEBUG_LOCAL("MetaDataTableImp::Extents layer %zu, table %s, request version %s, %s side\n",
                    mTableAddress.getLayer(),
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
                    std::string fileName = database.getFileNamer().nameOf(TableAddress(mTableAddress.getColumn(),
                                                                              firstEntry->second.mPath,
                                                                              firstEntry->second.mVersion),
                                                                          FileType::eData);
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
                    std::string fileName = database.getFileNamer().nameOf(TableAddress(mTableAddress.getColumn(),
                                                                              finalEntry->second.mPath,
                                                                              finalEntry->second.mVersion),
                                                                          FileType::eData);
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
            MetaDataTable firstSub = getTable(database, mTableAddress.getColumn(), firstEntry->second);
            MetaDataTable finalSub = getTable(database, mTableAddress.getColumn(), finalEntry->second);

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


cor::TimeRange MetaDataTableImp::rootWriteExtents(DatabaseImp &database, const Column &column) {
    try {
        DEBUG_LOCAL("MetaDataTableImp::RootWriteExtents %s\n",
                    column.getId().string().c_str());

        CacheLocker cl(this);

        Version v = lookupColumn(database, column.getId());
        if (!v.valid())
            return cor::TimeRange(); // no data

        MetaDataTable sub = getTable(database, column, MetaData(ChunkRow(), v));
        cor::TimeRange tr = sub->extents(database, v, eBoth);

        return tr;
    } catch (cor::Exception &err) {
        err.setWhat("MetaDataTableImp::RootWriteExtents() %s -- %s", column.getId().string().c_str(), err.what());
        printAll(database, std::cout);
        throw err;
    }
}


bool MetaDataTableImp::hasColumn(const DatabaseImp &database, const ColumnId &column) {
    CacheLocker cl(this);
    return lookupColumn(database, column).valid();
}


namespace {
// the two chain-relative helpers rootFind()/rootAdvance() delegate to, and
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
                           const Column &column,
                           IterationDirection direction,
                           const cor::Time &mark) {
    try {
        DEBUG_LOCAL("MetaDataTableImp::RootFind %s %s %s\n",
                    column.getId().string().c_str(),
                    direction == eIterateForwards? "after" : "before",
                    mark.print().c_str());

        CacheLocker cl(this);

        Version v = lookupColumn(database, column.getId());
        if (!v.valid())
            return false;

        MetaDataTable columnTop = getTable(database, column, MetaData(ChunkRow(), v));

        return rootFindImp(database, column.getAddressResolver(), timePath, columnTop, direction, mark);
    } catch (cor::Exception &err) {
        err.setWhat("MetaDataTableImp::RootFind() -- %s", err.what());
        throw err;
    }
}


bool MetaDataTableImp::rootAdvance(const DatabaseImp &database,
                              ChunkRow &timePath,
                              const Column &column,
                              IterationDirection direction) {
    DEBUG_LOCAL("MetaDataTableImp::RootAdvance  %s:%s %s\n",
                column.getId().string().c_str(),
                timePath.getLiteral().c_str(),
                direction == eIterateForwards ? "forwards" : "backwards");

    try {
        CacheLocker cl(this);

        Version v = lookupColumn(database, column.getId());
        if (!v.valid())
            return false;

        MetaDataTable columnTop = getTable(database, column, MetaData(ChunkRow(), v));

        return rootAdvanceImp(database, timePath, columnTop, direction);
    } catch (cor::Exception &err) {
        err.setWhat("MetaDataTable::RootAdvance() -- %s", err.what());
        throw err;
    }
}


MetaDataTable MetaDataTableImp::getTable(const Database &database, const ColumnId &column,
                                         const MetaData &metaData) const {
    TableAddress ta(column, metaData.mPath, metaData.mVersion);
    // the child is always exactly one layer below this table
    ta.setLayer(layerAddressed());
    MetaDataTable sub = Cache::get().find(database, ta);

    return sub;
}


MetaDataTable MetaDataTableImp::getTable(const Database &database, const Column &column, const MetaData &metaData) const {
    TableAddress ta(column.getId(), metaData.mPath, metaData.mVersion);
    // entering this column's own tree fresh, at its topmost table
    ta.setLayer(column.getAddressResolver().layerCount(0));
    MetaDataTable sub = Cache::get().find(database, ta);

    return sub;
}


void MetaDataTableImp::commit(const DatabaseImp &database,
                         const ChunkRow &writtenLeaf,
                         const Version &leafVersion,
                         std::map<size_t, TouchedMetaDataMap> &touched) {
    try {
        Context ctx("MetaDataTable::Commit %s, leaf %s", mTableAddress.getColumn().string().c_str(),
                    writtenLeaf.getLiteral().c_str());
        CacheLocker cl(this);

        DEBUG_LOCAL("MetaDataTableImp::Commit layer %zu\n", mTableAddress.getLayer());
        DEBUG_LOCAL("    committing leaf %s:%s\n", mTableAddress.getColumn().string().c_str(),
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
            sub = getTable(database, mTableAddress.getColumn(), i->second);

            // DEFENSIVE -- avoid infinite recursion
            if (sub.get() == this) {
                throw FatalException(database.getUrl(),
                                     "MetaDataTableImp::Commit -- breaking infinite loop");
            }

            TableAddress subAddress = sub->getTableAddress();

            TableAddress addressOnly = subAddress;
            addressOnly.zero();
            if (touched[layerAddressed()].find(addressOnly) == touched[layerAddressed()].end()) {
                TableAddress newVersion = subAddress;
                newVersion.newVersion();
                VersionPair entry;
                entry.mOld = subAddress.getVersion();
                entry.mNew = newVersion.getVersion();
                touched[layerAddressed()][addressOnly] = entry;

                DEBUG_LOCAL("Creating new table %s from old table %s\n",
                            newVersion.getLiteral().c_str(), subAddress.getLiteral().c_str());

                // create new table with next version, and put it in the cache
                MetaDataTable advanced(sub->replicate()); // replicate a new one
                advanced->mTableAddress = newVersion; // with a new version
                // and update the version in this container so that it will be
                // used hereafter
                i->second.mVersion = advanced->mTableAddress.getVersion();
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
        Context ctx("MetaDataTable::Remove %s, leaf %s", mTableAddress.getColumn().string().c_str(),
                    erasedLeaf.getLiteral().c_str());
        CacheLocker cl(this);

        DEBUG_LOCAL("Remove layer %zu\n", mTableAddress.getLayer());

        size_t r = 0;

        Chunk localKey = erasedLeaf.at(layerAddressed());

        MetaDataMapImp::iterator i = mMetaDataMap->find(localKey);

        if (i != mMetaDataMap->end()) {
            if (isLeaf()) {
                TableAddress ta(mTableAddress.getColumn(), erasedLeaf, i->second.mVersion);
                DEBUG_LOCAL("Putting data at %s (%s) in garbage\n", erasedLeaf.getLiteral().c_str(),
                            ta.getLiteral().c_str());
                removedFiles.insert(Garbage::Entry(ta, FileType::eData));

                // DEFENSIVE; should exist
                if (mMetaDataMap->erase(localKey) != 1) {
                    throw cor::Exception(
                        "MetaDataTableImp::Remove() -- Erasure of leaf node '%s' had no entry in table %s",
                        std::to_string(localKey).c_str(), mTableAddress.getLiteral().c_str());
                }

                r++;
            } else {
                MetaDataTable sub;
                sub = getTable(database, mTableAddress.getColumn(), i->second);

                // DEFENSIVE -- avoid infinite recursion
                if (sub.get() == this) {
                    throw FatalException(database.getUrl(),
                                         "MetaDataTableImp::Remove -- breaking infinite loop");
                }

                TableAddress subAddress = sub->getTableAddress();
                TableAddress addressOnly = subAddress;
                addressOnly.zero();

                // only increment version for removal once
                TouchedMetaDataMap &touchedThisLayer = touched[layerAddressed()];
                if (touchedThisLayer.find(addressOnly) == touchedThisLayer.end()) {
                    TableAddress newVersion = subAddress;
                    newVersion.newVersion();
                    VersionPair entry;
                    entry.mOld = subAddress.getVersion();
                    entry.mNew = newVersion.getVersion();
                    touchedThisLayer[addressOnly] = entry;

                    DEBUG_LOCAL("Creating new table %s from old table %s\n",
                                newVersion.getLiteral().c_str(), subAddress.getLiteral().c_str());

                    // create new table with next version, and put it in the cache
                    MetaDataTable advanced(sub->replicate()); // replicate a new one
                    advanced->mTableAddress = newVersion; // with a new version
                    // and update the version in this container so that it will be
                    // used hereafter
                    i->second.mVersion = advanced->mTableAddress.getVersion();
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

                    TableAddress ta = sub->getTableAddress();
                    //printf("Putting metadata %s in garbage\n", ta.getLiteral().c_str());
                    removedFiles.insert(Garbage::Entry(ta, FileType::eMetaData));

                    // DEFENSIVE
                    if (touchedThisLayer.find(addressOnly) == touchedThisLayer.end())
                        throw cor::Exception("Remove -- table not found\n");

                    TableAddress oldTa = ta;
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
                                 getTableAddress().getLiteral().c_str());
        }

        return r;
    } catch (cor::Exception &err) {
        err.setWhat("MetaDataTableImp::Remove() -- %s", err.what());
        throw err;
    }
}


void MetaDataTableImp::rootCommit(DatabaseImp &database,
                             const Column &column,
                             const std::map<ChunkRow, Garbage::Entry> &writtenLeaves,
                             const cor::TimeRange &extent) {
    try {
        const ColumnId &columnId = column.getId();
        const AddressResolver &columnAddressResolver = column.getAddressResolver();

        Context ctx("MetaDataTable::RootCommit %s %s",
                    columnId.string().c_str(),
                    extent.print().c_str());
        DEBUG_LOCAL("MetaDataTableImp::RootCommit %s committing %zu leaves\n",
                    columnId.string().c_str(),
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
        // * Finally, walk the column-hash chain (this root, its
        //   intermediate Chunk layer(s), and the .clm leaf), updating each
        //   with the new topmost-table version

        // this is the newly replicated node, so create a new (placeholder)
        // version; its final (hashed) version is assigned by LabelImp::commit()
        mTableAddress.newVersion();

        // an empty column is the bootstrap sentinel used to create the
        // (still-empty) root's very first persisted version -- there is no
        // column to resolve or commit
        if (columnId.empty())
            return;

        std::map<size_t, TouchedMetaDataMap> touchedMetaData;

        CacheDisabler cacheDisabled;

        Version oldColumnTopVersion = lookupColumn(database, columnId);
        bool newColumn = !oldColumnTopVersion.valid();

        MetaDataTable columnTop;
        if (newColumn) {
            TableAddress ta(columnId, ChunkRow(), Version());
            ta.newVersion();
            ta.setLayer(columnAddressResolver.layerCount(0));
            columnTop = MetaDataTable(new MetaDataTableImp(ta));
            Cache::get().put(columnTop);
        } else {
            MetaDataTable existing = getTable(database, column, MetaData(ChunkRow(), oldColumnTopVersion));
            TableAddress newTa = existing->getTableAddress();
            newTa.newVersion();

            MetaDataTable advanced(existing->replicate());
            advanced->mTableAddress = newTa;
            Cache::get().put(advanced);
            columnTop = advanced;
        }

        // record columnTop itself as a synthetic 'touched' entry, one layer
        // above every ordinary time-tree layer it will end up touching, so
        // the walk-up-and-persist loop below hashes/persists/renames it
        // through the exact same shared mechanism as everything beneath it
        {
            TableAddress addressOnly = columnTop->getTableAddress();
            addressOnly.zero();
            VersionPair entry;
            entry.mOld = oldColumnTopVersion; // invalid Version() for a brand-new column
            entry.mNew = columnTop->getTableAddress().getVersion();
            touchedMetaData[columnAddressResolver.layerCount(0)][addressOnly] = entry;
        }

        // commit written files
        {
            std::map<ChunkRow, Garbage::Entry>::const_iterator i = writtenLeaves.begin();

            for (; i != writtenLeaves.end(); i++) {
                columnTop->commit(database, i->first, i->second.mTableAddress.getVersion(), touchedMetaData);
            }
        }

        std::set<Garbage::Entry> garbage;

        // commit removed files
        ChunkRow timePath;
        if (rootFindImp(database, columnAddressResolver, timePath, columnTop, eIterateForwards, extent.first())) {
            while (timePath.valid()) {
                // check for going past the extents
                cor::Time tpBegin = cor::Time(columnAddressResolver.reconstruct(0, timePath).first());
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
                    TableAddress ta = j->first;
                    ta.setVersion(j->second.mNew);
                    // the touched map is keyed by layer -- i->first is
                    // exactly this address's own layer
                    ta.setLayer(i->first);
                    table = Cache::get().find(database, ta);
                }

                // DEFENSIVE
                if (table->mMetaDataMap->empty()) {
                    throw cor::Exception("Persisting a table (%s) with no entries",
                                         table->mTableAddress.getLiteral().c_str());
                }

                Version newVersion;
                table->hash(newVersion);

                // put old version in garbage (a brand-new column's placeholder
                // 'old' version is invalid, and simply will not match any file)
                TableAddress garbageTA = table->getTableAddress();
                garbageTA.setVersion(j->second.mOld);
                Garbage::Entry ge(garbageTA, FileType::eMetaData);
                garbage.insert(ge);

                // update table and clear it from cache (its name is being changed)
                Cache::get().remove(table);
                table->mTableAddress.setVersion(newVersion);
                Cache::get().put(table);

                // persist the table
                table->persist(database);

                // find portion of 'table's time path that will be the key for 'table' in its parent
                TableAddress addressOnly = table->getTableAddress();
                addressOnly.zero(); // zero out version, leaving just column+path

                // this table is columnTop itself: capture its final version
                // for the column-hash-chain update below, and stop -- there
                // is no further parent within this touched-map machinery
                {
                    TableAddress columnTopAddressOnly = columnTop->getTableAddress();
                    columnTopAddressOnly.zero();
                    if (addressOnly == columnTopAddressOnly) {
                        newColumnTopVersion = newVersion;
                        continue;
                    }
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
                bool parentIsColumnTop = (i->first == columnAddressResolver.layerCount(0) - 1);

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
                    Chunk entryKey = table->getTableAddress().getTimePath().front();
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
                    TableAddress parentTa = addressOnly;
                    parentTa.setTimePath(parentTimePath);

                    TouchedMetaDataMap::const_iterator it = inext->second.find(parentTa);
                    // DEFENSIVE; should be impossible
                    if (it == inext->second.end()) {
                        throw FatalException(database.getUrl(),
                                             "MetaDataTable::RootCommit() -- missing parent entry in TouchedMetaData");
                    }

                    // adjustedTa is the new table address; the UUID, not the data hash
                    TableAddress adjustedTa(it->first);
                    adjustedTa.setVersion(it->second.mNew);
                    // inext->first is the parent's own layer
                    adjustedTa.setLayer(inext->first);

                    // adjustedTable is the parent table which needs the entry updated to the hash
                    MetaDataTable adjustedTable = Cache::get().find(database, adjustedTa);

                    // entryKey is the chunk in the parent table that refers to the child whose
                    // version is being changed from UUID to data hash
                    Chunk entryKey = table->getTableAddress().getTimePath().front();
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

        // ---- column-hash chain update: walk root (this) -> intermediate
        // ---- Chunk layer(s) -> .clm leaf, updating each with the new
        // ---- columnTop version
        {
            ChunkRow columnRow = AddressResolver::resolveColumnRow(columnId);
            size_t depth = AddressResolver::columnChainDepth();

            MetaDataTableImp *node = this;
            std::vector<MetaDataTable> holders;
            std::vector<Version> oldVersions; // version each holder had before being replicated here
            for (size_t d = 0; d < depth; d++) {
                Chunk key = columnRow.at(node->layerAddressed());
                MetaDataMapImp::iterator ci = node->mMetaDataMap->find(key);

                MetaDataTable childOld;
                Version oldVersion; // invalid for a brand-new bucket
                if (ci == node->mMetaDataMap->end()) {
                    // brand-new bucket at this depth
                    ChunkRow childPath = columnRow.rootDownTo(depth - d - 1);

                    TableAddress ta(ColumnId(), childPath, Version());
                    ta.newVersion();
                    ta.setLayer(depth - d - 1);
                    childOld = MetaDataTable(new MetaDataTableImp(ta));
                } else {
                    childOld = node->getTable(database, ColumnId(), ci->second);
                    oldVersion = childOld->getTableAddress().getVersion();
                }

                MetaDataTable childNew(childOld->replicate());
                TableAddress childNewTa = childOld->getTableAddress();
                childNewTa.newVersion();
                childNew->mTableAddress = childNewTa;
                Cache::get().put(childNew);

                (*node->mMetaDataMap)[key] = MetaData(childOld->getPath(), childNewTa.getVersion());

                holders.push_back(childNew);
                oldVersions.push_back(oldVersion);
                node = childNew.get();
            }

            // 'node' is now the (replicated) .clm leaf
            cor::HashValue hash = columnId.hash();
            (*node->mColumnHashMap)[hash] = newColumnTopVersion;

            // hash/persist/rename the chain from the .clm leaf back up to
            // (but not including) root, whose own entries are updated as we
            // go and whose own hash/persist happens in LabelImp::commit()
            for (size_t d = 0; d < depth; d++) {
                size_t idx = depth - 1 - d;
                MetaDataTableImp *cur = holders[idx].get();

                Version freshVersion;
                cur->hash(freshVersion);

                if (oldVersions[idx].valid()) {
                    TableAddress oldTa = cur->getTableAddress();
                    oldTa.setVersion(oldVersions[idx]);
                    garbage.insert(Garbage::Entry(oldTa, cur->isHashLeaf() ? FileType::eColumnMap : FileType::eMetaData));
                }

                Cache::get().remove(holders[idx]);
                cur->mTableAddress.setVersion(freshVersion);
                Cache::get().put(holders[idx]);
                cur->persist(database);

                // update the parent's entry (root if d == depth-1, else the
                // next intermediate layer we already hold) to point at this
                // freshly hashed version
                MetaDataTableImp *parent = (d == depth - 1) ? this : holders[idx - 1].get();
                Chunk parentKey = columnRow.at(parent->layerAddressed());
                (*parent->mMetaDataMap)[parentKey] = MetaData(cur->getPath(), freshVersion);
            }
        }

        // safe to delete garbage created by this commit
        database.getGarbage().insert(garbage);
    } catch (cor::Exception &err) {
        err.setWhat("MetaDataTableImp::RootCommit() -- %s", err.what());
        throw err;
    }
}


void MetaDataTableImp::rootCommitLabel(DatabaseImp &database,
                                       const std::string &labelName,
                                       const Version &newLabelVersion) {
    try {
        Context ctx("MetaDataTable::RootCommitLabel %s", labelName.c_str());

        // DEFENSIVE
        if (!isRoot())
            throw cor::Exception("MetaDataTableImp::RootCommitLabel() -- called on non-root table '%s'",
                                 getLiteral().c_str());

        // this is the newly replicated global root, so create a new
        // (placeholder) version; its final (hashed) version is assigned
        // by DatabaseImp::updateGlobalRoot()
        mTableAddress.newVersion();

        std::set<Garbage::Entry> garbage;

        // walk root (this) -> intermediate Chunk layer(s) -> label-hash
        // leaf, updating each with labelName's new version -- mirrors
        // rootCommit()'s column-hash chain update one layer up, with the
        // leaf placed at AddressResolver::labelHashLeafLayer() (not 0)
        ChunkRow labelRow = AddressResolver::resolveLabelRow(labelName);
        size_t depth = AddressResolver::labelChainDepth();
        size_t leafLayer = AddressResolver::labelHashLeafLayer();

        // indexed by (depth - d - 1), the hop count from root, rather than
        // node->layerAddressed() -- see lookupLabel() for why the two
        // don't coincide here the way they do for the column-hash chain
        MetaDataTableImp *node = this;
        std::vector<MetaDataTable> holders;
        std::vector<Version> oldVersions; // version each holder had before being replicated here
        for (size_t d = 0; d < depth; d++) {
            Chunk key = labelRow.at(depth - d - 1);
            MetaDataMapImp::iterator ci = node->mMetaDataMap->find(key);

            MetaDataTable childOld;
            Version oldVersion; // invalid for a brand-new bucket
            if (ci == node->mMetaDataMap->end()) {
                // brand-new bucket at this depth
                ChunkRow childPath = labelRow.rootDownTo(depth - d - 1);

                TableAddress ta(ColumnId(), childPath, Version());
                ta.newVersion();
                ta.setLayer(leafLayer + (depth - d - 1));
                childOld = MetaDataTable(new MetaDataTableImp(ta));
            } else {
                childOld = node->getTable(database, ColumnId(), ci->second);
                oldVersion = childOld->getTableAddress().getVersion();
            }

            MetaDataTable childNew(childOld->replicate());
            TableAddress childNewTa = childOld->getTableAddress();
            childNewTa.newVersion();
            childNew->mTableAddress = childNewTa;
            Cache::get().put(childNew);

            (*node->mMetaDataMap)[key] = MetaData(childOld->getPath(), childNewTa.getVersion());

            holders.push_back(childNew);
            oldVersions.push_back(oldVersion);
            node = childNew.get();
        }

        // 'node' is now the (replicated) label-hash leaf
        cor::HashValue hash = cor::Hash::of(labelName);
        if (newLabelVersion.valid())
            (*node->mColumnHashMap)[hash] = newLabelVersion;
        else
            node->mColumnHashMap->erase(hash); // label deleted -- clear its entry

        // hash/persist/rename the chain from the leaf back up to (but not
        // including) root, whose own entry is updated as we go and whose
        // own hash/persist happens in DatabaseImp::updateGlobalRoot()
        for (size_t d = 0; d < depth; d++) {
            size_t idx = depth - 1 - d;
            MetaDataTableImp *cur = holders[idx].get();

            Version freshVersion;
            cur->hash(freshVersion);

            if (oldVersions[idx].valid()) {
                TableAddress oldTa = cur->getTableAddress();
                oldTa.setVersion(oldVersions[idx]);
                garbage.insert(Garbage::Entry(oldTa, cur->isHashLeaf() ? FileType::eColumnMap : FileType::eMetaData));
            }

            Cache::get().remove(holders[idx]);
            cur->mTableAddress.setVersion(freshVersion);
            Cache::get().put(holders[idx]);
            cur->persist(database);

            // update the parent's entry (root if d == depth-1, else the
            // next intermediate layer we already hold) to point at this
            // freshly hashed version. 'idx' is cur's own hop count from
            // root (see the descent loop above), which is exactly the key
            // index parent used to reach it.
            MetaDataTableImp *parent = (d == depth - 1) ? this : holders[idx - 1].get();
            Chunk parentKey = labelRow.at(depth - idx - 1);
            (*parent->mMetaDataMap)[parentKey] = MetaData(cur->getPath(), freshVersion);
        }

        // safe to delete garbage created by this commit
        database.getGarbage().insert(garbage);
    } catch (cor::Exception &err) {
        err.setWhat("MetaDataTableImp::RootCommitLabel() -- %s", err.what());
        throw err;
    }
}


size_t MetaDataTableImp::deleteUnused(DatabaseImp &database) {
    DEBUG_LOCAL("MetaDataTableImp::DeleteUnused() layer %zu\n", mTableAddress.getLayer());

    size_t removed = 0;

    if (isHashLeaf())
        return removed; // .clm leaves hold Versions of column time-trees, keyed only by
                         // hash -- there is no ColumnId here to descend with; see
                         // rootDeleteUnused(), which resolves columns via a ColumnTable
                         // the way rootPullUniqueNodes()/rootCountMissing()/rootTotalSize() do

    MetaDataMapImp::iterator i = mMetaDataMap->begin();
    for (; i != mMetaDataMap->end(); i++) {
        if (!isLeaf()) {
            TableAddress ta(mTableAddress.getColumn(), i->second.mPath, i->second.mVersion);
            ta.setLayer(layerAddressed());
            // Directly access cache, rather than using getTable, so that if the
            // table is already deleted, a new empty one will not be created
            MetaDataTable sub = Cache::get().at(database, ta);
            if (!sub)
                continue; // table already deleted

            if (!database.versionInUse(sub->mTableAddress)) {
                removed += sub->deleteUnused(database);
                {
                    std::string s = database.getFileNamer().nameOf(sub->mTableAddress,
                                                                   sub->isHashLeaf() ? FileType::eColumnMap : FileType::eMetaData);
                    removed += cor::filesystem::remove(s);
                    // remove the table from the cache
                    Cache::get().remove(sub);
                }
            }
        } else {
            TableAddress ta(mTableAddress.getColumn(), i->second.mPath, i->second.mVersion);
            if (!database.versionInUse(ta)) {
                std::string s = database.getFileNamer().nameOf(ta, FileType::eData);
                removed += cor::filesystem::remove(s);
            }
        }
    }
    return removed;
}


size_t MetaDataTableImp::rootDeleteUnused(DatabaseImp &database, const ColumnTable &columnTable) {
    DEBUG_LOCAL("MetaDataTableImp::rootDeleteUnused()%s\n", "");

    // DEFENSIVE
    if (!isRoot()) {
        throw cor::Exception("MetaDataTable::rootDeleteUnused -- table '%s' is not root", getLiteral().c_str());
    }

    size_t removed = 0;

    // the column-hash chain below cannot reach per-column data on its own
    // (a .clm entry has no ColumnId, only a hash) -- so walk each known
    // column's own time-tree too, exactly as rootPullUniqueNodes()/
    // rootCountMissing()/rootTotalSize() do
    for (ColumnTable::const_iterator ci = columnTable.begin(); ci != columnTable.end(); ++ci) {
        ColumnId columnId = ci->second->getId();
        Version v = lookupColumn(database, columnId);
        if (!v.valid())
            continue; // column exists but has no data at this (possibly historical) root

        TableAddress columnTopTa(columnId, ChunkRow(), v);
        columnTopTa.setLayer(ci->second->getAddressResolver().layerCount(0));
        // Directly access cache, rather than getTable(), so that a column top
        // already swept via another branch/tag sharing this ColumnId is not
        // recreated empty
        MetaDataTable columnTop = Cache::get().at(database, columnTopTa);
        if (!columnTop)
            continue; // already deleted

        if (!database.versionInUse(columnTop->mTableAddress)) {
            removed += columnTop->deleteUnused(database);
            std::string s = database.getFileNamer().nameOf(columnTop->mTableAddress, FileType::eMetaData);
            removed += cor::filesystem::remove(s);
            Cache::get().remove(columnTop);
        }
    }

    // now that data has been deleted, do the same for the column version metadata,
    // which is what this root holds
    removed += deleteUnused(database);

    return removed;
}


CopyStats MetaDataTableImp::rootPullUniqueNodes(const Database &source,
                                      DatabaseImp &destination,
                                      const ColumnTable &columnTable) {
    DEBUG_LOCAL("MetaDataTableImp::RootPullUniqueNodes() remote '%s'\n",
                destination.getUrl().getLiteral().c_str());

    // DEFENSIVE
    if (!isRoot()) {
        throw cor::Exception("MetaDataTable::RootPullUniqueNodes -- table '%s' is not root", getLiteral().c_str());
    }

    CopyStats copied;
    if (!destination.versionInUse(getTableAddress())) {
        copied += pullUniqueNodes(source, destination);

        destination.copyFileFrom(source, getTableAddress(), FileType::eMetaData);

        copied.mCopied++;
    }
    copied.mCompared++;

    // the column-hash chain above cannot reach per-column data on its own
    // (a .clm entry has no ColumnId, only a hash) -- so walk each known
    // column's own time-tree independently, entered via lookupColumn()
    for (ColumnTable::const_iterator ci = columnTable.begin(); ci != columnTable.end(); ++ci) {
        ColumnId columnId = ci->second->getId();
        Version v = lookupColumn(source, columnId);
        if (!v.valid())
            continue; // column exists but has no data yet on the source

        TableAddress columnTopTa(columnId, ChunkRow(), v);
        columnTopTa.setLayer(ci->second->getAddressResolver().layerCount(0));
        if (!destination.versionInUse(columnTopTa)) {
            MetaDataTable columnTop = Cache::get().find(source, columnTopTa);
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
    DEBUG_LOCAL("MetaDataTableImp::PullUniqueNodes() layer %zu\n", mTableAddress.getLayer());

    CopyStats copied;

    if (isHashLeaf()) {
        // .clm leaves have no further metadata children to descend into
        copied.mCompared++;
        return copied;
    }

    MetaDataMap diffs = MetaDataMap(new MetaDataMapImp());
    *diffs.get() = *mMetaDataMap.get();

    destination.getUnusedVersions(mTableAddress, diffs);
    copied.mCompared++;

    MetaDataMapImp::iterator i = diffs->begin();
    for (; i != diffs->end(); i++) {
        if (!isLeaf()) {
            MetaDataTable sub = getTable(source, mTableAddress.getColumn(), i->second);
            if (!destination.versionInUse(sub->mTableAddress)) {
                copied += sub->pullUniqueNodes(source, destination);

                destination.copyFileFrom(source, sub->mTableAddress,
                                         sub->isHashLeaf() ? FileType::eColumnMap : FileType::eMetaData);
            }
        } else {
            TableAddress ta(mTableAddress.getColumn(), i->second.mPath, i->second.mVersion);
            destination.copyFileFrom(source, ta, FileType::eData);
        }
    }

    copied.mCopied += diffs->size();
    return copied;
}


CopyStats MetaDataTableImp::rootPushUniqueNodes(const DatabaseImp &source,
                                      Database &destination,
                                      const ColumnTable &columnTable) {
    DEBUG_LOCAL("MetaDataTableImp::RootPushUniqueNodes() source '%s', destination '%s'\n",
                source.getLiteral().c_str(), destination.getLiteral().c_str());

    // DEFENSIVE
    if (!isRoot()) {
        throw cor::Exception("MetaDataTable::RootPushUniqueNodes -- table '%s' is not root", getLiteral().c_str());
    }

    CopyStats copied;
    if (!destination.versionInUse(getTableAddress())) {
        copied += pushUniqueNodes(source, destination);

        source.copyFileTo(destination, getTableAddress(), FileType::eMetaData);

        copied.mCopied++;
    }
    copied.mCompared++;

    // see rootPullUniqueNodes() -- the column-hash chain alone cannot reach
    // per-column data, so walk each known column's own time-tree too
    for (ColumnTable::const_iterator ci = columnTable.begin(); ci != columnTable.end(); ++ci) {
        ColumnId columnId = ci->second->getId();
        Version v = lookupColumn(source, columnId);
        if (!v.valid())
            continue; // column exists but has no data yet on the source

        TableAddress columnTopTa(columnId, ChunkRow(), v);
        columnTopTa.setLayer(ci->second->getAddressResolver().layerCount(0));
        if (!destination.versionInUse(columnTopTa)) {
            MetaDataTable columnTop = Cache::get().find(source, columnTopTa);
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
    DEBUG_LOCAL("MetaDataTableImp::PushUniqueNodes() layer %zu, table %s\n", mTableAddress.getLayer(), getLiteral().c_str());

    CopyStats copied;

    if (isHashLeaf()) {
        copied.mCompared++;
        return copied;
    }

    MetaDataMap diffs = MetaDataMap(new MetaDataMapImp());
    *diffs.get() = *mMetaDataMap.get();

    destination.getUnusedVersions(mTableAddress, diffs);
    copied.mCompared++;

    MetaDataMapImp::iterator i = diffs->begin();
    for (; i != diffs->end(); i++) {
        if (!isLeaf()) {
            MetaDataTable sub = getTable(source, mTableAddress.getColumn(), i->second);
            if (!destination.versionInUse(sub->mTableAddress)) {
                copied += sub->pushUniqueNodes(source, destination);
                source.copyFileTo(destination, sub->mTableAddress,
                                  sub->isHashLeaf() ? FileType::eColumnMap : FileType::eMetaData);
            }
        } else {
            TableAddress ta(mTableAddress.getColumn(), i->second.mPath, i->second.mVersion);
            source.copyFileTo(destination, ta, FileType::eData);
        }
    }

    copied.mCopied += diffs->size();

    return copied;
}


void MetaDataTableImp::rootCountMissing(const DatabaseImp &database, AsyncStatus &stats, const ColumnTable &columnTable) {
    DEBUG_LOCAL("MetaDataTableImp::rootCountMissing()%s\n", "");

    // DEFENSIVE
    if (!isRoot()) {
        throw cor::Exception("MetaDataTable::rootCountMissing -- table '%s' is not root", getLiteral().c_str());
    }

    std::string s = database.getFileNamer().nameOf(getTableAddress(), FileType::eMetaData);
    stats.processedInc(1); // ++
    if (cor::filesystem::exists(s)) {
        countMissing(database, stats);
    } else {
        stats.countInc(1); // ++
        DEBUG_LOCAL("MetaDataTableImp::rootCountMissing() -- missing root metadata '%s'\n", s.c_str());
    }

    // the column-hash chain above cannot reach per-column data on its own
    // (see rootTotalSize()), so check each known column's own time-tree too
    for (ColumnTable::const_iterator ci = columnTable.begin(); ci != columnTable.end(); ++ci) {
        ColumnId columnId = ci->second->getId();
        Version v = lookupColumn(database, columnId);
        if (!v.valid())
            continue; // column exists but has no data yet

        TableAddress columnTopTa(columnId, ChunkRow(), v);
        std::string cs = database.getFileNamer().nameOf(columnTopTa, FileType::eMetaData);
        stats.processedInc(1); // ++
        if (cor::filesystem::exists(cs)) {
            MetaDataTable columnTop = getTable(database, *ci->second, MetaData(ChunkRow(), v));
            columnTop->countMissing(database, stats);
        } else {
            stats.countInc(1); // ++
            DEBUG_LOCAL("MetaDataTableImp::rootCountMissing() -- missing column root '%s'\n", cs.c_str());
        }
    }
}


void MetaDataTableImp::countMissing(const DatabaseImp &database, AsyncStatus &stats) {
    DEBUG_LOCAL("MetaDataTableImp::countMissing() layer %zu\n", mTableAddress.getLayer());

    if (isHashLeaf())
        return;

    MetaDataMapImp::iterator i = mMetaDataMap->begin();
    for (; i != mMetaDataMap->end(); i++) {
        if (!isLeaf()) {
            TableAddress ta(mTableAddress.getColumn(), i->second.mPath, i->second.mVersion);
            bool childIsColumnHashLeaf = ta.getColumn().empty() &&
                                         (ta.getTimePath().size() == AddressResolver::columnChainDepth());
            std::string s = database.getFileNamer().nameOf(ta, childIsColumnHashLeaf ? FileType::eColumnMap : FileType::eMetaData);
            stats.processedInc(1); // ++
            if (cor::filesystem::exists(s)) {
                DEBUG_LOCAL("File '%s' exists\n", s.c_str());
                MetaDataTable sub = getTable(database, mTableAddress.getColumn(), i->second);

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
            TableAddress ta(mTableAddress.getColumn(), i->second.mPath, i->second.mVersion);
            std::string s = database.getFileNamer().nameOf(ta, FileType::eData);
            if (!cor::filesystem::exists(s)) {
                printf("MetaDataTableImp::countMissing() -- missing data '%s'\n", s.c_str());
                stats.countInc(1); // ++
            }
            stats.processedInc(1); // ++
        }
    }
}


void MetaDataTableImp::hash(Version &version) const {
    unsigned char hash[EVP_MAX_MD_SIZE];
    if (isHashLeaf())
        mColumnHashMap->hash(&hash);
    else
        mMetaDataMap->hash(&hash);
    version.fromHash(&hash);
}


void MetaDataTableImp::hashVersion() {
    Version version;
    hash(version);
    mTableAddress.setVersion(version);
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

    // if the table entry chunk is greater than that of its timePath counterpart,
    // then a later time period is being considered, so zero out the remaining
    // components of timePath.
    // Ex.) if looking for June 13, 2020, and the first month in 2020 is August,
    // don't look for data from the 13th; look for data from the 1st. That is
    // the earliest data available after June 13 for that year.
    // Ex.) if the last month in 2020 is March, look for data from the 31st.
    // That is the latest data available before June 13 for that year.
    if (direction == eIterateForwards) {
        if (first > chunk) {
            start[layerAddressed()] = first;
            for (size_t i = 0; i < layerAddressed(); i++)
                start[i] = 0;
        }
    } else {
        if (first < chunk) {
            start[layerAddressed()] = first;
            for (size_t i = 0; i < layerAddressed(); i++)
                start[i] = resolver.periodAt(0, i + 1);
        }
    }

    timePathReversed.push_back(first);

    if (!isLeaf()) {
        MetaDataTable sub = getTable(database, mTableAddress.getColumn(), i->second);
        // DEFENSIVE
#ifndef USE_INCREMENTING_NUMBERS
        if (sub->mTableAddress.getVersion() == Version())
            throw cor::Exception("MetaDataTable::find() -- tried to create new table at '%s'",
                                 mTableAddress.getColumn().string().c_str());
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
                sub = getTable(database, mTableAddress.getColumn(), i->second);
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
                sub = getTable(database, mTableAddress.getColumn(), i->second);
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
            MetaDataTable sub = getTable(database, mTableAddress.getColumn(), md);

            // DEFENSIVE
#ifndef USE_INCREMENTING_NUMBERS
            if (sub->mTableAddress.getVersion() == Version())
                throw cor::Exception("MetaDataTable::advance() -- tried to create new table at '%s'",
                                     mTableAddress.getColumn().string().c_str());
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

    os << sindent << "Table " << getTableAddress().getLiteral() << std::endl;

    if (isHashLeaf()) {
        if (mColumnHashMap->empty())
            os << std::endl << sindent << "    empty" << std::endl;
        else
            os << std::endl;
        for (ColumnHashMapImp::const_iterator i = mColumnHashMap->begin(); i != mColumnHashMap->end(); i++) {
            os << sindent << i->first.print() << " is at version " << i->second.getLiteral() << std::endl;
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
            MetaDataTable sub = getTable(database, mTableAddress.getColumn(), i->second);

            // DEFENSIVE: avoid infinite recursion
            if (sub.get() == this) {
                throw FatalException(database.getUrl(),
                                     "MetaDataTableImp::printAll() -- infinite recursion detected");
            }
            sub->printAll(database, os, indent + 4);
        }
    }
}


size_t MetaDataTableImp::totalSize(const DatabaseImp &database) {
    DEBUG_LOCAL("MetaDataTableImp::totalSize() layer %zu\n", mTableAddress.getLayer());
    CacheLocker cl(this);

    size_t count = 1; // one for this table itself

    if (isHashLeaf())
        // its entries are hash -> Version only (no ColumnId), so there is
        // no way to reach the column each one refers to from here; nothing
        // beyond this leaf itself is walkable, matching countMissing()
        return count;

    if (isLeaf()) {
        count += mMetaDataMap->size();
        return count;
    }

    MetaDataMapImp::iterator i = mMetaDataMap->begin();
    for (; i != mMetaDataMap->end(); i++) {
        MetaDataTable sub = getTable(database, mTableAddress.getColumn(), i->second);

        // DEFENSIVE
        if (!sub) {
            throw FatalException(database.getUrl(),
                                 "MetaDataTable::totalSize() -- empty table returned");
        }

        count += sub->totalSize(database);
    }
    return count;
}


size_t MetaDataTableImp::rootTotalSize(const DatabaseImp &database, const ColumnTable &columnTable) {
    // DEFENSIVE
    if (!isRoot()) {
        throw cor::Exception("MetaDataTable::rootTotalSize -- table '%s' is not root", getLiteral().c_str());
    }

    size_t count = totalSize(database); // the column-hash chain itself

    for (ColumnTable::const_iterator ci = columnTable.begin(); ci != columnTable.end(); ++ci) {
        ColumnId columnId = ci->second->getId();
        Version v = lookupColumn(database, columnId);
        if (!v.valid())
            continue; // column exists but has no data yet

        MetaDataTable columnTop = getTable(database, *ci->second, MetaData(ChunkRow(), v));
        count += columnTop->totalSize(database);
    }
    return count;
}


void MetaDataTableImp::persist(const Database &database) {
    DEBUG_LOCAL("MetaDataTableImp::persist() -- %s\n", getLiteral().c_str());
    Context ctx("MetaDataTable::persist");

    if (isHashLeaf())
        database.persistColumnMap(mColumnHashMap, mTableAddress);
    else
        database.persistMetadata(mMetaDataMap, mTableAddress);
}


MetaDataTableImp* MetaDataTableImp::replicate() {
    MetaDataTableImp *copy = new MetaDataTableImp(mTableAddress);
    // do not just copy the smart pointer, allocate new contents and copy them
    if (isHashLeaf()) {
        copy->mColumnHashMap.reset(new ColumnHashMapImp());
        *(copy->mColumnHashMap) = *mColumnHashMap;
    } else {
        copy->mMetaDataMap.reset(new MetaDataMapImp());
        *(copy->mMetaDataMap) = *mMetaDataMap;
    }
    return copy;
}


size_t MetaDataTableImp::size() const {
    if (isHashLeaf())
        return mColumnHashMap->size();
    return mMetaDataMap->size();
}


size_t MetaDataTableImp::empty() const {
    if (isHashLeaf())
        return mColumnHashMap->empty();
    return mMetaDataMap->empty();
}


bool MetaDataTableImp::load(const Database &database) {
    const Version &version = mTableAddress.getVersion();

    // DEFENSIVE
    if (!empty())
        throw cor::Exception("Load of version %s called on non-empty table %s\n", version.getLiteral().c_str(),
                             getLiteral().c_str());

    try {
        DEBUG_LOCAL("Metadata %s at version %s loading\n",
                    getLiteral().c_str(),
                    mTableAddress.getVersion().getLiteral().c_str());

        if (isHashLeaf()) {
            if (!database.getColumnMap(mColumnHashMap, mTableAddress))
                return false;
            return true;
        }

        if (!database.getMetadata(mMetaDataMap, mTableAddress)) {
            DEBUG_LOCAL("--------- Metadata %s : no file\n", mTableAddress.getTimePath().getLiteral().c_str());
            return false;
        }

        // create the metadata table objects, as necessary
        MetaDataMapImp::iterator ci = mMetaDataMap->begin();

        for (; ci != mMetaDataMap->end(); ci++) {
            // explicit Chunk cast: ci->first is MetaDataMapImp's signed
            // key_type (see metadata_map.h), and an ambiguous-overload
            // warning (operator+(Chunk, const ChunkRow&) vs. the builtin
            // int+int) results without it
            ChunkRow newPath = (Chunk) ci->first + mTableAddress.getTimePath();

            DEBUG_LOCAL("MetaDataTableImp::load() -- creating new sub-table at key '%u', timepath '%s'\n",
                        (Chunk) ci->first, newPath.getLiteral().c_str());

            // every child's own path is its key prepended to this table's
            // path -- including root's children (the mid Chunk layer(s) of
            // the column-hash chain), which are ordinary nodes, not the
            // start of a fresh per-column numbering the way root's direct
            // entries used to be
            ci->second.mPath = newPath;
            DEBUG_LOCAL("Setting path for new entry to %s\n", ci->second.mPath.getLiteral().c_str());
        }

        DEBUG_LOCAL("Metadata %s loaded version %s\n",
                    mTableAddress.getTimePath().getLiteral().c_str(),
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
    mTableAddress.fromJson(root["table"]);
    // TableAddress::fromJson() does not restore layer (see TableAddress::
    // getLayer()) since it is not part of the address's identity, so it is
    // set here from its own persisted "layer" field instead.
    mTableAddress.setLayer(cor::readInt("layer", root));
    // no longer persisted: this table's resolver is always its owning
    // Column's (or, for the column-hash chain, any resolver at all -- see
    // chainDepth()), so there is nothing to load here. A "periods" key in
    // an old file, if present, is simply ignored.

    if (isHashLeaf()) {
        mColumnHashMap.reset(new ColumnHashMapImp());
        mColumnHashMap->loadDocument(root["metadata"].asString());
    } else {
        mMetaDataMap.reset(new MetaDataMapImp());
        mMetaDataMap->loadDocument(root["metadata"].asString());
    }
}


void MetaDataTableImp::toJson(Json::Value &root) const {
    root["layer"] = (unsigned int) mTableAddress.getLayer();
    mTableAddress.toJson(root["table"]);
    std::string s;
    if (isHashLeaf())
        mColumnHashMap->persistDocument(s);
    else
        mMetaDataMap->persistDocument(s);
    root["metadata"] = s;
}


void MetaDataTableImp::saveDocument(std::string &document) const {
    Json::Value v;
    toJson(v);
    Json::FastWriter writer;
    document = writer.write(v);
}

} //  end namespace
