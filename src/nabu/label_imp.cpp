//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//

#include <cinttypes>

#include <mcor/mthread.h>
#include <mcor/profiler.h>
#include <mcor/thread_analysis.h>

#include "cache.h"
#include "context.h"
#include "database_imp.h"
#include "io_op_imp.h"
#include "journal.h"
#include "label_imp.h"
#include "leak_detector.h"
#include "trace.h"

#define DEBUG 0
#define DEBUG_LOCAL(fmt, ...) \
            do { if (DEBUG) fprintf(stderr, fmt, __VA_ARGS__); } while (0)

namespace nabu {

LabelImp::LabelImp(DatabaseImp &database,
                    const std::string &labelName,
                    LabelType labelType,
                    TagType type,
                    const Version &version) : Label(database, labelName, labelType, version),
    mDatabase(database),
    mMutex(std::string("label_") + labelName + "_mutex"),
    mDeleted(false),
    mExistenceLock(std::string("label_") + labelName + "_existence"),
    mColumnTable(this),
    mAccessTable(labelName),
    mType(type),
    mJournalMutex("LabelJournalMutex"),
    mLeafLockMutex("LabelLeafLockMutex", false),
    mLeafLockCondition("LabelLeafLockCondition", mLeafLockMutex) {
    DEBUG_LOCAL("LabelImp constructor '%s' (%s)\n", getLiteral().c_str(), labelTypeToString(labelType).c_str());
    LeakDetector::get().increment("Label");
}


LabelImp::~LabelImp() {
    DEBUG_LOCAL("LabelImp destructor '%s'\n", getLiteral().c_str());
    LeakDetector::get().decrement("Label");

    // this object is only destroyed once isDeleted() and fully drained
    // (see DatabaseImp::drainAndEraseLabel()) -- its structural removal
    // from mLabelImpTable and the global root already happened
    // synchronously there; all that's left is its version-keyed garbage,
    // immune to this label's name having since been reused by a new
    // incarnation (see the plan's M4/M5 writeups)
    if (isDeleted()) {
        NodeAddress ta(ChunkRow(), getVersion());
        mDatabase.getGarbage().insert(Garbage::Entry(ta, FileType::eRoot));
    }
}


void LabelImp::requireBranch(const char *operation) const {
    if (!isBranch()) {
        throw cor::Exception("LabelImp::%s() -- '%s' is a tag, not a branch", operation, getLiteral().c_str());
    }
}


size_t LabelImp::append(const ColumnName &columnName, const RecordVector &records) {
    requireBranch("append");

    if (records.empty())
        return 0;

    openColumn(columnName);

    cor::Time ft = records.front().getTime();
    cor::Time lt = records.back().getTime();
    Context ctx("Label::Append column %s, %s to %s  (%s to %s)",
                columnName.getLiteral().c_str(),
                ft.print().c_str(),
                lt.print().c_str(),
                mDatabase.getAddressResolver().resolveRow(0, ft).getLiteral().c_str(),
                mDatabase.getAddressResolver().resolveRow(0, lt).getLiteral().c_str()
    );
    cor::ObjectLocker ol(mJournalMutex, "DB " + mDatabase.getLiteral() + " Append");

    if (mJournals.find(columnName) == mJournals.end()) {
        mJournals[columnName] = Journal(new JournalImp(this, columnName));
    }
    Journal &journal = mJournals[columnName];

    size_t i;
    for (i = 0; i < records.size(); i++) {
        Record r = records[i];
        const BigNumber &lastTime = journal->getLastTime();
        if (lastTime.valid() && (r.getTime() <= lastTime)) {
            printf("Warning: Ignoring non-increasing time value in Append to %s (current = %s, last = %s)\n",
                   columnName.getLiteral().c_str(),
                   r.getTime().print().c_str(),
                   lastTime.print().c_str());
            continue;
        } else
            break; // first valid record means rest are valid (assuming ascending time order!)
    }
    if (i == records.size())
        return 0; // nothing to do; all records were stale

    RecordVector v(records.size() - i);
    size_t j = 0;
    for (; i != records.size(); i++, j++)
        v[j] = records[i];

    journal->append(v);

    return v.size();
}


cor::BigNumberRange LabelImp::extents(const ColumnName &columnName, ExtentsType extentsType) {
    requireBranch("extents");
    DEBUG_LOCAL("LabelImp::Extents %s\n", columnName.getLiteral().c_str());

    try {
        // get column
        ColumnPtr columnPtr = getColumn(columnName);
        if (!columnPtr) {
            throw cor::Exception("Label %s has no column '%s'", getLiteral().c_str(), columnName.getLiteral().c_str());
        }

        cor::TimeRange tr = getHead()->rootWriteExtents(mDatabase, *columnPtr);

        // if looking for readable extents, include any records in the journal
        if (extentsType == eReadable) {
            Journal journal = getJournal(columnName);
            if (journal) {
                tr = tr.superUnion(journal->extents());
            }
        }

        return tr;
    } catch (cor::Exception &err) {
        err.setWhat("LabelImp::Extents() -- %s", err.what());
        throw err;
    }
}


void LabelImp::moveHead(const Version &newHead) {
    requireBranch("moveHead");
    DEBUG_LOCAL("LabelImp::MoveHead label %s moving head to %s\n",
                getLiteral().c_str(),
                newHead.getLiteral().c_str());

    cor::ObjectLocker ol(mMutex, "DB " + mDatabase.getLiteral() + " MoveHead");

    Version discarded = mVersion;
    mVersion = newHead;

    // put contents of old head, if present, into garbage
    // (unless the head didn't move!)
    if (discarded.valid() && (discarded != newHead)) {
        NodeAddress ta(ChunkRow(), discarded);
        Garbage::Entry entry(ta, FileType::eRoot);
        mDatabase.getGarbage().insert(entry);
    }
}


void LabelImp::setColumns(const ColumnTable &columns) {
    cor::ObjectLocker ol(mMutex, "setColumns");
    mColumnTable = columns;
}


void LabelImp::persist() {
    DEBUG_LOCAL("LabelImp::Persist() label %s, version %s\n", getLiteral().c_str(),
                getVersion().getLiteral().c_str());

    // propagate this label's new head version into the single global
    // root; every version-changing path (commit(), and whoever calls
    // moveHead()/tagHead()) already must call persist() for the change
    // to become durable, so this is the one choke point that needs it.
    // 'policy' (branch-vs-tag type) is only actually written on this
    // label's first commit -- see rootCommitLabel()'s comment -- but
    // costs nothing to pass every time, so there is no separate
    // create-vs-update entry point to maintain.
    Json::Value policy;
    policy["labelType"] = labelTypeToString(getType());
    policy["tagType"] = tagTypeToString(mType);
    mDatabase.updateGlobalRoot(getLiteral(), getVersion(), policy);
}


void LabelImp::commit(const Column &column,
                  const std::map<ChunkRow, Garbage::Entry> &writtenLeaves,
                  const cor::TimeRange &extent) {
    requireBranch("commit");
    ColumnName columnName = column.getName();
    DEBUG_LOCAL("LabelImp::Commit %s %s\n", columnName.getLiteral().c_str(), extent.print().c_str());
    cor::ObjectLocker ol(mMutex, "DB " + mDatabase.getLiteral() + " Commit");

    Context ctx("LabelImp::Commit column %s %s",
                columnName.getLiteral().c_str(),
                extent.print().c_str());

    // avoid using getHead here due to recursion being prohibited by RWLock
    NodeAddress ta(ChunkRow(), mVersion);
    ta.setLayer(AddressResolver::columnChainDepth());
    ta.setKind(AddressKind::eGeneric);
    MetaDataTable head = Cache::get().find(mDatabase, ta);

    MetaDataTableImp *newHead = head->replicate();

    Cache::get().remove(head);

    newHead->rootCommit(mDatabase, column, writtenLeaves, extent);
    newHead->hashVersion();
    newHead->persist(mDatabase);

    // add new version to cache
    Cache::get().put(MetaDataTable(newHead));

    // update info about label, and persist
    mVersion = newHead->getNodeAddress().getVersion();
    persist();

    // put old version of this root in garbage
    mDatabase.getGarbage().insert(Garbage::Entry(head->getNodeAddress(), FileType::eMetaData));
}


// Rationale for leaf-level locking (independent of mMutex):
//
// IOOperationImp::flushToFile()/writeAllToFile() read the current (pre-write)
// version of a leaf -- via getHead()+lookupVersion() -- to decide what
// existing file content to merge their new data against, and which old file
// version becomes garbage once the new one is committed. That read happens
// before this class's commit() (above) is ever called, so it is not
// protected by mMutex.
//
// If two writers target disjoint sub-ranges of the same leaf concurrently,
// both can read the same pre-write version, each merge against it
// independently, and then commit in sequence (fully serialized by mMutex,
// with no corruption of the metadata tree itself). But since each writer's
// merge was computed against a now-stale snapshot, the writer that commits
// second overwrites the first writer's leaf version outright -- losing the
// first writer's data -- and neither writer's locally-computed "old
// version" ever names the first writer's intervening file, so it is never
// queued with Garbage and survives on disk as an orphan.
//
// Locking the whole label for the duration of the read-merge-write-commit
// sequence would close this, but at the cost of serializing all concurrent
// writers on the label, not just ones actually contending for the same
// leaf. Instead, lockLeaf()/unlockLeaf() below let a caller hold a
// (column, leaf) pair for exactly that sequence: concurrent writers to
// disjoint leaves never wait on each other, and only writers that actually
// target the same leaf are serialized, at which point the second one
// correctly observes the first one's committed result as "old".
//
// Leaves are always locked in non-decreasing time order within a single
// IOOperation (flushToFile()/writeAllToFile() are only ever called that way
// -- see io_op_imp_write.cpp), and that invariant holds for every writer, so
// two callers can never hold-and-wait on each other's leaves in opposite
// order; no ABBA deadlock is possible.
void LabelImp::lockLeaf(const ColumnName &column, const ChunkRow &leaf) {
    LeafKey key(column, leaf);
    cor::ObjectLocker ol(mLeafLockMutex, "DB " + mDatabase.getLiteral() + " lockLeaf");
    while (mLockedLeaves.find(key) != mLockedLeaves.end()) {
        mLeafLockCondition.wait();
    }
    mLockedLeaves.insert(key);
}


void LabelImp::unlockLeaf(const ColumnName &column, const ChunkRow &leaf) {
    LeafKey key(column, leaf);
    cor::ObjectLocker ol(mLeafLockMutex, "DB " + mDatabase.getLiteral() + " unlockLeaf");
    mLockedLeaves.erase(key);
    // Every leaf shares this one condition, so all waiters sit in a single
    // wait queue regardless of which leaf each one wants. A plain signal()
    // wakes one arbitrarily chosen thread, which may be waiting on a
    // different, still-held leaf -- it would re-check its own key, go back
    // to sleep, and the thread that actually wanted the leaf freed here
    // would never be woken. broadcast() wakes everyone so each can
    // re-check its own key; see lockLeaf()'s rationale comment above for
    // why this doesn't risk starving a waiter against new arrivals.
    mLeafLockCondition.broadcast();
}


void LabelImp::getColumns(ColumnTable &columns) {
    cor::ObjectLocker ol(mMutex, "getColumns");
    columns = mColumnTable;
}


void LabelImp::deleteColumn(const ColumnName &columnName, int timeout) {
    requireBranch("deleteColumn");
    try {
        DEBUG_LOCAL("LabelImp::DeleteColumn %s\n", columnName.getLiteral().c_str());

        // excludes any Access already open against this label (held for
        // its whole open lifetime -- see AccessImp) for the duration of
        // the actual delete below, replacing the old deferred,
        // Column::deleteOnDestruction()/~Column()-triggered mechanism --
        // see the M5 writeup in the rearch plan. getExistenceLock() is
        // non-recursive, so deleteColumnImp()'s own internal Access must
        // never try to take it (it doesn't -- see AccessImp's internal
        // constructor).
        if (!mExistenceLock.writeLock(timeout))
            throw cor::Exception("LabelImp::DeleteColumn() -- timed out waiting for '%s' to be free of open Accesses",
                                 columnName.getLiteral().c_str());

        try {
            bool exists;
            {
                cor::ObjectLocker ol(mMutex, "DeleteColumn");
                exists = mColumnTable.find(columnName) != mColumnTable.end();
            }
            if (exists)
                deleteColumnImp(columnName);
            {
                cor::ObjectLocker ol(mMutex, "DeleteColumn (erase)");
                mColumnTable.erase(columnName.getLiteral());
            }
        } catch (...) {
            mExistenceLock.unlock();
            throw;
        }
        mExistenceLock.unlock();
    } catch (cor::Exception &err) {
        err.setWhat("LabelImp::DeleteColumn() -- %s", err.what());
        throw err;
    }
}


void LabelImp::deleteColumnImp(const ColumnName &columnName) {
    try {
        printf("LabelImp::deleteColumnImp %s\n", columnName.getLiteral().c_str());

        // delete the data for this column

        // grab write access to eternity
        cor::TimeRange tr(cor::Time::negativeInf(), cor::Time::positiveInf());
        AccessPtr ac = mDatabase.createInternalAccess(getLiteral());

        IOOperationPtr op = ac.createIOOperation(tr, eIterateForwards);
        if (!op)
            return; // should be impossible

        ColumnPtr column = getColumn(columnName);
        op->getImp().write(*column, RecordVector());
        op->commit();
    } catch (cor::Exception &err) {
        err.setWhat("LabelImp::deleteColumn() -- %s", err.what());
        throw err;
    }
}


ColumnPtr LabelImp::openColumn(const ColumnName &columnName, const AddressResolver *templateResolver) {
    requireBranch("openColumn");
    DEBUG_LOCAL("LabelImp::openColumn %s\n", columnName.getLiteral().c_str());
    cor::ObjectLocker ol(mMutex, "openColumn");

    if (mColumnTable.find(columnName) == mColumnTable.end()) {
        const AddressResolver &resolver = templateResolver ? *templateResolver : mDatabase.getAddressResolver();
        mColumnTable[columnName] = std::make_shared<Column>(columnName, resolver);
    }
    return mColumnTable[columnName];
}


void LabelImp::refreshColumnTable() {
    cor::ObjectLocker ol(mMutex, "refreshColumnTable");

    std::vector<DirectoryEntry> entries;
    getHead()->rootEnumerateColumns(mDatabase, entries);

    mColumnTable.clear();
    for (const DirectoryEntry &entry : entries) {
        AddressResolver scheme;
        scheme.fromJson(entry.mPolicy);
        mColumnTable[entry.mName] = std::make_shared<Column>(ColumnName(entry.mName), scheme);
    }
}


void LabelImp::getJournals(JournalMap &journals) {
    cor::ObjectLocker ol(mJournalMutex, "DB " + mDatabase.getLiteral() + " getJournals");

    journals.clear();
    journals = mJournals;
}


Journal LabelImp::getJournal(const ColumnName &column) {
    cor::ObjectLocker ol(mJournalMutex, "DB " + mDatabase.getLiteral() + " getJournal");

    Journal r;
    JournalMap::iterator i = mJournals.find(column);
    if (i != mJournals.end())
        r = i->second;
    return r;
}


AccessTable& LabelImp::getAccessTable() {
    return mAccessTable;
}


bool LabelImp::isDeleted() const {
    return mDeleted;
}


void LabelImp::remove() {
    mDeleted = true;
}


void LabelImp::cancelRemove() {
    mDeleted = false;
}


ColumnPtr LabelImp::getColumn(const ColumnName &columnName) {
    DEBUG_LOCAL("LabelImp::getColumn %s\n", columnName.getLiteral().c_str());
    cor::ObjectLocker ol(mMutex, "getColumn");

    if (mColumnTable.find(columnName) == mColumnTable.end()) {
        return ColumnPtr(); // no such column
    }
    return mColumnTable[columnName];
}


void LabelImp::flushJournals() {
    if (!isBranch()) // tags have no journals
        return;

    DEBUG_LOCAL("[LabelImp::FlushJournals]%s\n", "");
    Context ctx("FlushJournals");
    JournalMap journals;
    getJournals(journals);

    if (journals.empty()) // nothing to do
    {
        DEBUG_LOCAL("[LabelImp::FlushJournals] Journals are empty; done flushing.%s\n", "");
        return;
    }

    // find extents of new data to write
    cor::TimeRange writeExtents;
    DEBUG_LOCAL("[LabelImp::FlushJournals] Initial value of writeExtents: [%s].\n", writeExtents.print().c_str());

    // The journals are not locked during the flushing, deliberately,
    // so that incoming data is not stalled. This means that the Journal
    // objects, though threadsafe, will be changing during the duration
    // of this call. This is fine, so long as the state of the Journal
    // is used from a single moment so that it is coherent.
    // To this point, the extents that are going to be written are
    // determined below, and the time range of each journal used for
    // calculating that extent is noted. When the Write occurs, this
    // time range is used instead of the current time range of the Journal
    // since it easily could have gotten new data in the meantime. That
    // is OK; the new data will be flushed next time around.

    // produce the extents of all columns, to make the data appear atomically
    {
        JournalMap::const_iterator jmci = journals.begin();
        for (; jmci != journals.end(); jmci++) {
            cor::TimeRange tr = jmci->second->extents();
            if (tr.valid()) {
                if (!writeExtents.valid()) {
                    writeExtents = tr;
                } else {
                    writeExtents = writeExtents.superUnion(tr);
                }
            }
        }
    }

    if (writeExtents.valid()) {
        JournalMap::iterator jmi = journals.begin();
        for (; jmi != journals.end(); jmi++) {
            Journal journal = jmi->second;

            cor::TimeRange tr = journal->extents();

            // nothing to write
            if (!tr.valid()) {
                continue;
            }

            AccessPtr ac = mDatabase.createAccess(getLiteral(), tr, eWrite);
            ac->open();

            RecordVector records;
            bool exclusiveBeginning = tr.first() == tr.final() ? false : true;
            journal->read(tr, records, exclusiveBeginning);
            // sanity
            if (records.empty()) {
                throw cor::Exception("Non-empty write timerange %s for journal at %s but no data to write",
                                     tr.print().c_str(), jmi->first.getLiteral().c_str());
            }

            IOOperationPtr op = ac.createIOOperation(tr, eIterateForwards);
            if (!op)
                return; // label no longer exists!

            // find this column's own Column object (for its AddressResolver);
            // mJournals and mColumnTable are both keyed by ColumnName
            ColumnPtr columnPtr = getColumn(jmi->first);
            // DEFENSIVE
            if (!columnPtr)
                throw cor::Exception("LabelImp::flushJournals() -- column '%s' no longer exists",
                                     jmi->first.getLiteral().c_str());

            op->getImp().write(*columnPtr, records);
            op->commit();

            journal->clear(tr.final());
        }
    }
}


void LabelImp::loadJournals() {
    if (!isBranch()) // tags have no journals
        return;

    DEBUG_LOCAL("LabelImp::LoadJournals()%s\n", "");

    // create a Journal for every column this label knows about (from
    // mColumnTable, the authoritative source of which columns exist --
    // the metadata tree itself no longer enumerates columns by name)
    for (auto ci = mColumnTable.begin(); ci != mColumnTable.end(); ++ci) {
        const ColumnName &k = ci->first;
        Journal newJournal = Journal(new JournalImp(this, k));

        try {
            newJournal->load();

            cor::ObjectLocker ol(mJournalMutex, "DB " + mDatabase.getLiteral() + " LoadJournals");
            mJournals[k] = newJournal;
        } catch (const cor::Exception &err) {
            printf("Error loading journal %s: %s\n", k.getLiteral().c_str(), err.what());
        }
    }
}


void LabelImp::initialize() {
    DEBUG_LOCAL("LabelImp::Initialize() %s at %s\n", getLiteral().c_str(), getVersion().getLiteral().c_str());

    try {
        refreshColumnTable();
        loadJournals(); // no-op for a tag
    } catch (cor::Exception &err) {
        err.setWhat("LabelImp::Initialize() -- %s", err.what());
        throw err;
    }

    DEBUG_LOCAL("LabelImp::Initialize() -- %s complete\n", getLiteral().c_str());
}


MetaDataTable LabelImp::getHead() {
    cor::ObjectLocker ol(mMutex, "DB " + mDatabase.getLiteral() + " getHead");

    NodeAddress ta(ChunkRow(), mVersion);
    ta.setLayer(AddressResolver::columnChainDepth());
    ta.setKind(AddressKind::eGeneric);
    return Cache::get().find(mDatabase, ta);
}


size_t LabelImp::totalSize() {
    DEBUG_LOCAL("LabelImp::TotalSize -- %s\n", getLiteral().c_str());

    return getHead()->rootTotalSize(mDatabase, mColumnTable);
}


void LabelImp::countMissing(AsyncStatus &stats) {
    DEBUG_LOCAL("LabelImp::countMissing -- %s\n", getLiteral().c_str());

    getHead()->rootCountMissing(mDatabase, stats, mColumnTable);
}


LabelImpPtr LabelImp::tagHead(const std::string &tagName, bool temporary) {
    requireBranch("tagHead");
    DEBUG_LOCAL("LabelImp::TagHead -- %s, tag %s\n", getLiteral().c_str(), tagName.c_str());

    // can't let head change during this operation
    cor::ObjectLocker headLock(mMutex);

    Version tagVersion = getVersion();

    // DEFENSIVE; do not allow tag of empty branch
    if (tagVersion.invalid()) {
        printf("LabelImp::tagHead (%s) -- branch is empty\n", tagName.c_str());
        return LabelImpPtr();
    }

    LabelImpPtr r = std::make_shared<LabelImp>(mDatabase,
                                                tagName,
                                                eTag,
                                                temporary ? eTemporary : ePublic,
                                                tagVersion
    );

    // the new tag's version is already the source branch's current head,
    // so the same tree walk finds the identical, already-shared,
    // content-addressed column directory -- no explicit copy needed
    r->refreshColumnTable();

    // this registers the tag with the database and prevents garbage collection of
    // its data; this is done while holding mMutex, so the head will not change
    // and data can not be garbage collected until the end of this function, so it
    // is data safe
    mDatabase.addLabel(r);

    return r;
}
}
