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

    // this object will only be destroyed if the label has been deleted,
    // and only when the last user of the label has stopped using it.
    // During the period when "remove" was called and this moment, the
    // label is no longer available to open new Accesses, but the data is
    // still around.
    if (isDeleted()) {
        mDatabase.removeLabelInternal(this);
        TableAddress ta(ColumnId(), ChunkRow(), getVersion());
        mDatabase.getGarbage().insert(Garbage::Entry(ta, FileType::eRoot));

        std::string symlinkName(mDatabase.getFileNamer().getRoot() + "/" + getLabelDirectory() + "/" + getLiteral() + ".head");
        if (!cor::filesystem::remove(symlinkName)) {
            printf("WARNING: Could not delete %s\n", symlinkName.c_str());
        }

        // also remove this label's persisted ColumnTable (see
        // columnAliasGlob()) -- otherwise it is orphaned forever, since
        // nothing else ever references it once the label itself is gone
        std::vector<std::string> columnAliasFiles;
        cor::filesystem::findFilenames(columnAliasGlob(), columnAliasFiles);
        for (const std::string &f : columnAliasFiles) {
            if (!cor::filesystem::remove(f)) {
                printf("WARNING: Could not delete %s\n", f.c_str());
            }
        }
    }
}


std::string LabelImp::getLabelDirectory() const {
    return isBranch() ? "branches" : "snapshots";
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

    ColumnId column = openColumn(columnName)->getId();

    cor::Time ft = records.front().getTime();
    cor::Time lt = records.back().getTime();
    Context ctx("Label::Append column %s, %s to %s  (%s to %s)",
                column.string().c_str(),
                ft.print().c_str(),
                lt.print().c_str(),
                mDatabase.getAddressResolver().resolveRow(0, ft).getLiteral().c_str(),
                mDatabase.getAddressResolver().resolveRow(0, lt).getLiteral().c_str()
    );
    cor::ObjectLocker ol(mJournalMutex, "DB " + mDatabase.getLiteral() + " Append");

    if (mJournals.find(column) == mJournals.end()) {
        mJournals[column] = Journal(new JournalImp(this, column));
    }
    Journal &journal = mJournals[column];

    size_t i;
    for (i = 0; i < records.size(); i++) {
        Record r = records[i];
        const BigNumber &lastTime = journal->getLastTime();
        if (lastTime.valid() && (r.getTime() <= lastTime)) {
            printf("Warning: Ignoring non-increasing time value in Append to %s (current = %s, last = %s)\n",
                   column.string().c_str(),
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

        ColumnId columnId = columnPtr->getId();

        cor::TimeRange tr = getHead()->rootWriteExtents(mDatabase, *columnPtr);

        // if looking for readable extents, include any records in the journal
        if (extentsType == eReadable) {
            Journal journal = getJournal(columnId);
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
        TableAddress ta(ColumnId(), ChunkRow(), discarded);
        Garbage::Entry entry(ta, FileType::eRoot);
        mDatabase.getGarbage().insert(entry);
    }
}


void LabelImp::setColumns(const ColumnTable &columns) {
    cor::ObjectLocker ol(mMutex, "setColumns");
    mColumnTable = columns;
    mColumnTable.persist(columnAliasGlob());
}


void LabelImp::persist() {
    DEBUG_LOCAL("LabelImp::Persist() label %s, version %s\n", getLiteral().c_str(),
                getVersion().getLiteral().c_str());

    const std::string dir = getLabelDirectory();
    std::string symlinkName(mDatabase.getFileNamer().getRoot() + "/" + dir + "/" + getLiteral() + ".head");
    std::string tempSymlinkName(
        mDatabase.getFileNamer().getRoot() + "/" + dir + "/" + ColumnId::random().string() + ".head");
    std::string newRootPath = "../root." + getVersion().getLiteral() + ".met";
    cor::filesystem::createSymlink(tempSymlinkName, newRootPath);
    cor::filesystem::rename(tempSymlinkName, symlinkName);

    // propagate this label's new head version into the single global
    // root; every version-changing path (commit(), and whoever calls
    // moveHead()/tagHead()) already must call persist() for the change
    // to become durable, so this is the one choke point that needs it
    mDatabase.updateGlobalRoot(getLiteral(), getVersion());
}


void LabelImp::commit(const Column &column,
                  const std::map<ChunkRow, Garbage::Entry> &writtenLeaves,
                  const cor::TimeRange &extent) {
    requireBranch("commit");
    ColumnId columnId = column.getId();
    DEBUG_LOCAL("LabelImp::Commit %s %s\n", columnId.string().c_str(), extent.print().c_str());
    cor::ObjectLocker ol(mMutex, "DB " + mDatabase.getLiteral() + " Commit");

    Context ctx("LabelImp::Commit column %s %s",
                columnId.string().c_str(),
                extent.print().c_str());

    // avoid using getHead here due to recursion being prohibited by RWLock
    TableAddress ta(ColumnId(), ChunkRow(), mVersion);
    ta.setLayer(AddressResolver::columnChainDepth());
    MetaDataTable head = Cache::get().find(mDatabase, ta);

    MetaDataTableImp *newHead = head->replicate();

    Cache::get().remove(head);

    newHead->rootCommit(mDatabase, column, writtenLeaves, extent);
    newHead->hashVersion();
    newHead->persist(mDatabase);

    // add new version to cache
    Cache::get().put(MetaDataTable(newHead));

    // update info about label, and persist
    mVersion = newHead->getTableAddress().getVersion();
    persist();

    // put old version of this root in garbage
    mDatabase.getGarbage().insert(Garbage::Entry(head->getTableAddress(), FileType::eMetaData));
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
void LabelImp::lockLeaf(const ColumnId &column, const ChunkRow &leaf) {
    LeafKey key(column, leaf);
    cor::ObjectLocker ol(mLeafLockMutex, "DB " + mDatabase.getLiteral() + " lockLeaf");
    while (mLockedLeaves.find(key) != mLockedLeaves.end()) {
        mLeafLockCondition.wait();
    }
    mLockedLeaves.insert(key);
}


void LabelImp::unlockLeaf(const ColumnId &column, const ChunkRow &leaf) {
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


void LabelImp::deleteColumn(const ColumnName &columnName) {
    requireBranch("deleteColumn");
    try {
        DEBUG_LOCAL("LabelImp::DeleteColumn %s\n", columnName.getLiteral().c_str());

        // remove the column lifetime object from the table; when the last instance
        // is destroyed, the data is deleted by deleteColumnImp below
        {
            // don't allow destructor to call deleteColumnImp while holding this mutex, thus the
            // scoping here
            cor::ObjectLocker ol(mMutex, "DeleteColumn");
            auto ii = mColumnTable.find(columnName);
            if (ii != mColumnTable.end()) {
                ii->second->deleteOnDestruction(); // arm deletion of data
            }
        }
        mColumnTable.erase(columnName.getLiteral());
        mColumnTable.persist(columnAliasGlob());
    } catch (cor::Exception &err) {
        err.setWhat("LabelImp::DeleteColumn() -- %s", err.what());
        throw err;
    }
}


void LabelImp::deleteColumnImp(Column &column) {
    try {
        printf("LabelImp::deleteColumnImp %s\n", column.getId().string().c_str());

        // delete the data for this column

        // grab write access to eternity
        cor::TimeRange tr(cor::Time::negativeInf(), cor::Time::positiveInf());
        AccessPtr ac = mDatabase.createInternalAccess(getLiteral());

        IOOperationPtr op = ac.createIOOperation(tr, eIterateForwards);
        if (!op)
            return; // should be impossible

        op->getImp().write(column, RecordVector());
        op->commit();
    } catch (cor::Exception &err) {
        err.setWhat("LabelImp::deleteColumn() -- %s", err.what());
        throw err;
    }
}


void LabelImp::copyColumnTable(std::shared_ptr<LabelImp> otherLabel) {
    DEBUG_LOCAL("LabelImp::copyColumnTable %s\n", getLiteral().c_str());

    // Make copy of other label's columns while holding its mutex, and avoid
    // simultaneously holding our own to avoid deadlock hazards
    ColumnTable snapshot(nullptr);
    {
        cor::ObjectLocker sourceLock(otherLabel->mMutex, "copyColumnTable (source)");
        snapshot = otherLabel->mColumnTable;
    }

    cor::ObjectLocker ol(mMutex, "copyColumnTable");
    mColumnTable = snapshot;
    mColumnTable.persist(columnAliasGlob());
}


ColumnPtr LabelImp::openColumn(const ColumnName &columnName, const AddressResolver *templateResolver) {
    requireBranch("openColumn");
    DEBUG_LOCAL("LabelImp::openColumn %s\n", columnName.getLiteral().c_str());
    cor::ObjectLocker ol(mMutex, "openColumn");

    if (mColumnTable.find(columnName) == mColumnTable.end()) {
        ColumnId newColumn = ColumnId::random();
        const AddressResolver &resolver = templateResolver ? *templateResolver : mDatabase.getAddressResolver();
        mColumnTable[columnName] = std::make_shared<Column>(newColumn, resolver, this);
        mColumnTable.persist(columnAliasGlob());
    }
    return mColumnTable[columnName];
}


std::string LabelImp::columnAliasGlob() const {
    return getDatabaseImp().getFileNamer().getRoot() + "/" + getLabelDirectory() + "/" + getLiteral() + "_columns.*.json";
}


void LabelImp::getJournals(JournalMap &journals) {
    cor::ObjectLocker ol(mJournalMutex, "DB " + mDatabase.getLiteral() + " getJournals");

    journals.clear();
    journals = mJournals;
}


Journal LabelImp::getJournal(const ColumnId &column) {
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
    cor::ObjectLocker ol(mMutex);
    return mDeleted;
}


void LabelImp::remove() {
    cor::ObjectLocker ol(mMutex);
    mDeleted = true;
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
                                     tr.print().c_str(), jmi->first.string().c_str());
            }

            IOOperationPtr op = ac.createIOOperation(tr, eIterateForwards);
            if (!op)
                return; // label no longer exists!

            // find this column's own Column object (for its AddressResolver);
            // mJournals is keyed by ColumnId, mColumnTable by ColumnName
            ColumnPtr columnPtr;
            for (auto ci = mColumnTable.begin(); ci != mColumnTable.end(); ++ci) {
                if (ci->second->getId() == jmi->first) {
                    columnPtr = ci->second;
                    break;
                }
            }
            // DEFENSIVE
            if (!columnPtr)
                throw cor::Exception("LabelImp::flushJournals() -- column '%s' no longer exists",
                                     jmi->first.string().c_str());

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
        ColumnId k = ci->second->getId();
        Journal newJournal = Journal(new JournalImp(this, k));

        try {
            newJournal->load();

            cor::ObjectLocker ol(mJournalMutex, "DB " + mDatabase.getLiteral() + " LoadJournals");
            mJournals[k] = newJournal;
        } catch (const cor::Exception &err) {
            printf("Error loading journal %s: %s\n", k.string().c_str(), err.what());
        }
    }
}


void LabelImp::initialize() {
    DEBUG_LOCAL("LabelImp::Initialize() %s at %s\n", getLiteral().c_str(), getVersion().getLiteral().c_str());

    try {
        mColumnTable.load(columnAliasGlob());
        loadJournals(); // no-op for a tag
    } catch (cor::Exception &err) {
        err.setWhat("LabelImp::Initialize() -- %s", err.what());
        throw err;
    }

    DEBUG_LOCAL("LabelImp::Initialize() -- %s complete\n", getLiteral().c_str());
}


MetaDataTable LabelImp::getHead() {
    cor::ObjectLocker ol(mMutex, "DB " + mDatabase.getLiteral() + " getHead");

    TableAddress ta(ColumnId(), ChunkRow(), mVersion);
    ta.setLayer(AddressResolver::columnChainDepth());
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

    // create and persist column table for the new tag
    r->setColumns(mColumnTable);

    // this registers the tag with the database and prevents garbage collection of
    // its data; this is done while holding mMutex, so the head will not change
    // and data can not be garbage collected until the end of this function, so it
    // is data safe
    mDatabase.addLabel(r);

    return r;
}
}
