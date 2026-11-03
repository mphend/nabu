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

#include "branch_imp.h"
#include "cache.h"
#include "context.h"
#include "database_imp.h"
#include "io_op_imp.h"
#include "journal.h"
#include "leak_detector.h"
#include "trace.h"

#define DEBUG 0
#define DEBUG_LOCAL(fmt, ...) \
            do { if (DEBUG) fprintf(stderr, fmt, __VA_ARGS__); } while (0)

namespace nabu {
BranchImp::BranchImp(DatabaseImp &database, const std::string &branchName, TagType type) : Branch(database, branchName),
    mDatabase(database),
    mType(type),
    mHeadMutex("BranchHeadMutex"),
    mDeleted(false),
    mColumnTable(this),
    mAccessTable(branchName),
    mJournalMutex("BranchJournalMutex"),
    mLeafLockMutex("BranchLeafLockMutex", false),
    mLeafLockCondition("BranchLeafLockCondition", mLeafLockMutex) {
    DEBUG_LOCAL("BranchImp constructor '%s'\n", getLiteral().c_str());
    LeakDetector::get().increment("Branch");
}


BranchImp::~BranchImp() {
    DEBUG_LOCAL("BranchImp destructor '%s'\n", getLiteral().c_str());
    LeakDetector::get().decrement("Branch");

    // this object will only be destroyed if the branch has been
    // deleted, and only when the last user of the branch has
    // stopped using it.
    // During the period when "Delete" was called and this moment,
    // the branch is no longer available to open new Accesses, but
    // the data is still around.
    //printf("0x%x: BranchImp::~BranchImp() %s\n", cor::Thread::Self(), getLiteral().c_str());

    if (isDeleted()) {
        mDatabase.removeBranchInternal(this);
        TableAddress ta(ColumnId(), ChunkRow(), getHead()->getTableAddress().getVersion());
        mDatabase.getGarbage().insert(Garbage::Entry(ta, FileType::eRoot));

        std::string symlinkName(mDatabase.getFileNamer().getRoot() + "/branches/" + getLiteral() + ".head");
        if (!cor::filesystem::remove(symlinkName)) {
            printf("WARNING: Could not delete %s\n", symlinkName.c_str());
        }

        // also remove this branch's persisted ColumnTable (see
        // columnAliasGlob()) -- otherwise it is orphaned in /branches
        // forever, since nothing else ever references it once the branch
        // itself is gone
        std::vector<std::string> columnAliasFiles;
        cor::filesystem::findFilenames(columnAliasGlob(), columnAliasFiles);
        for (const std::string &f : columnAliasFiles) {
            if (!cor::filesystem::remove(f)) {
                printf("WARNING: Could not delete %s\n", f.c_str());
            }
        }
    }
}


size_t BranchImp::append(const ColumnName &columnName, const RecordVector &records) {
    if (records.empty())
        return 0;

    ColumnId column = openColumn(columnName)->getId();

    cor::Time ft = records.front().getTime();
    cor::Time lt = records.back().getTime();
    Context ctx("Branch::Append column %s, %s to %s  (%s to %s)",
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


cor::BigNumberRange BranchImp::extents(const ColumnName &columnName, ExtentsType extentsType) {
    DEBUG_LOCAL("BranchImp::Extents %s\n", columnName.getLiteral().c_str());

    try {
        // get column
        ColumnPtr columnPtr = getColumn(columnName);
        if (!columnPtr) {
            throw cor::Exception("Branch %s has no column '%s'", getLiteral().c_str(), columnName.getLiteral().c_str());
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
        err.setWhat("BranchImp::Extents() -- %s", err.what());
        throw err;
    }
}


void BranchImp::moveHead(const Version &newHead) {
    DEBUG_LOCAL("BranchImp::MoveHead branch %s moving head to %s\n",
                getLiteral().c_str(),
                newHead.getLiteral().c_str());

    cor::ObjectLocker ol(mHeadMutex, "DB " + mDatabase.getLiteral() + " MoveHead");

    Version discarded = mHeadVersion;
    mHeadVersion = newHead;

    // put contents of old head, if present, into garbage
    // (unless the head didn't move!)
    if (discarded.valid() && (discarded != newHead)) {
        TableAddress ta(ColumnId(), ChunkRow(), discarded);
        Garbage::Entry entry(ta, FileType::eRoot);
        mDatabase.getGarbage().insert(entry);
    }
}


void BranchImp::setColumns(const ColumnTable &columns) {
    cor::ObjectLocker ol(mHeadMutex, "setColumns");
    mColumnTable = columns;
    mColumnTable.persist(columnAliasGlob());
}


void BranchImp::persist() {
    DEBUG_LOCAL("BranchImp::Persist() branch %s, version %s\n", getLiteral().c_str(),
                mHeadVersion.getLiteral().c_str());

    std::string symlinkName(mDatabase.getFileNamer().getRoot() + "/branches/" + getLiteral() + ".head");
    //printf("symlinkName: %s\n", symlinkName.c_str());
    std::string tempSymlinkName(
        mDatabase.getFileNamer().getRoot() + "/branches/" + ColumnId::random().string() + ".head");
    //printf("tempSymlinkName: %s\n", tempSymlinkName.c_str());
    //std::string newRootPath = mDatabase.getFileNamer().nameOf(newHead->GetTableAddress(), eMetaData);
    std::string newRootPath = "../root." + mHeadVersion.getLiteral() + ".met";
    //printf("newRootPath: %s\n", newRootPath.c_str());
    cor::filesystem::createSymlink(tempSymlinkName, newRootPath);
    cor::filesystem::rename(tempSymlinkName, symlinkName);
    //printf("renamed %s to %s\n", tempSymlinkName.c_str(), symlinkName.c_str());
}


void BranchImp::commit(const Column &column,
                  const std::map<ChunkRow, Garbage::Entry> &writtenLeaves,
                  const cor::TimeRange &extent) {
    ColumnId columnId = column.getId();
    DEBUG_LOCAL("BranchImp::Commit %s %s\n", columnId.string().c_str(), extent.print().c_str());
    cor::ObjectLocker ol(mHeadMutex, "DB " + mDatabase.getLiteral() + " Commit");

    Context ctx("BranchImp::Commit column %s %s",
                columnId.string().c_str(),
                extent.print().c_str());

    // avoid using getHead here due to recursion being prohibited by RWLock
    TableAddress ta(ColumnId(), ChunkRow(), mHeadVersion);
    ta.setLayer(AddressResolver::columnChainDepth());
    MetaDataTable head = Cache::get().find(mDatabase, ta);

    MetaDataTableImp *newHead = head->replicate();

    Cache::get().remove(head);

    newHead->rootCommit(mDatabase, column, writtenLeaves, extent);
    newHead->hashVersion();
    newHead->persist(mDatabase);

    // add new version to cache
    Cache::get().put(MetaDataTable(newHead));

    // update info about branch, and persist
    mHeadVersion = newHead->getTableAddress().getVersion();
    persist();

    // put old version of this root in garbage
    mDatabase.getGarbage().insert(Garbage::Entry(head->getTableAddress(), FileType::eMetaData));
}


// Rationale for leaf-level locking (independent of mHeadMutex):
//
// IOOperationImp::flushToFile()/writeAllToFile() read the current (pre-write)
// version of a leaf -- via getHead()+lookupVersion() -- to decide what
// existing file content to merge their new data against, and which old file
// version becomes garbage once the new one is committed. That read happens
// before this class's commit() (above) is ever called, so it is not
// protected by mHeadMutex.
//
// If two writers target disjoint sub-ranges of the same leaf concurrently,
// both can read the same pre-write version, each merge against it
// independently, and then commit in sequence (fully serialized by
// mHeadMutex, with no corruption of the metadata tree itself). But since
// each writer's merge was computed against a now-stale snapshot, the writer
// that commits second overwrites the first writer's leaf version outright
// -- losing the first writer's data -- and neither writer's locally-computed
// "old version" ever names the first writer's intervening file, so it is
// never queued with Garbage and survives on disk as an orphan.
//
// Locking the whole branch for the duration of the read-merge-write-commit
// sequence would close this, but at the cost of serializing all concurrent
// writers on the branch, not just ones actually contending for the same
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
void BranchImp::lockLeaf(const ColumnId &column, const ChunkRow &leaf) {
    LeafKey key(column, leaf);
    cor::ObjectLocker ol(mLeafLockMutex, "DB " + mDatabase.getLiteral() + " lockLeaf");
    while (mLockedLeaves.find(key) != mLockedLeaves.end()) {
        mLeafLockCondition.wait();
    }
    mLockedLeaves.insert(key);
}


void BranchImp::unlockLeaf(const ColumnId &column, const ChunkRow &leaf) {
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


void BranchImp::getColumns(std::set<ColumnName> &columns) const {
    try {
        DEBUG_LOCAL("BranchImp::getColumns%s\n", "");

        cor::ObjectLocker ol(mHeadMutex, "getColumns");
        for (auto ii = mColumnTable.begin(); ii != mColumnTable.end(); ++ii) {
            columns.insert(ii->first);
        }
    } catch (cor::Exception &err) {
        err.setWhat("BranchImp::getColumns() -- %s", err.what());
        throw err;
    }
}


void BranchImp::deleteColumn(const ColumnName &columnName) {
    try {
        DEBUG_LOCAL("BranchImp::DeleteColumn %s\n", columnName.getLiteral().c_str());

        // remove the column lifetime object from the table; when the last instance
        // is destroyed, the data is deleted by deleteColumnImp below
        {
            // don't allow destructor to call deleteColumnImp while holding this mutex, thus the
            // scoping here
            cor::ObjectLocker ol(mHeadMutex, "DeleteColumn");
            auto ii = mColumnTable.find(columnName);
            if (ii != mColumnTable.end()) {
                ii->second->deleteOnDestruction(); // arm deletion of data
            }
        }
        mColumnTable.erase(columnName.getLiteral());
        mColumnTable.persist(columnAliasGlob());
    } catch (cor::Exception &err) {
        err.setWhat("BranchImp::DeleteColumn() -- %s", err.what());
        throw err;
    }
}


void BranchImp::deleteColumnImp(Column &column) {
    try {
        printf("BranchImp::deleteColumnImp %s\n", column.getId().string().c_str());

        // delete the data for this column

        // grab write access to eternity
        cor::TimeRange tr(cor::Time::negativeInf(), cor::Time::positiveInf());
        AccessPtr ac = mDatabase.createInternalAccess(mBranchName);

        IOOperationPtr op = ac.createIOOperation(tr, eIterateForwards);
        if (!op)
            return; // should be impossible

        op->getImp().write(column, RecordVector());
        op->commit();
    } catch (cor::Exception &err) {
        err.setWhat("BranchImp::deleteColumn() -- %s", err.what());
        throw err;
    }
}


void BranchImp::getColumnTable(ColumnTable &columnTable) {
    DEBUG_LOCAL("BranchImp::getColumnTable %s\n", getLiteral().c_str());
    cor::ObjectLocker ol(mHeadMutex, "getColumnTable");
    columnTable = mColumnTable;
}


void BranchImp::copyColumnTable(std::shared_ptr<BranchImp> otherBranch) {
    DEBUG_LOCAL("BranchImp::copyColumnTable %s\n", getLiteral().c_str());

    // Make copy of other branch's columns while holding its mutex, and avoid
    // simultaneously holding our own to avoid deadlock hazards
    ColumnTable snapshot(nullptr);
    {
        cor::ObjectLocker sourceLock(otherBranch->mHeadMutex, "copyColumnTable (source)");
        snapshot = otherBranch->mColumnTable;
    }

    cor::ObjectLocker ol(mHeadMutex, "copyColumnTable");
    mColumnTable = snapshot;
    mColumnTable.persist(columnAliasGlob());
}


ColumnPtr BranchImp::openColumn(const ColumnName &columnName, const AddressResolver *templateResolver) {
    DEBUG_LOCAL("BranchImp::openColumn %s\n", columnName.getLiteral().c_str());
    cor::ObjectLocker ol(mHeadMutex, "openColumn");

    if (mColumnTable.find(columnName) == mColumnTable.end()) {
        ColumnId newColumn = ColumnId::random();
        const AddressResolver &resolver = templateResolver ? *templateResolver : mDatabase.getAddressResolver();
        mColumnTable[columnName] = std::make_shared<Column>(newColumn, resolver, this);
        mColumnTable.persist(columnAliasGlob());
    }
    return mColumnTable[columnName];
}


std::string BranchImp::columnAliasGlob() const {
    return getDatabaseImp().getFileNamer().getRoot() + "/branches/" + mBranchName + "_columns.*.json";
}


void BranchImp::getJournals(JournalMap &journals) {
    cor::ObjectLocker ol(mJournalMutex, "DB " + mDatabase.getLiteral() + " getJournals");

    journals.clear();
    journals = mJournals;
}


Journal BranchImp::getJournal(const ColumnId &column) {
    cor::ObjectLocker ol(mJournalMutex, "DB " + mDatabase.getLiteral() + " getJournal");

    Journal r;
    JournalMap::iterator i = mJournals.find(column);
    if (i != mJournals.end())
        r = i->second;
    return r;
}


AccessTable& BranchImp::getAccessTable() {
    return mAccessTable;
}


bool BranchImp::isDeleted() const {
    cor::ObjectLocker ol(mHeadMutex);
    return mDeleted;
}


void BranchImp::remove() {
    cor::ObjectLocker ol(mHeadMutex);
    //printf("Branch %s marked for Delete\n", getLiteral().c_str());
    mDeleted = true;
}


ColumnPtr BranchImp::getColumn(const ColumnName &columnName) {
    DEBUG_LOCAL("BranchImp::getColumn %s\n", columnName.getLiteral().c_str());
    cor::ObjectLocker ol(mHeadMutex, "getColumn");

    if (mColumnTable.find(columnName) == mColumnTable.end()) {
        return ColumnPtr(); // no such column
    }
    return mColumnTable[columnName];
}


void BranchImp::flushJournals() {
    DEBUG_LOCAL("[BranchImp::FlushJournals]%s\n", "");
    Context ctx("FlushJournals");
    JournalMap journals;
    getJournals(journals);

    if (journals.empty()) // nothing to do
    {
        DEBUG_LOCAL("[BranchImp::FlushJournals] Journals are empty; done flushing.%s\n", "");
        return;
    }

    // find extents of new data to write
    cor::TimeRange writeExtents;
    DEBUG_LOCAL("[BranchImp::FlushJournals] Initial value of writeExtents: [%s].\n", writeExtents.print().c_str());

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
    DEBUG_LOCAL("[BranchImp::FlushJournals] Producing extents of all journals...%s\n", "");
    {
        JournalMap::const_iterator jmci = journals.begin();
        for (; jmci != journals.end(); jmci++) {
            cor::TimeRange tr = jmci->second->extents();
            DEBUG_LOCAL(
                "[BranchImp::FlushJournals] Producing extents of journal [%s]: tr is [%s]...\n",
                jmci->first.string().c_str(),
                tr.print().c_str()
            );
            if (tr.valid()) {
                DEBUG_LOCAL("[BranchImp::FlushJournals] Producing extents of journal [%s]: tr             valid.\n",
                            jmci->first.string().c_str());
                if (!writeExtents.valid()) {
                    DEBUG_LOCAL("[BranchImp::FlushJournals] Producing extents of journal [%s]: writeExtents invalid.\n",
                                jmci->first.string().c_str());
                    DEBUG_LOCAL(
                        "[BranchImp::FlushJournals] Producing extents of journal [%s]: writeExtents becoming tr [%s].\n",
                        jmci->first.string().c_str(), tr.print().c_str());
                    writeExtents = tr;
                } else {
                    DEBUG_LOCAL("[BranchImp::FlushJournals] Producing extents of journal [%s]: writeExtents invalid.\n",
                                jmci->first.string().c_str());
                    writeExtents = writeExtents.superUnion(tr);
                }
            } else {
                DEBUG_LOCAL("[BranchImp::FlushJournals] Producing extents of journal [%s]: tr           invalid.\n",
                            jmci->first.string().c_str());
            }
            DEBUG_LOCAL("[BranchImp::FlushJournals] Producing extents of journal [%s]: Done.\n",
                        jmci->first.string().c_str());
        }
    }
    DEBUG_LOCAL("[BranchImp::FlushJournals] Producing extents of all journals: Done.%s\n", "");

    if (writeExtents.valid()) {
        JournalMap::iterator jmi = journals.begin();
        for (; jmi != journals.end(); jmi++) {
            Journal journal = jmi->second;

            cor::TimeRange tr = journal->extents();
            DEBUG_LOCAL("[BranchImp::FlushJournals] Flushing journal [%s]: [%s]...\n", jmi->first.string().c_str(),
                        tr.print().c_str());

            // nothing to write
            if (!tr.valid()) {
                DEBUG_LOCAL("[BranchImp::FlushJournals] Extents empty; nothing to write.%s\n", "");
                continue;
            }

            AccessPtr ac = mDatabase.createAccess(mBranchName, tr, eWrite);
            ac->open();

            DEBUG_LOCAL("[BranchImp::FlushJournals] [%s] flushing [%" PRId64 "] to [%" PRId64 "].\n",
                        jmi->first.string().c_str(),
                        tr.first().secondPortion(),
                        tr.final().secondPortion());
            RecordVector records;
            bool exclusiveBeginning = tr.first() == tr.final() ? false : true;
            journal->read(tr, records, exclusiveBeginning);
            DEBUG_LOCAL("[BranchImp::FlushJournals] [%s] has [%zu] records to flush.\n",
                        jmi->first.string().c_str(), records.size());
            DEBUG_LOCAL(
                "[BranchImp::FlushJournals] Journal [%s] w/ Extents [%s].\n",
                jmi->first.string().c_str(),
                journal->extents().print().c_str()
            );
            if (!records.empty()) {
                DEBUG_LOCAL("[BranchImp::FlushJournals] Read [%zu] records, [%" PRId64 "] to [%" PRId64 "] from journal.\n",
                            records.size(),
                            records.front().getTime().integerPart(),
                            records.back().getTime().integerPart());
            }
            // sanity
            if (records.empty()) {
                throw cor::Exception("Non-empty write timerange %s for journal at %s but no data to write",
                                     tr.print().c_str(), jmi->first.string().c_str());
            }

            IOOperationPtr op = ac.createIOOperation(tr, eIterateForwards);
            if (!op)
                return; // branch no longer exists!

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
                throw cor::Exception("BranchImp::flushJournals() -- column '%s' no longer exists",
                                     jmi->first.string().c_str());

            op->getImp().write(*columnPtr, records);
            op->commit();

            DEBUG_LOCAL("[BranchImp::FlushJournals] [%s] wrote [%zu] records ending at [%" PRId64 "], flushing up to [%" PRId64 "].\n",
                        jmi->first.string().c_str(),
                        records.size(),
                        records.back().getTime().integerPart(),
                        tr.final().secondPortion());

            journal->clear(tr.final());
        }
    } else {
        DEBUG_LOCAL("[BranchImp::FlushJournals] All journals are empty.%s\n", "");
    }
}


void BranchImp::loadJournals() {
    DEBUG_LOCAL("BranchImp::LoadJournals()%s\n", "");

    // create a Journal for every column this branch knows about (from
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


void BranchImp::initialize(const Version &headVersion) {
    DEBUG_LOCAL("BranchImp::Initialize() %s at %s\n", getLiteral().c_str(), headVersion.getLiteral().c_str());

    {
        cor::ObjectLocker ol(mHeadMutex, "DB " + mDatabase.getLiteral() + " Initialize");
        mHeadVersion = headVersion;
    }

    try {
        mColumnTable.load(columnAliasGlob());
        loadJournals();
    } catch (cor::Exception &err) {
        err.setWhat("BranchImp::Initialize() -- %s", err.what());
        throw err;
    }

    DEBUG_LOCAL("BranchImp::Initialize() -- %s complete\n", getLiteral().c_str());
}


MetaDataTable BranchImp::getHead() {
    cor::ObjectLocker ol(mHeadMutex, "DB " + mDatabase.getLiteral() + " getHead");

    TableAddress ta(ColumnId(), ChunkRow(), mHeadVersion);
    ta.setLayer(AddressResolver::columnChainDepth());
    return Cache::get().find(mDatabase, ta);
}


size_t BranchImp::totalSize() {
    DEBUG_LOCAL("BranchImp::TotalSize -- %s\n", getLiteral().c_str());

    // head
    size_t count = getHead()->rootTotalSize(mDatabase, mColumnTable);

    return count;
}


void BranchImp::countMissing(AsyncStatus &stats) {
    DEBUG_LOCAL("BranchImp::countMissing -- %s\n", getLiteral().c_str());


    // check head
    MetaDataTable head = getHead();
    head->rootCountMissing(mDatabase, stats, mColumnTable);
}


TagImpPtr BranchImp::tagHead(const std::string &tagName, bool temporary) {
    DEBUG_LOCAL("BranchImp::TagHead -- %s, tag %s\n", getLiteral().c_str(), tagName.c_str());

    // can't let head change during this operation
    cor::ObjectLocker headLock(mHeadMutex);

    Version tagVersion = getHead()->getTableAddress().getVersion();

    // DEFENSIVE; do not allow tag of empty branch
    if (tagVersion.invalid()) {
        printf("Branch::CreateTag (%s) -- branch is empty\n", tagName.c_str());
        return TagImpPtr();
    }

    TagImpPtr r = std::shared_ptr<TagImp>(new TagImp(&mDatabase,
                                                     tagName,
                                                     tagVersion,
                                                     getHead(),
                                                     temporary ? eTemporary : ePublic
    ));

    // create and persist column table for the new tag
    r->setColumns(mColumnTable);

    // this registers the tag with the database and prevents garbage collection of
    // its data; this is done while holding mHeadMutex, so the head will not change
    // and data can not be garbage collected until the end of this function, so it
    // is data safe
    mDatabase.addTag(r);

    return r;
}
}
