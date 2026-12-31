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
#include "garbage_intent.h"
#include "io_op_imp.h"
#include "journal.h"
#include "label_imp.h"
#include "label_state.h"
#include "leak_detector.h"
#include "trace.h"

#define DEBUG 0
#define DEBUG_LOCAL(fmt, ...) \
            do { if (DEBUG) fprintf(stderr, fmt, __VA_ARGS__); } while (0)

namespace nabu {

LabelState::LabelState(DatabaseImp &database,
                    const std::string &labelName,
                    LabelType labelType,
                    LabelLifetime lifetime,
                    const Version &version) :
    mDatabase(database),
    mLabelName(labelName),
    mLabelType(labelType),
    mVersion(version),
    mMutex(std::string("label_") + labelName + "_mutex"),
    mDeleted(false),
    mExistenceLock(std::string("label_") + labelName + "_existence"),
    mAccessTable(labelName),
    mLifetime(lifetime),
    mJournalMutex("LabelJournalMutex"),
    mLeafLockMutex("LabelLeafLockMutex", false),
    mLeafLockCondition("LabelLeafLockCondition", mLeafLockMutex) {
    DEBUG_LOCAL("LabelState constructor '%s' (%s)\n", getLiteral().c_str(), labelTypeToString(labelType).c_str());
    LeakDetector::get().increment("Label");
}


LabelState::~LabelState() {
    DEBUG_LOCAL("LabelState destructor '%s'\n", getLiteral().c_str());
    LeakDetector::get().decrement("Label");
}


Version LabelState::getVersion() const {
    cor::ObjectLocker ol(mMutex, "getVersion");
    return mVersion;
}


void LabelState::requireBranch(const char *operation) const {
    if (!isBranch()) {
        throw cor::Exception("LabelState::%s() -- '%s' is a tag, not a branch", operation, getLiteral().c_str());
    }
}


size_t LabelState::append(const ColumnName &columnName, const RecordVector &records) {
    requireBranch("append");

    if (records.empty())
        return 0;

    // a first append creates the column, just as a first write does
    AddressResolver resolver;
    resolveColumn(columnName, resolver, nullptr, true);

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


cor::BigNumberRange LabelState::extents(const ColumnName &columnName, Label::ExtentsType extentsType) {
    requireBranch("extents");
    DEBUG_LOCAL("LabelState::Extents %s\n", columnName.getLiteral().c_str());

    try {
        AddressResolver resolver;
        if (!resolveColumn(columnName, resolver, nullptr, false)) {
            throw cor::Exception("Label %s has no column '%s'", getLiteral().c_str(), columnName.getLiteral().c_str());
        }

        cor::TimeRange tr;
        {
            // the head is walked under a ReadGuard -- see IOOperationImp::read()
            ReadGuard guard(mDatabase.getGarbage());
            tr = getHead()->rootWriteExtents(mDatabase, columnName, resolver);
        }

        // if looking for readable extents, include any records in the journal
        if (extentsType == Label::eReadable) {
            Journal journal = getJournal(columnName);
            if (journal) {
                tr = tr.superUnion(journal->extents());
            }
        }

        return tr;
    } catch (cor::Exception &err) {
        err.setWhat("LabelState::Extents() -- %s", err.what());
        throw err;
    }
}


// The move is persisted before mMutex is released, and only then is the
// old head queued for collection. The collector reads every label's
// head through mMutex (versionInUse()), so it never sees the new head
// before it is durable, and never collects the old one while the saved
// database still points at it.
void LabelState::moveHead(const Version &newHead) {
    requireBranch("moveHead");
    DEBUG_LOCAL("LabelState::MoveHead label %s moving head to %s\n",
                getLiteral().c_str(),
                newHead.getLiteral().c_str());

    GarbageIntentPtr intent = mDatabase.getGarbage().newIntent();
    cor::ObjectLocker ol(mMutex, "DB " + mDatabase.getLiteral() + " MoveHead");

    // the old head, if present, is garbage once the move is durable
    // (unless the head didn't move!)
    Version discarded = mVersion;
    if (discarded.valid() && (discarded != newHead))
        intent->recordOld(Garbage::Entry(NodeAddress(ChunkRow(), discarded), FileType::eRoot));

    mVersion = newHead;
    try {
        persist(*intent);
    } catch (...) {
        mVersion = discarded;
        throw;
    }
    intent->committed();
    intent->finish();
}


// The origin's mMutex is held across the whole move, so its head can't
// move on, and the version copied can't be collected, before this
// label's own reference to it is durable. The head is pending meanwhile
// (see Garbage::addPendingHead()): this label is already in the label
// table, but a collector check under way may have read it before the
// move, and may read the origin after it moves on.
void LabelState::moveHeadToHeadOf(LabelState &origin) {
    cor::ObjectLocker ol(origin.mMutex, "DB " + mDatabase.getLiteral() + " MoveHeadToHeadOf");
    PendingHead pending(mDatabase.getGarbage(), origin.mVersion);
    moveHead(origin.mVersion);
}


void LabelState::persist() {
    GarbageIntentPtr intent = mDatabase.getGarbage().newIntent();
    persist(*intent);
    intent->committed();
    intent->finish();
}


void LabelState::persist(GarbageIntent &intent) {
    DEBUG_LOCAL("LabelState::Persist() label %s, version %s\n", getLiteral().c_str(),
                getVersion().getLiteral().c_str());

    // propagate this label's new head version into the single global
    // root; every version-changing path (commit(), and whoever calls
    // moveHead()/tagHead()) already must call persist() for the change
    // to become durable, so this is the one choke point that needs it.
    // 'policy' (branch-vs-tag type and lifetime) is only actually
    // written on this label's first commit -- see rootCommitLabel()'s
    // comment -- but costs nothing to pass every time, so there is no
    // separate create-vs-update entry point to maintain.
    Json::Value policy;
    policy["labelType"] = labelTypeToString(getType());
    // the lifetime's key is still "tagType", as written by existing
    // databases -- a label's policy is fixed at its first commit
    policy["tagType"] = labelLifetimeToString(mLifetime);
    mDatabase.updateGlobalRoot(getLiteral(), getVersion(), policy, intent);
}


void LabelState::commit(const ColumnName &columnName, const AddressResolver &resolver,
                  const std::map<ChunkRow, Garbage::Entry> &writtenLeaves,
                  const cor::TimeRange &extent,
                  GarbageIntent &intent) {
    requireBranch("commit");
    DEBUG_LOCAL("LabelState::Commit %s %s\n", columnName.getLiteral().c_str(), extent.print().c_str());
    cor::ObjectLocker ol(mMutex, "DB " + mDatabase.getLiteral() + " Commit");

    Context ctx("LabelState::Commit column %s %s",
                columnName.getLiteral().c_str(),
                extent.print().c_str());

    commitHead(intent, [&](MetaDataTableImp *newHead) {
        newHead->rootCommit(mDatabase, columnName, resolver, writtenLeaves, extent, intent);
    });

    // still under mMutex, so no later head change can stop using one of
    // these files before its claim is released
    for (const auto &kv : writtenLeaves)
        intent.published(kv.second);
}


// The one sequence by which this label's head changes through a
// metadata commit (data, column creation, column removal): every caller
// holds mMutex, so head changes are serialized against each other. Every
// file written, and every file the new head stops using, is recorded in
// 'intent' before the commit is persisted (made durable); the old files
// are queued only after that. The collector reads this label's head
// through mMutex, so it never sees the new head before it is durable.
void LabelState::commitHead(GarbageIntent &intent, const std::function<void(MetaDataTableImp*)> &change) {
    NodeAddress ta(ChunkRow(), mVersion);
    ta.setLayer(AddressResolver::columnHashDepth());
    ta.setKind(AddressKind::eGeneric);
    MetaDataTable head = Cache::get().findAndAssert(mDatabase, ta);

    // held by a shared pointer of its own: another database in this
    // process can make a table with the same content at the same moment,
    // and its put() then displaces this one from the Cache
    MetaDataTable newHead(head->replicate());

    Cache::get().remove(head);

    change(newHead.get());
    newHead->hashVersion();
    newHead->persist(mDatabase, intent);

    // add new version to cache
    Cache::get().put(newHead);

    intent.recordOld(Garbage::Entry(head->getNodeAddress(), FileType::eMetaData));

    // update info about label, and persist
    Version previous = mVersion;
    mVersion = newHead->getNodeAddress().getVersion();
    try {
        persist(intent);
    } catch (...) {
        mVersion = previous;
        throw;
    }

    intent.committed();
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
void LabelState::lockLeaf(const ColumnName &column, const ChunkRow &leaf) {
    LeafKey key(column, leaf);
    cor::ObjectLocker ol(mLeafLockMutex, "DB " + mDatabase.getLiteral() + " lockLeaf");
    while (mLockedLeaves.find(key) != mLockedLeaves.end()) {
        mLeafLockCondition.wait();
    }
    mLockedLeaves.insert(key);
}


void LabelState::unlockLeaf(const ColumnName &column, const ChunkRow &leaf) {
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


// read from the head's column directory, the only record of which
// columns exist; the head is walked under a ReadGuard -- see
// IOOperationImp::read()
void LabelState::getColumns(ColumnMap &columns) {
    std::vector<DirectoryEntry> entries;
    {
        ReadGuard guard(mDatabase.getGarbage());
        getHead()->rootEnumerateColumns(mDatabase, entries);
    }

    columns.clear();
    for (const DirectoryEntry &entry : entries) {
        AddressResolver resolver;
        resolver.fromJson(entry.mPolicy);
        columns[ColumnName(entry.mName)] = resolver;
    }
}


// No locking of its own: the caller is a write-opened LabelImp, which
// holds getExistenceLock()'s write side, so no other open of this label
// (and so no Access of one) can exist while the data is erased. The
// data is deleted through the normal write path, via an internal Access
// that doesn't touch the existence lock (it is not recursive).
void LabelState::deleteColumn(const ColumnName &columnName) {
    requireBranch("deleteColumn");
    try {
        DEBUG_LOCAL("LabelState::DeleteColumn %s\n", columnName.getLiteral().c_str());

        DirectoryEntry entry = getHead()->lookupColumnEntry(mDatabase, columnName);
        if (entry.mName.empty())
            return; // no such column

        // its journal's pending records go with it. No flush can be
        // writing them meanwhile: flushJournals() opens the label for
        // read, which the caller's write open excludes
        {
            cor::ObjectLocker jl(mJournalMutex, "DB " + mDatabase.getLiteral() + " DeleteColumn (journal)");
            JournalMap::iterator j = mJournals.find(columnName);
            if (j != mJournals.end()) {
                cor::TimeRange tr = j->second->extents();
                if (tr.valid())
                    j->second->clear(tr.final());
                mJournals.erase(j);
            }
        }

        if (entry.mVersion.valid()) {
            // write an empty set over eternity: deletes all of its data,
            // queueing every one of its files as garbage
            AddressResolver resolver;
            resolver.fromJson(entry.mPolicy);
            cor::TimeRange tr(cor::Time::negativeInf(), cor::Time::positiveInf());
            AccessPtr ac = createInternalAccess();
            IOOperationPtr op = ac.createIOOperation(tr, eIterateForwards);
            if (op) {
                op->getImp().writeColumn(columnName, resolver, RecordVector());
                op->commit();
            }
        }

        // then remove the (now empty) column's directory entry
        GarbageIntentPtr intent = mDatabase.getGarbage().newIntent();
        cor::ObjectLocker ol(mMutex, "DeleteColumn (erase)");
        commitHead(*intent, [&](MetaDataTableImp *newHead) {
            newHead->rootRemoveColumn(mDatabase, columnName, *intent);
        });
        intent->finish();
    } catch (cor::Exception &err) {
        err.setWhat("LabelState::DeleteColumn() -- %s", err.what());
        throw err;
    }
}


// Used only where the existence lock is already held for write by this
// thread (deleteColumn()), so it must not try to take it again; the
// internal LabelImp it hangs off of holds no lock at all.
AccessPtr LabelState::createInternalAccess() {
    LabelImpPtr label = LabelImp::openInternal(shared_from_this());
    return label->getImp().createInternalAccess();
}


// Creating a column is the first write to it: the column's directory
// entry, and with it the resolver it keeps for life, is committed to the
// head right here, before any of its data is written -- so the head is
// the only record of which columns exist and how each is laid out, with
// nothing held in memory ahead of it. The check and the create happen
// under mMutex, which serializes every head change (commitHead()), so of
// two writers creating the same column, the second finds the first's
// entry and adopts its resolver. This needs only a read open of the
// label: creating a column adds to it, removing nothing anyone relies on.
bool LabelState::resolveColumn(const ColumnName &columnName,
                               AddressResolver &resolver,
                               const AddressResolver *templateResolver,
                               bool create) {
    cor::ObjectLocker ol(mMutex, "resolveColumn");

    DirectoryEntry entry = getHead()->lookupColumnEntry(mDatabase, columnName);
    if (!entry.mName.empty()) {
        resolver.fromJson(entry.mPolicy);
        return true;
    }
    if (!create)
        return false;

    requireBranch("resolveColumn");
    resolver = templateResolver ? *templateResolver : mDatabase.getAddressResolver();
    GarbageIntentPtr intent = mDatabase.getGarbage().newIntent();
    commitHead(*intent, [&](MetaDataTableImp *newHead) {
        newHead->rootCreateColumn(mDatabase, columnName, resolver, *intent);
    });
    intent->finish();
    return true;
}


void LabelState::getJournals(JournalMap &journals) {
    cor::ObjectLocker ol(mJournalMutex, "DB " + mDatabase.getLiteral() + " getJournals");

    journals.clear();
    journals = mJournals;
}


Journal LabelState::getJournal(const ColumnName &column) {
    cor::ObjectLocker ol(mJournalMutex, "DB " + mDatabase.getLiteral() + " getJournal");

    Journal r;
    JournalMap::iterator i = mJournals.find(column);
    if (i != mJournals.end())
        r = i->second;
    return r;
}


AccessTable& LabelState::getAccessTable() {
    return mAccessTable;
}


bool LabelState::isDeleted() const {
    return mDeleted;
}


void LabelState::markDeleted() {
    mDeleted = true;
}


void LabelState::flushJournals() {
    if (!isBranch()) // tags have no journals
        return;

    DEBUG_LOCAL("[LabelState::FlushJournals]%s\n", "");
    Context ctx("FlushJournals");
    JournalMap journals;
    getJournals(journals);

    if (journals.empty()) // nothing to do
    {
        DEBUG_LOCAL("[LabelState::FlushJournals] Journals are empty; done flushing.%s\n", "");
        return;
    }

    // find extents of new data to write
    cor::TimeRange writeExtents;
    DEBUG_LOCAL("[LabelState::FlushJournals] Initial value of writeExtents: [%s].\n", writeExtents.print().c_str());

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

            // open without waiting: a write open (a column or label
            // delete in progress) or a deleted label just defers this
            // journal to a later flush, rather than stalling the journal
            // thread for every label behind it
            LabelImpPtr label = LabelImp::open(shared_from_this(), eRead, -1);
            if (!label)
                return;
            AccessPtr ac = label->createAccess(tr, eWrite);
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

            // the journal's column was created in the head by its first
            // append(), so its resolver is found there
            AddressResolver resolver;
            // DEFENSIVE
            if (!resolveColumn(jmi->first, resolver, nullptr, false))
                throw cor::Exception("LabelState::flushJournals() -- column '%s' no longer exists",
                                     jmi->first.getLiteral().c_str());

            op->getImp().writeColumn(jmi->first, resolver, records);
            op->commit();

            journal->clear(tr.final());
        }
    }
}


void LabelState::loadJournals() {
    if (!isBranch()) // tags have no journals
        return;

    DEBUG_LOCAL("LabelState::LoadJournals()%s\n", "");

    // create a Journal for every column in the head -- a column's first
    // append() created it there, so a column with journaled records is
    // always found
    ColumnMap columns;
    getColumns(columns);
    for (auto ci = columns.begin(); ci != columns.end(); ++ci) {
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


void LabelState::initialize() {
    DEBUG_LOCAL("LabelState::Initialize() %s at %s\n", getLiteral().c_str(), getVersion().getLiteral().c_str());

    try {
        loadJournals(); // no-op for a tag
    } catch (cor::Exception &err) {
        err.setWhat("LabelState::Initialize() -- %s", err.what());
        throw err;
    }

    DEBUG_LOCAL("LabelState::Initialize() -- %s complete\n", getLiteral().c_str());
}


MetaDataTable LabelState::getHead() {
    cor::ObjectLocker ol(mMutex, "DB " + mDatabase.getLiteral() + " getHead");

    NodeAddress ta(ChunkRow(), mVersion);
    ta.setLayer(AddressResolver::columnHashDepth());
    ta.setKind(AddressKind::eGeneric);
    return Cache::get().findAndAssert(mDatabase, ta);
}


size_t LabelState::totalSize() {
    DEBUG_LOCAL("LabelState::TotalSize -- %s\n", getLiteral().c_str());

    return getHead()->rootTotalSize(mDatabase);
}


void LabelState::countMissing(AsyncStatus &stats) {
    DEBUG_LOCAL("LabelState::countMissing -- %s\n", getLiteral().c_str());

    getHead()->rootCountMissing(mDatabase, stats);
}


LabelImpPtr LabelState::tagHead(const std::string &tagName, bool temporary, LabelStatePtr &existing) {
    existing.reset();
    requireBranch("tagHead");
    DEBUG_LOCAL("LabelState::TagHead -- %s, tag %s\n", getLiteral().c_str(), tagName.c_str());

    // can't let head change during this operation
    cor::ObjectLocker headLock(mMutex);

    Version tagVersion = getVersion();

    // DEFENSIVE; do not allow tag of empty branch
    if (tagVersion.invalid()) {
        printf("LabelState::tagHead (%s) -- branch is empty\n", tagName.c_str());
        return LabelImpPtr();
    }

    // until the tag is in the label table, a collector check under way
    // can't see it, and may read this branch after it moves on (see
    // Garbage::addPendingHead())
    PendingHead pending(mDatabase.getGarbage(), tagVersion);

    LabelStatePtr r = std::make_shared<LabelState>(mDatabase,
                                                tagName,
                                                eTag,
                                                temporary ? eTemporary : ePermanent,
                                                tagVersion
    );

    // the new tag's version is already the source branch's current head,
    // so it has the identical, already-shared, content-addressed column
    // directory -- no copy needed

    // this registers the tag with the database and prevents garbage collection of
    // its data; this is done while holding mMutex, so the head will not change
    // and data can not be garbage collected until the end of this function, so it
    // is data safe. The tag is registered already write-opened by its creator,
    // so nobody else can open it until the caller has finished building it.
    // If another creator already holds the name, nothing is registered and
    // 'existing' is that label instead, for the caller to open once it has
    // released this branch's mMutex (opening blocks).
    LabelImpPtr creator = mDatabase.claimLabel(r, existing);
    if (!creator)
        return creator;

    // persisted before mMutex is released: once the head moves on, the
    // collector would find the old head unused but for this tag, and it
    // must not pass over files the saved database doesn't yet keep
    try {
        creator->persist();
    } catch (...) {
        mDatabase.abandonCreate(creator);
        throw;
    }
    return creator;
}
}
