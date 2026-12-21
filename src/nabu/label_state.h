//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//

#pragma once

#include <atomic>
#include <functional>
#include <map>
#include <memory>
#include <set>
#include <utility>

#include <mcor/mcondition.h>
#include <mcor/mmutex.h>
#include <mcor/rwlock.h>

#include "access_table.h"
#include "async_status.h"
#include "column.h"
#include "interface_types.h"
#include "journal.h"
#include "label.h"
#include "metadata_table.h"
#include "version.h"

namespace nabu
{

class IOOperationImp;
class Database;
class DatabaseImp;
class LabelImp;


/** class LabelState : the shared, disk-backed state of one branch or
 *  tag; exactly one per label name in a database. Users never hold this
 *  directly -- each open of the label is a LabelImp (see label_imp.h),
 *  which holds this object's existence lock for its lifetime.
 *
 *  One class serves both branches and tags; the branch-only methods
 *  (append, extents, moveHead, deleteColumn, commit, lockLeaf/unlockLeaf)
 *  throw if this instance's type is eTag. Journals and leaf-locking are
 *  only ever populated for a branch-type instance.
 */
class LabelState : public std::enable_shared_from_this<LabelState>
{
public:
    LabelState(DatabaseImp& database,
             const std::string& labelName,
             LabelType labelType,
             LabelLifetime lifetime,
             const Version& version = Version());
    virtual ~LabelState();

    const std::string& getLiteral() const { return mLabelName; }
    LabelType getType() const { return mLabelType; }
    bool isBranch() const { return mLabelType == eBranch; }
    bool isTag() const { return mLabelType == eTag; }
    Version getVersion() const;

    size_t append(const ColumnName& column, const RecordVector& newData);

    // return the extents of readable data for given column, including
    // that currently in a Journal. If there is no data, TimeRange will
    // be Invalid
    cor::BigNumberRange extents(const ColumnName& column, Label::ExtentsType extentsType);

    // move the head version, and persist the move
    void moveHead(const Version& newHead);
    // move the head to 'origin's current head, and persist the move
    void moveHeadToHeadOf(LabelState& origin);

    // persist head version
    void persist();

    // returns true if the node is referenced by any label
    bool versionInUse(const NodeAddress& nodeAddress);

    // filter out the versions in 'diffs' that are in use in this database,
    // returning only those that are missing.
    void getUnusedVersions(const NodeAddress& ta, MetaDataMap diffs);

    // commits pending to current; branch-only
    void commit(const ColumnName& columnName, const AddressResolver& resolver,
                const std::map<ChunkRow, Garbage::Entry>& writtenLeaves,
                const cor::TimeRange& extent,
                GarbageIntent& intent);

    // Blocks until 'leaf' (within 'column') is not held by any other
    // caller, then marks it held by this caller. Must be paired with a
    // later unlockLeaf() of the same (column, leaf); branch-only. See the
    // rationale comment above the implementation in label_state.cpp.
    void lockLeaf(const ColumnName& column, const ChunkRow& leaf);
    void unlockLeaf(const ColumnName& column, const ChunkRow& leaf);

    // the columns recorded in the current head
    void getColumns(ColumnMap& columns);
    // remove the given column from this label; branch-only. The caller
    // must hold getExistenceLock()'s write side (a write-opened LabelImp)
    void deleteColumn(const ColumnName& columnName);
    // sets 'resolver' to columnName's own resolver and returns true if the
    // column exists in the current head; otherwise, if 'create', creates
    // it -- with templateResolver or, if null, the database default -- and
    // returns true; else returns false
    bool resolveColumn(const ColumnName& columnName,
                       AddressResolver& resolver,
                       const AddressResolver* templateResolver,
                       bool create);

    // returns the journals; branch-only (always empty for a tag)
    void getJournals(JournalMap& journals);
    // return a specific journal; will be NULL if not found
    Journal getJournal(const ColumnName& column);

    AccessTable& getAccessTable();

    bool isTemporary() const { return mLifetime == eTemporary; }
    bool isDeleted() const;
    // marks this label deleted; see DatabaseImp::eraseLabel()
    void markDeleted();

    // guards this label's structure; each LabelImp holds it, in its
    // open mode, for its whole lifetime
    cor::RWLock& getExistenceLock() { return mExistenceLock; }

    // creates an Access, outside the existence lock, for database
    // internals only; see the definition
    AccessPtr createInternalAccess();

    // send all data in journals to indexed storage; will block
    // until access is available to perform this action based on
    // data contents of all journals. This is not threadsafe, and
    // should only be called by the JournalThread. Branch-only (a no-op
    // for a tag, which has no journals).
    void flushJournals();

    // load journals; branch-only
    void loadJournals();

    // loads columns (and, for a branch, journals); the version is already
    // established by the constructor
    void initialize();

    MetaDataTable getHead();

    DatabaseImp& getDatabaseImp() { return mDatabase; }
    const DatabaseImp& getDatabaseImp() const { return mDatabase; }

    // iterates head, and (for a branch) its columns, to return the total
    // node count
    size_t totalSize();

    // iterates head, and (for a branch) its columns, to determine if all
    // files exist, updating stats
    void countMissing(AsyncStatus& stats);

    void validateAccess() { mAccessTable.validate(); }

    // create a new tag on the head of this label; branch-only. Returns
    // the new tag's creator write open (see DatabaseImp::claimLabel()),
    // or null if this branch is empty or a label of that name already
    // exists (then set in 'existing')
    std::shared_ptr<LabelImp> tagHead(const std::string& tagName, bool temporary,
                                      std::shared_ptr<LabelState>& existing);

private:
    DatabaseImp& mDatabase;
    const std::string mLabelName;
    const LabelType mLabelType;
    // guarded by mMutex
    Version mVersion;

    mutable cor::MMutex mMutex;
    // deliberately lock-free: isDeleted() is called from many places that
    // already hold DatabaseImp::mLabelTableMutex (e.g. getBranchState()'s
    // own isDeleted() filter), and taking mMutex there would risk an
    // AB-BA deadlock against anything that holds mMutex while wanting
    // mLabelTableMutex (e.g. tagHead()'s own claimLabel() call) -- see the
    // M5 writeup in the rearch plan.
    std::atomic<bool> mDeleted;
    cor::RWLock mExistenceLock;

    // replicates the head, applies 'change' to the replica, and makes it
    // the new head; the caller holds mMutex
    void commitHead(GarbageIntent& intent, const std::function<void(MetaDataTableImp*)>& change);

    // persist(), recording the files it writes and replaces in 'intent'
    void persist(GarbageIntent& intent);

    AccessTable mAccessTable;
    LabelLifetime mLifetime;

    // throws if this instance's type is not eBranch; call at the top of
    // every branch-only method
    void requireBranch(const char* operation) const;

    mutable cor::MMutex mJournalMutex;
    JournalMap mJournals;

    typedef std::pair<ColumnName, ChunkRow> LeafKey;
    mutable cor::MMutex mLeafLockMutex;
    mutable cor::MCondition mLeafLockCondition;
    std::set<LeafKey> mLockedLeaves;
};


typedef std::shared_ptr<LabelState> LabelStatePtr;

}
