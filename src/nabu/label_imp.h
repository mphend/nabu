//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//

#pragma once

#include <atomic>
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


/** class LabelImp : the local, disk-backed implementation of Label.
 *
 *  One class serves both branches and tags (see Label::getType()); the
 *  branch-only methods (append, extents, moveHead, deleteColumn, commit,
 *  lockLeaf/unlockLeaf) throw if this instance's type is eTag. Journals and
 *  leaf-locking are likewise only ever populated for a branch-type
 *  instance -- a tag-type instance simply never touches them.
 */
class LabelImp : public Label
{
public:
    LabelImp(DatabaseImp& database,
             const std::string& labelName,
             LabelType labelType,
             TagType type,
             const Version& version = Version());
    virtual ~LabelImp();

    // ---- Label implementation

    size_t append(const ColumnName& column, const RecordVector& newData);

    // return the extents of readable data for given column, including
    // that currently in a Journal. If there is no data, TimeRange will
    // be Invalid
    cor::BigNumberRange extents(const ColumnName& column, ExtentsType extentsType);

    // move the head version
    void moveHead(const Version& newHead);

    void setColumns(const ColumnTable& columns) override;

    // persist head version
    void persist();

    // returns true if the node is referenced by any label
    bool versionInUse(const NodeAddress& nodeAddress);

    // filter out the versions in 'diffs' that are in use in this database,
    // returning only those that are missing.
    void getUnusedVersions(const NodeAddress& ta, MetaDataMap diffs);

    // commits pending to current; branch-only
    void commit(const Column& column,
                const std::map<ChunkRow, Garbage::Entry>& writtenLeaves,
                const cor::TimeRange& extent);

    // Blocks until 'leaf' (within 'column') is not held by any other
    // caller, then marks it held by this caller. Must be paired with a
    // later unlockLeaf() of the same (column, leaf); branch-only. See the
    // rationale comment above the implementation in label_imp.cpp.
    void lockLeaf(const ColumnName& column, const ChunkRow& leaf);
    void unlockLeaf(const ColumnName& column, const ChunkRow& leaf);

    // return the columns
    void getColumns(ColumnTable& columns) override;
    // remove the given column from this label; branch-only. See
    // cor::RWLock::writeLock(int) for the 'timeout' convention.
    void deleteColumn(const ColumnName& columnName, int timeout = 0);

    // XXX internal use -- actually deletes columnName's data; called only
    // from deleteColumn(), which already holds getExistenceLock()'s
    // write-side
    void deleteColumnImp(const ColumnName& columnName);
    // if columnName does not already exist, the new Column's own
    // AddressResolver is a copy of templateResolver, or (if null) of this
    // database's default
    ColumnPtr openColumn(const ColumnName& columnName, const AddressResolver* templateResolver = nullptr);
    // rebuilds mColumnTable from the column-hash chain reachable from the
    // current head (see MetaDataTableImp::rootEnumerateColumns()) -- the
    // in-memory index is derived from the tree, not persisted separately.
    // Called at initialize() and whenever this label's own head is set to
    // a version it didn't already reflect (tagHead(), createOrReturnBranch()).
    void refreshColumnTable();

    // returns the journals; branch-only (always empty for a tag)
    void getJournals(JournalMap& journals);
    // return a specific journal; will be NULL if not found
    Journal getJournal(const ColumnName& column);

    AccessTable& getAccessTable();

    bool isTemporary() const { return mType == eTemporary; }
    bool isDeleted() const;
    // marks this label as no longer deleted; used only to roll back
    // remove() when the caller failed to drain getExistenceLock() in time
    // (see DatabaseImp::deleteBranch()/deleteTag())
    void cancelRemove();

    // guards this label's structural existence (write: this label or one
    // of its columns is being deleted) against ongoing use (read: an
    // Access is open against this label, held for that Access's whole
    // lifetime -- see AccessImp). Replaces the old shared_ptr-refcount-
    // as-safety-mechanism pattern; see the M5 writeup in the rearch plan.
    cor::RWLock& getExistenceLock() { return mExistenceLock; }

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

    virtual DatabaseImp& getDatabaseImp() { return mDatabase; }
    virtual const DatabaseImp& getDatabaseImp() const { return mDatabase; }

    virtual LabelImp& getImp() { return *this; }
    virtual const LabelImp& getImp() const { return *this; }

    // iterates head, and (for a branch) its columns, to return the total
    // node count
    size_t totalSize();

    // iterates head, and (for a branch) its columns, to determine if all
    // files exist, updating stats
    void countMissing(AsyncStatus& stats);

    void validateAccess() { mAccessTable.validate(); }

    // create a new tag on the head of this label; branch-only
    std::shared_ptr<LabelImp> tagHead(const std::string& tagName, bool temporary);

    // mark the label to be deleted (potentially deleting data) on destruction
    void remove();

private:
    DatabaseImp& mDatabase;

    mutable cor::MMutex mMutex;
    // deliberately lock-free: isDeleted() is called from many places that
    // already hold DatabaseImp::mLabelTableMutex (e.g. getBranchImp()'s
    // own isDeleted() filter), and taking mMutex there would risk an
    // AB-BA deadlock against anything that holds mMutex while wanting
    // mLabelTableMutex (e.g. tagHead()'s own addLabel() call) -- see the
    // M5 writeup in the rearch plan.
    std::atomic<bool> mDeleted;
    cor::RWLock mExistenceLock;
    ColumnTable mColumnTable;
    // return column of given name, or empty pointer if no such column
    ColumnPtr getColumn(const ColumnName& columnName);

    AccessTable mAccessTable;
    TagType mType;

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


typedef std::shared_ptr<LabelImp> LabelImpPtr;

}
