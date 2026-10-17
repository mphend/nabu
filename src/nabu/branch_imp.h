//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//

#pragma once

#include <map>
#include <memory>
#include <set>
#include <utility>

#include <mcor/mcondition.h>
#include <mcor/mmutex.h>

#include "access_table.h"
#include "async_status.h"
#include "branch.h"
#include "column.h"
#include "interface_types.h"
#include "journal.h"
#include "metadata_table.h"
#include "tag_imp.h"
#include "version.h"

namespace nabu
{

class IOOperationImp;
class Database;
class DatabaseImp;


/** class BranchImp
 *
 */

class BranchImp : public Branch
{
public:
    BranchImp(DatabaseImp& database,
        const std::string& branchName,
        TagType tagType);
    virtual ~BranchImp();

    // ---- Branch implementation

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

    // returns true if the node is referenced by any tag or by head
    bool versionInUse(const TableAddress& nodeAddress);

    // filter out the versions in 'diffs' that are in use in this database,
    // returning only those that are missing.
    void getUnusedVersions(const TableAddress& ta, MetaDataMap diffs);

    // commits pending to current
    void commit(const Column& column,
                const std::map<ChunkRow, Garbage::Entry>& writtenLeaves,
                const cor::TimeRange& extent);

    // Blocks until 'leaf' (within 'column') is not held by any other
    // caller, then marks it held by this caller. Must be paired with a
    // later unlockLeaf() of the same (column, leaf). See the rationale
    // comment above the implementation in branch_imp.cpp.
    void lockLeaf(const ColumnId& column, const ChunkRow& leaf);
    void unlockLeaf(const ColumnId& column, const ChunkRow& leaf);

    // return the columns
    void getColumns(std::set<ColumnName>& columns) const override;
    // remove the given column from the database
    void deleteColumn(const ColumnName& columnName);

    // XXX internal use
    void deleteColumnImp(Column& column);
    void getColumnTable(ColumnTable& columnTable);
    void copyColumnTable(std::shared_ptr<BranchImp> otherBranch);
    // if columnName does not already exist, the new Column's own
    // AddressResolver is a copy of templateResolver, or (if null) of this
    // database's default
    ColumnPtr openColumn(const ColumnName& columnName, const AddressResolver* templateResolver = nullptr);
    // return a glob finding column alias files for this branch
    std::string columnAliasGlob() const;

    // returns the journals
    void getJournals(JournalMap& journals);
    // return a specific journal; will be NULL if not found
    Journal getJournal(const ColumnId& column);

    AccessTable&  getAccessTable();

    bool isTemporary() const { return mType == eTemporary; }
    bool isDeleted() const;

    // send all data in journals to indexed storage; will block
    // until access is available to perform this action based on
    // data contents of all journals. This is not threadsafe, and
    // should only be called by the JournalThread.
    void flushJournals();

    // load journals
    void loadJournals();

    // find all persistence files for this branch and determine the
    // latest version; flush any journals
    void initialize(const Version& headVersion);

    // fetch the current head of this branch
    MetaDataTable getHead();

    // Returns the database implementation
    virtual DatabaseImp& getDatabaseImp()
    {
        return mDatabase;
    }
    // Returns the database implementation
    virtual const DatabaseImp& getDatabaseImp() const
    {
        return mDatabase;
    }

    virtual BranchImp& getImp()
    {
        return *this;
    }

    virtual const BranchImp& getImp() const
    {
        return *this;
    }

    // iterates head, tags, and child branches to return the total node
    // count
    size_t totalSize();

    // iterates head, tags, and child branches to determine if all files
    // exist, updating stats
    void countMissing(AsyncStatus& stats);

    void validateAccess() { mAccessTable.validate(); }

    // create a new tag on the head of this branch
    TagImpPtr tagHead(const std::string& tagName, bool temporary);

    // mark the branch to be deleted (potentially deleting data) on destruction
    void remove();

private:
    DatabaseImp& mDatabase;
    TagType mType;

    mutable cor::MMutex mHeadMutex;
    Version mHeadVersion;
    bool mDeleted;
    ColumnTable mColumnTable;
    // return column of given name, or empty pointer if no such column
    ColumnPtr getColumn(const ColumnName& columnName);

    AccessTable mAccessTable;

    mutable cor::MMutex mJournalMutex;
    JournalMap mJournals;

    typedef std::pair<ColumnId, ChunkRow> LeafKey;
    mutable cor::MMutex mLeafLockMutex;
    mutable cor::MCondition mLeafLockCondition;
    std::set<LeafKey> mLockedLeaves;
};


typedef std::shared_ptr<BranchImp> BranchImpPtr;

}
