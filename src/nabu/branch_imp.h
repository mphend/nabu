//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//

#pragma once

#include <map>
#include <memory>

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

    size_t Append(const MetaKey& column, const RecordVector& newData);

    // return the extents of readable data for given column, including
    // that currently in a Journal. If there is no data, TimeRange will
    // be Invalid
    cor::TimeRange Extents(const MetaKey& column, ExtentsType extentsType);

    // move the head version
    void MoveHead(const Version& newHead);

    void setColumns(const ColumnTable& columns) override;

    // persist head version
    void Persist();

    // returns true if the node is referenced by any tag or by head
    bool VersionInUse(const TableAddress& nodeAddress);

    // filter out the versions in 'diffs' that are in use in this database,
    // returning only those that are missing.
    void GetUnusedVersions(const TableAddress& ta, MetaDataMap diffs);

    // commits pending to current
    void commit(const ColumnId& columnId,
                const std::map<TimePath, Garbage::Entry>& writtenLeaves,
                const cor::TimeRange& extent);

    // return the columns
    void getColumns(std::set<MetaKey>& columns) const override;
    // remove the given column from the database
    void DeleteColumn(const MetaKey& columnName);

    // XXX internal use
    void deleteColumnImp(Column& column);
    void getColumnTable(ColumnTable& columnTable);
    ColumnPtr openColumn(const MetaKey& columnName);
    // return a glob finding column alias files for this branch
    std::string columnAliasGlob() const;

    // returns the journals
    void GetJournals(JournalMap& journals);
    // return a specific journal; will be NULL if not found
    Journal GetJournal(const MetaKey& column);

    AccessTable&  GetAccessTable();

    bool IsTemporary() const { return mType == eTemporary; }
    bool IsDeleted() const;

    // send all data in journals to indexed storage; will block
    // until access is available to perform this action based on
    // data contents of all journals. This is not threadsafe, and
    // should only be called by the JournalThread.
    void FlushJournals();

    // load journals
    void LoadJournals();

    // find all persistence files for this branch and determine the
    // latest version; flush any journals
    void Initialize(const Version& headVersion);

    // fetch the current head of this branch
    MetaDataTable GetHead();

    // Returns the database implementation
    virtual DatabaseImp& GetDatabaseImp()
    {
        return mDatabase;
    }
    // Returns the database implementation
    virtual const DatabaseImp& GetDatabaseImp() const
    {
        return mDatabase;
    }

    virtual BranchImp& GetImp()
    {
        return *this;
    }

    virtual const BranchImp& GetImp() const
    {
        return *this;
    }

    // iterates head, tags, and child branches to return the total node
    // count
    size_t TotalSize();

    // iterates head, tags, and child branches to determine if all files
    // exist, updating stats
    void CountMissing(AsyncStatus& stats);

    void ValidateAccess() { mAccessTable.Validate(); }

    // create a new tag on the head of this branch
    TagImpPtr TagHead(const std::string& tagName, bool temporary);

    // mark the branch to be deleted (potentially deleting data) on destruction
    void Delete();

private:
    DatabaseImp& mDatabase;
    TagType mType;

    mutable cor::MMutex mHeadMutex;
    Version mHeadVersion;
    bool mDeleted;
    ColumnTable mColumnTable;
    // return column of given name, or empty pointer if no such column
    ColumnPtr getColumn(const MetaKey& columnName);

    AccessTable mAccessTable;

    mutable cor::MMutex mJournalMutex;
    JournalMap mJournals;
};


typedef std::shared_ptr<BranchImp> BranchImpPtr;

}
