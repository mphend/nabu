//
// tag_imp.h
//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//

#pragma once

#include <memory>

#include <mcor/locking_accessor.h>
#include <mcor/mmutex.h>

#include "access_table.h"
#include "column.h"
#include "metadata_table.h"
#include "tag.h"
#include "version.h"


namespace nabu
{

class BranchImp;

/** class Tag
 *
 */

class TagImp : public Tag
{
public:
    TagImp(DatabaseImp* databaseImp,
           const std::string& tagName,
           const Version& tagVersion,
           MetaDataTable root,
           TagType type);
    virtual ~TagImp();

    // loads columns
    void initialize();
    // return a glob finding column alias files for this branch
    std::string columnAliasGlob() const;

    MetaDataTable GetHead();

    AccessTable& GetAccessTable() { return mAccessTable; }

    bool IsTemporary() const { return mType == eTemporary; }
    bool IsDeleted() const;

    // mark the tag to be deleted (potentially deleting data) on destruction
    void Delete();
    void getColumns(ColumnTable& columns) override;
    void Persist();

    virtual TagImp& GetImp()
    {
        return *this;
    }

    virtual const TagImp& GetImp() const
    {
        return *this;
    }

    DatabaseImp* GetDatabaseImp() { return mDatabaseImp; }
    const DatabaseImp* GetDatabaseImp() const { return mDatabaseImp; }

private:
    DatabaseImp* mDatabaseImp;
    MetaDataTable mRoot;

    AccessTable mAccessTable;
    TagType mType;
    ColumnTable mColumnTable;
    // return column of given name, or empty pointer if no such column
    ColumnPtr getColumn(const MetaKey& columnName);

    mutable cor::MMutex mMutex;
    bool mDeleted;
};


typedef std::shared_ptr<TagImp> TagImpPtr;

}
