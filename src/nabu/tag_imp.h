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
    // return a glob for the column name files of this tag
    std::string columnAliasGlob() const;

    MetaDataTable getHead();

    AccessTable& getAccessTable() { return mAccessTable; }

    bool isTemporary() const { return mType == eTemporary; }
    bool isDeleted() const;

    // mark the tag to be deleted (potentially deleting data) on destruction
    void Delete();
    void getColumns(ColumnTable& columns) override;
    // sets and persists this tag's own column table
    void setColumns(const ColumnTable& columns);
    void persist();

    virtual TagImp& getImp()
    {
        return *this;
    }

    virtual const TagImp& getImp() const
    {
        return *this;
    }

    DatabaseImp* getDatabaseImp() { return mDatabaseImp; }
    const DatabaseImp* getDatabaseImp() const { return mDatabaseImp; }

private:
    DatabaseImp* mDatabaseImp;
    MetaDataTable mRoot;

    AccessTable mAccessTable;
    TagType mType;
    ColumnTable mColumnTable;
    // return column of given name, or empty pointer if no such column
    ColumnPtr getColumn(const ColumnName& columnName);

    mutable cor::MMutex mMutex;
    bool mDeleted;
};


typedef std::shared_ptr<TagImp> TagImpPtr;

}
