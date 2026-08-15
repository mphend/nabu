//
//  column.h
//
//
//
#pragma once

#include <map>
#include <memory>

#include <mcor/muuid.h>

#include "metakey.h"

namespace nabu {

class BranchImp;


/** class Column
 *
 *  This class controls the lifetime of a column. The version and data
 *  access is handled by metadata.
 *
 */

typedef muuid::uuid ColumnId;

class Column {
public:
    Column(const ColumnId& id, BranchImp* branch);
    virtual ~Column();

    void deleteOnDestruction();
    ColumnId getId() const { return mId; }

protected:
    ColumnId mId;
    bool mDelete = false;
    BranchImp* mBranchImp = nullptr;
};


typedef std::shared_ptr<Column> ColumnPtr;

class ColumnTable : public std::map<MetaKey, ColumnPtr>
{
public:
    ColumnTable(BranchImp* branch);
    virtual ~ColumnTable();

    void load(const std::string& fileGlob);
    void persist(const std::string& fileGlob);

    void fromJson(const Json::Value& root);
    void toJson(Json::Value& root) const;
    std::string print() const;
private:
    BranchImp* mBranchImp = nullptr;
};

}