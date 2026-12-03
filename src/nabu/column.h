//
//  column.h
//
//
//
#pragma once

#include <map>
#include <memory>

#include <mcor/hash_md5.h>
#include <mcor/muuid.h>

#include "column_name.h"

namespace nabu {

class LabelImp;

class AddressResolver;


/** class Column
 *
 *  This class controls the lifetime of a column. The version and data
 *  access is handled by metadata. A column has no identity beyond its
 *  name -- exactly like a Label, it is resolved into the tree by
 *  hash-of-name (see AddressResolver::resolveColumnRow()), not by any
 *  separately-minted id.
 */
class Column {
public:
    // 'addressResolver' becomes this column's own, independent copy (used
    // to resolve this column's data into ChunkRows/DataFiles), letting
    // different columns use different radix schemes
    Column(const ColumnName& name, const AddressResolver& addressResolver, LabelImp* label);
    virtual ~Column();

    // delete the column in the database when this object is destroyed
    void deleteOnDestruction();

    const ColumnName& getName() const { return mName; }

    // return the AddressResolver for this column
    const AddressResolver& getAddressResolver() const { return *mAddressResolver; }

protected:
    ColumnName mName;
    std::shared_ptr<AddressResolver> mAddressResolver;
    bool mDelete = false;
    LabelImp* mLabelImp = nullptr;
};


typedef std::shared_ptr<Column> ColumnPtr;

/* class ColumnTable : association of human-readable column name to
 * the actual Column entity.
 *
 * This is an in-memory index only -- rebuilt from the column-hash chain's
 * own stored entries (see LabelImp::refreshColumnTable()), not persisted
 * independently. fromJson()/toJson() remain for the unrelated remote-API
 * wire format (see server's uri_branch.cpp/nabu_client::Label::getColumns()).
 */
class ColumnTable : public std::map<ColumnName, ColumnPtr>
{
public:
    ColumnTable(LabelImp* label);
    virtual ~ColumnTable();

    void fromJson(const Json::Value& root);
    void toJson(Json::Value& root) const;
    std::string print() const;
private:
    LabelImp* mLabelImp = nullptr;
};

}
