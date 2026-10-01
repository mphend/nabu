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

class BranchImp;

class AddressResolver;


/** class Column
 *
 *  This class controls the lifetime of a column. The version and data
 *  access is handled by metadata.
 *
 */

/** class ColumnId : the formal name of a column as used to store
 *  data, implemented as a thin wrapper around a UUID
 *
 */
class ColumnId {
public:
    ColumnId() = default;
    ColumnId(const muuid::uuid& id) : mId(id) {}

    static ColumnId random() { return ColumnId(muuid::uuid::random()); }

    operator const muuid::uuid&() const { return mId; }

    std::string string() const { return mId.string(); }
    void set(const std::string& s) { mId.set(s); }
    bool empty() const { return mId.is_nil(); }

    // hash of the uuid's string representation
    cor::HashValue hash() const;

    bool operator<(const ColumnId& other) const { return mId.less_than(other.mId); }
    bool operator==(const ColumnId& other) const { return mId.equal(other.mId); }

private:
    muuid::uuid mId;
};

class Column {
public:
    // 'addressResolver' becomes this column's own, independent copy (used
    // to resolve this column's data into ChunkRows/DataFiles), letting
    // different columns use different radix schemes
    Column(const ColumnId& id, const AddressResolver& addressResolver, BranchImp* branch);
    virtual ~Column();

    // delete the column in the database when this object is destroyed
    void deleteOnDestruction();

    ColumnId getId() const { return mId; }

    // return the AddressResolver for this column
    const AddressResolver& getAddressResolver() const { return *mAddressResolver; }

protected:
    ColumnId mId;
    std::shared_ptr<AddressResolver> mAddressResolver;
    bool mDelete = false;
    BranchImp* mBranchImp = nullptr;
};


typedef std::shared_ptr<Column> ColumnPtr;

/* class ColumnTable : association of human-readable column name to
 * the actual Column entity. Because different branches might have
 * collision of column names, the human name is associated with a
 * UUID which is how the column is known when used as an address.
 */
class ColumnTable : public std::map<ColumnName, ColumnPtr>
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