//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//

#pragma once

#include <memory>
#include <set>
#include <string>

#include <mcor/big_number_range.h>
#include <mcor/muuid.h>
#include <mcor/timerange.h>

#include "access.h"
#include "column.h"
#include "column_name.h"
#include "database.h"
#include "exception.h"
#include "interface_types.h"
#include "metadata_table.h"
#include "record.h"
#include "version.h"

namespace nabu
{

class LabelImp;
class DatabaseImp;

/** class Label : one open of a named, versioned entry point (a branch or
 *  a tag) into the metadata tree.
 *
 *  Obtained from Database::openLabel() (or the getBranch()/getTag()/
 *  create*() family, which open for read). Each instance has its own
 *  handle, and for its whole lifetime holds the label's existence lock
 *  in the mode it was opened with: eRead guarantees nothing the holder
 *  relies on is removed or changed (the label itself, its existing
 *  columns and their resolvers) -- columns may still be added, by a first
 *  write to them; eWrite is exclusive and permits removal (deleteColumn(),
 *  remove()). The mode is structural only -- data is read and written
 *  through Accesses, created from this object, under either mode.
 *
 *  The branch-only methods below throw if called on a label whose type
 *  is eTag.
 */
class Label : public std::enable_shared_from_this<Label>
{
public:
    Label(Database& database,
          const std::string& labelName,
          LabelType type,
          AccessType mode,
          const muuid::uuid& handle);
    virtual ~Label();

    const std::string& getLiteral() const { return mLabelName; }
    LabelType getType() const { return mLabelType; }
    bool isBranch() const { return mLabelType == eBranch; }
    bool isTag() const { return mLabelType == eTag; }

    muuid::uuid getHandle() const { return mHandle; }
    AccessType getMode() const { return mMode; }
    bool isWriteOpen() const { return mMode == eWrite; }

    enum ExtentsType { eReadable, eWriteable };

    // ---- branch-only; throw if this label's type is eTag

    virtual cor::BigNumberRange extents(const ColumnName& column, ExtentsType extentsType) = 0;
    // append newData to column, ignoring data that is already present (has
    // identical or later time). Returns number of items appended.
    virtual size_t append(const ColumnName& column, const RecordVector& newData) = 0;
    // moves the head and persists the move; for a sync only, so it
    // requires garbage collection to be disabled
    virtual void moveHead(const Version& newHeadVersion) = 0;
    // remove the given column from the label; requires a write open
    virtual void deleteColumn(const ColumnName& column) = 0;

    // ---- common to both types

    virtual void persist() = 0;
    // the label's columns, as recorded in its head
    virtual void getColumns(ColumnMap& columns) = 0;
    bool hasColumn(const ColumnName& column);

    virtual MetaDataTable getHead() = 0;
    virtual Version getVersion() const = 0;

    // iterates head (and, for a branch, its columns) to return the total
    // node count
    virtual size_t totalSize() = 0;

    // marks the label for deletion, which happens when this object is
    // destroyed; requires a write open
    virtual void remove() = 0;

    // create an Access of this label; a tag access must be eRead
    virtual AccessPtr createAccess(const cor::BigNumberRange& timeRange, AccessType type) = 0;

    // keep this open alive (remote handles age out otherwise)
    virtual void tick() = 0;

    // this needs to be defined for template in mcor/resource_cache.h
    virtual void getChildKeys(std::set<std::string>& keys) = 0;

    Database& getDatabase() { return mDatabase; }
    const Database& getDatabase() const { return mDatabase; }

    // Returns the database implementation
    // this should only be invoked on LabelImp objects, which override this
    virtual DatabaseImp& getDatabaseImp()
    {
        throw nabu::FatalException(mDatabase.getLiteral(), "getDatabaseImp() called on a non-concrete Label instance");
    }
    virtual const DatabaseImp& getDatabaseImp() const
    {
        throw nabu::FatalException(mDatabase.getLiteral(), "getDatabaseImp() called on a non-concrete Label instance");
    }

    virtual LabelImp& getImp()
    {
        throw nabu::FatalException(mDatabase.getLiteral(), "getImp() called on a non-concrete Label instance");
    }
    virtual const LabelImp& getImp() const
    {
        throw nabu::FatalException(mDatabase.getLiteral(), "getImp() called on a non-concrete Label instance");
    }

protected:
    Database& mDatabase;
    const std::string mLabelName;
    const LabelType mLabelType;
    const AccessType mMode;
    const muuid::uuid mHandle;
};


typedef std::shared_ptr<Label> LabelPtr;

}
