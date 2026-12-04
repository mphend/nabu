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
#include <mcor/timerange.h>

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

/** class Label : a named, versioned entry point into the metadata tree.
 *
 *  Branches and tags used to be separate class hierarchies (Branch/Tag,
 *  BranchImp/TagImp); they are merged into one here because they share
 *  nearly all of their state and lifetime handling. What differs is only
 *  which mutating operations are legal: a branch's head can move (via
 *  append, moveHead, deleteColumn); a tag's cannot. getType() identifies
 *  which policy applies; the branch-only methods below throw if called on
 *  a label whose type is eTag.
 */
class Label
{
public:
    Label(Database& database,
          const std::string& labelName,
          LabelType type,
          const Version& version = Version());
    virtual ~Label();

    const std::string& getLiteral() const { return mLabelName; }
    LabelType getType() const { return mLabelType; }
    bool isBranch() const { return mLabelType == eBranch; }
    bool isTag() const { return mLabelType == eTag; }

    enum ExtentsType { eReadable, eWriteable };

    // ---- branch-only; throw if this label's type is eTag

    virtual cor::BigNumberRange extents(const ColumnName& column, ExtentsType extentsType) = 0;
    // append newData to column, ignoring data that is already present (has
    // identical or later time). Returns number of items appended.
    virtual size_t append(const ColumnName& column, const RecordVector& newData) = 0;
    virtual void moveHead(const Version& newHeadVersion) = 0;
    // remove the given column from the label. 'timeout' (see
    // cor::RWLock::writeLock(int)) bounds how long this waits for an
    // already-open Access against this label to close
    virtual void deleteColumn(const ColumnName& column, int timeout = 0) = 0;

    // ---- common to both types

    virtual void setColumns(const ColumnTable& columns) = 0;
    virtual void persist() = 0;
    virtual void getColumns(ColumnTable& columns) = 0;
    bool hasColumn(const ColumnName& column);

    virtual MetaDataTable getHead() = 0;
    Version getVersion() const { return mVersion; }

    // iterates head (and, for a branch, its columns) to return the total
    // node count
    virtual size_t totalSize() = 0;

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
    Version mVersion;
};


typedef std::shared_ptr<Label> LabelPtr;

}
