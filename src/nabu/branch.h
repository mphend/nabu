//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//

#ifndef __PKG_NABU_BRANCH__
#define __PKG_NABU_BRANCH__

#include <string>

#include <mcor/timerange.h>

#include "access.h"
#include "database.h"
#include "exception.h"
#include "interface_types.h"
#include "metakey.h"
#include "record.h"
#include "table_address.h"
#include "tag.h"
#include "version.h"


namespace nabu
{

class BranchImp;
class DatabaseImp;

/** class Branch
 *
 */

class Branch
{
public:
    Branch(Database& database, const std::string& branchName);
    virtual ~Branch();

    std::string GetLiteral() const { return mBranchName; }

    enum ExtentsType { eReadable, eWriteable};
    virtual cor::TimeRange Extents(const MetaKey& column, ExtentsType extentsType) = 0;

    // append newData to column, ignoring data that is already present (has
    // identical or later time)
    // Returns number of items appended.
    virtual size_t Append(const MetaKey& column, const RecordVector& newData) = 0;

    virtual void MoveHead(const Version& newHeadVersion) = 0;
    virtual void setColumns(const ColumnTable& columns) = 0;
    virtual void Persist() = 0;

    // return the columns
    virtual void getColumns(std::set<MetaKey>& columns) const = 0;
    virtual bool hasColumn(const MetaKey& column) const;
    // remove the given column from the branch
    virtual void DeleteColumn(const MetaKey& column) = 0;

    // iterates head, tags, and child branches to return the total node
    // count
    virtual size_t TotalSize() = 0;

    Database& GetDatabase() { return mDatabase; }
    const Database& GetDatabase() const { return mDatabase; }

    // Returns the database implementation
    // this should only be invoked on BranchImp objects, which override this
    virtual DatabaseImp& GetDatabaseImp()
    {
        throw nabu::FatalException(mDatabase.GetLiteral(), "GetDatabaseImp() called on a non-concrete Branch instance");
    }
    // Returns the database implementation
    // this should only be invoked on BranchImp objects, which override this
    virtual const DatabaseImp& GetDatabaseImp() const
    {
        throw nabu::FatalException(mDatabase.GetLiteral(), "GetDatabaseImp() called on a non-concrete Branch instance");
    }

    virtual BranchImp& GetImp()
    {
        throw nabu::FatalException(mDatabase.GetLiteral(), "GetImp() called on a non-concrete Branch instance");
    }

    virtual const BranchImp& GetImp() const
    {
        throw nabu::FatalException(mDatabase.GetLiteral(), "GetImp() called on a non-concrete Branch instance");
    }

protected:
    const std::string mBranchName;
    Database& mDatabase;
};


typedef std::shared_ptr<Branch> BranchPtr;

}

#endif
