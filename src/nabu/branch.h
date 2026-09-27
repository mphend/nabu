//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//

#pragma once

#include <string>

#include <mcor/big_number_range.h>
#include <mcor/timerange.h>


#include "database.h"
#include "exception.h"
#include "column_name.h"
#include "record.h"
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

    std::string getLiteral() const { return mBranchName; }

    enum ExtentsType { eReadable, eWriteable};
    virtual cor::BigNumberRange extents(const ColumnName& column, ExtentsType extentsType) = 0;

    // append newData to column, ignoring data that is already present (has
    // identical or later time)
    // Returns number of items appended.
    virtual size_t append(const ColumnName& column, const RecordVector& newData) = 0;

    virtual void moveHead(const Version& newHeadVersion) = 0;
    virtual void setColumns(const ColumnTable& columns) = 0;
    virtual void persist() = 0;

    // return the columns
    virtual void getColumns(std::set<ColumnName>& columns) const = 0;
    virtual bool hasColumn(const ColumnName& column) const;
    // remove the given column from the branch
    virtual void deleteColumn(const ColumnName& column) = 0;

    // iterates head, tags, and child branches to return the total node
    // count
    virtual size_t totalSize() = 0;

    Database& getDatabase() { return mDatabase; }
    const Database& getDatabase() const { return mDatabase; }

    // Returns the database implementation
    // this should only be invoked on BranchImp objects, which override this
    virtual DatabaseImp& getDatabaseImp()
    {
        throw nabu::FatalException(mDatabase.getLiteral(), "getDatabaseImp() called on a non-concrete Branch instance");
    }
    // Returns the database implementation
    // this should only be invoked on BranchImp objects, which override this
    virtual const DatabaseImp& getDatabaseImp() const
    {
        throw nabu::FatalException(mDatabase.getLiteral(), "getDatabaseImp() called on a non-concrete Branch instance");
    }

    virtual BranchImp& getImp()
    {
        throw nabu::FatalException(mDatabase.getLiteral(), "getImp() called on a non-concrete Branch instance");
    }

    virtual const BranchImp& getImp() const
    {
        throw nabu::FatalException(mDatabase.getLiteral(), "getImp() called on a non-concrete Branch instance");
    }

protected:
    const std::string mBranchName;
    Database& mDatabase;
};


typedef std::shared_ptr<Branch> BranchPtr;

}
