//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//

#pragma once

#include <memory>

#include <nabu/branch.h>
#include <nabu/io_op.h>
#include <nabu/metakey.h>

#include <mcor/url.h>


namespace nabu {

class Database;

namespace client {

class Access;
class IOOperation;

/** class Branch :
 */
class Branch : public nabu::Branch
{
public:

    Branch(nabu::Database& database,
           const std::string& branchName);
    virtual ~Branch();

    cor::BigNumberRange extents(const MetaKey& column, ExtentsType extentsType);

    // append newData to column, ignoring data that is already present (has
    // identical or later time)
    // Returns number of items appended.
    size_t append(const MetaKey& column, const RecordVector& newData);

    void moveHead(const Version& newHeadVersion);
    void setColumns(const ColumnTable& columns) override;
    void persist();

    void getColumns(std::set<MetaKey>& columns) const override;
    // remove the given column from the branch
    void deleteColumn(const MetaKey& column);

    // iterates head, tags, and child branches to return the total node
    // count
    size_t totalSize();

protected:
};

typedef std::shared_ptr<Branch> BranchPtr;

}

}
