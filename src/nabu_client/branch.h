//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//

#ifndef GICM_NABU_CLIENT_BRANCH_H
#define GICM_NABU_CLIENT_BRANCH_H

#include <memory>

#include <nabu/branch.h>
#include <nabu/interface_types.h>
#include <nabu/io_op.h>
#include <nabu/metakey.h>

#include <mcor/profiler.h>
#include <mcor/mtimer.h>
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

    cor::TimeRange Extents(const MetaKey& column, ExtentsType extentsType);

    // append newData to column, ignoring data that is already present (has
    // identical or later time)
    // Returns number of items appended.
    size_t Append(const MetaKey& column, const RecordVector& newData);

    void MoveHead(const Version& newHeadVersion);
    void setColumns(const ColumnTable& columns) override;
    void Persist();

    void getColumns(std::set<MetaKey>& columns) const override;
    // remove the given column from the branch
    void DeleteColumn(const MetaKey& column);

    // iterates head, tags, and child branches to return the total node
    // count
    size_t TotalSize();

protected:
};

typedef std::shared_ptr<Branch> BranchPtr;

}

}

#endif
