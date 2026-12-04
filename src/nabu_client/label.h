//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//

#pragma once

#include <memory>

#include <nabu/label.h>
#include <nabu/io_op.h>
#include <nabu/column_name.h>

#include <mcor/url.h>


namespace nabu {

class Database;

namespace client {

class Access;
class IOOperation;

/** class Label : the remote proxy implementation of nabu::Label. One class
 *  serves both branches and tags, addressing the far end's "/branch/" or
 *  "/tag/" URI according to getType(), exactly as the two now-merged
 *  nabu_client classes (Branch, Tag) did.
 */
class Label : public nabu::Label
{
public:

    Label(nabu::Database& database,
          const std::string& labelName,
          LabelType type,
          const Version& version = Version());
    virtual ~Label();

    cor::BigNumberRange extents(const ColumnName& column, ExtentsType extentsType) override;

    // append newData to column, ignoring data that is already present (has
    // identical or later time)
    // Returns number of items appended.
    size_t append(const ColumnName& column, const RecordVector& newData) override;

    void moveHead(const Version& newHeadVersion) override;
    void deleteColumn(const ColumnName& column, int timeout = 0) override;

    void setColumns(const ColumnTable& columns) override;
    void persist() override;
    void getColumns(ColumnTable& columns) override;

    MetaDataTable getHead() override;

    // iterates head, tags, and child branches to return the total node
    // count
    size_t totalSize() override;

protected:
    // the "/branch/" or "/tag/" URI path segment, per getType()
    std::string urlSegment() const;
};

typedef std::shared_ptr<Label> LabelPtr;

}

}
