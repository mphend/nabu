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

#include <mcor/mthread.h>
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
    // opens labelName on the far end in 'mode' (see nabu::Label); returns
    // null if there is no such label or 'timeout' expired
    static nabu::LabelPtr open(nabu::Database& database,
                               const std::string& labelName,
                               AccessType mode,
                               int timeout);

    // closes the far end's open
    virtual ~Label();

    cor::BigNumberRange extents(const ColumnName& column, ExtentsType extentsType) override;

    // append newData to column, ignoring data that is already present (has
    // identical or later time)
    // Returns number of items appended.
    size_t append(const ColumnName& column, const RecordVector& newData) override;

    void moveHead(const Version& newHeadVersion) override;
    void deleteColumn(const ColumnName& column) override;

    void persist() override;
    void getColumns(ColumnMap& columns) override;

    MetaDataTable getHead() override;

    // iterates head, tags, and child branches to return the total node
    // count
    size_t totalSize() override;

    // the head version as of when this was opened (or last moved by it)
    Version getVersion() const override { return mVersion; }

    void remove() override;
    nabu::AccessPtr createAccess(const cor::BigNumberRange& timeRange, AccessType type) override;
    void tick() override;
    void getChildKeys(std::set<std::string>& keys) override {}

protected:
    Label(nabu::Database& database,
          const std::string& labelName,
          LabelType type,
          AccessType mode,
          const muuid::uuid& handle,
          const Version& version);

    Version mVersion;
    cor::Thread* mTickThread;

    // the "/branch/" or "/tag/" URI path segment, per getType()
    std::string urlSegment() const;
    // this open's own URI, under the far end's "/label/" handles
    cor::Url labelUrl() const;
};

typedef std::shared_ptr<Label> LabelPtr;

}

}
