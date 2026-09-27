//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//

#pragma once

#include <memory>

#include <nabu/access.h>
#include <nabu/data_file.h>
#include <nabu/interface_types.h>
#include <nabu/column_name.h>

#include <mcor/profiler.h>
#include <mcor/mthread.h>


namespace nabu {

class Branch;
class Tag;

namespace client {


class IOOperation;

/** class Access :
 */
class Access : public nabu::Access
{
public:

    Access(std::shared_ptr<Branch> branch,
           const muuid::uuid& handle,
           nabu::AccessType type,
           const cor::BigNumberRange& timeRange);
    Access(std::shared_ptr<Tag> tag,
           const muuid::uuid& handle,
           const cor::BigNumberRange& timeRange);
    virtual ~Access();

    std::shared_ptr<nabu::IOOperation> createIOOperation(const cor::BigNumberRange& timeRange,
                                                         IterationDirection direction);

    bool open(int secWait) override;

    // negative timeout value means wait forever
    SelectResult select(const std::set<nabu::ColumnName>& columns,
                        nabu::WrittenColumnsMap& wcm,
                        int waitSeconds = -1);
    bool abortSelect();
    void getColumns(const ColumnName& column, std::vector<ColumnName>& columns);
    bool hasColumn(const ColumnName& column);
    void extents(const std::set<ColumnName>& selectColumns, WrittenColumnsMap& wcm) override;

    void tick();

    void disableGarbageCollection();
    void enableGarbageCollection();

    // this needs to be defined for template in proc/nabu_server/resource_cache.h
    void getChildKeys(std::set<std::string>& keys) {}

    const muuid::uuid& getHandle() const;
    const cor::BigNumberRange& getTimeRange() const { return mTimeRange; }

    void toJson(Json::Value& v) const;

    std::shared_ptr<Branch> getBranch() { return mBranch; }

    void borrow();

protected:

    bool mBorrowed;
    cor::Thread* mTickThread;

    // deletes the proxy on the far end
    void close();

};

typedef std::shared_ptr<Access> AccessPtr;

}

}

