//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//

#ifndef GICM_NABU_CLIENT_ACCESS_H
#define GICM_NABU_CLIENT_ACCESS_H

#include <memory>

#include <nabu/access.h>
#include <nabu/data_file.h>
#include <nabu/interface_types.h>
#include <nabu/metakey.h>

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
           const cor::TimeRange& timeRange);
    Access(std::shared_ptr<Tag> tag,
           const muuid::uuid& handle,
           const cor::TimeRange& timeRange);
    virtual ~Access();

    std::shared_ptr<nabu::IOOperation> CreateIOOperation(const cor::TimeRange& timeRange,
                                                         IterationDirection direction);

    bool Open(int secWait);

    // negative timeout value means wait forever
    SelectResult Select(const std::set<nabu::MetaKey>& columns,
                        nabu::WrittenColumnsMap& wcm,
                        int waitSeconds = -1);
    bool AbortSelect();
    void GetColumns(const MetaKey& column, std::vector<MetaKey>& columns);
    bool HasColumn(const MetaKey& column);
    void Extents(const std::set<MetaKey>& selectColumns, WrittenColumnsMap& wcm);

    void Tick();

    void DisableGarbageCollection();
    void EnableGarbageCollection();

    // this needs to be defined for template in proc/nabu_server/resource_cache.h
    void GetChildKeys(std::set<std::string>& keys) {}

    const muuid::uuid& GetHandle() const;
    const cor::TimeRange& TimeRange() const { return mTimeRange; }

    void ToJson(Json::Value& v) const;

    std::shared_ptr<Branch> GetBranch() { return mBranch; }

    void Borrow();

protected:

    bool mBorrowed;
    cor::Thread* mTickThread;

    // deletes the proxy on the far end
    void Close();

    // XXX make default and copy constructors hidden
    //IOPImp();
    //IOPImp(const IOPImp& other);
    //void operator=(const IOPImp& other);
};

typedef std::shared_ptr<Access> AccessPtr;

}

}

#endif
