//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//

#ifndef __PKG_NABU_ACCESS__
#define __PKG_NABU_ACCESS__


#include <map>
#include <memory>
#include <set>
#include <string>
#include <vector>

#include <mcor/mmutex.h>
#include <mcor/timerange.h>
#include <mcor/muuid.h>

#include "exception.h"
#include "interface_types.h"
#include "metakey.h"
#include "version.h"
#include "wcm.h"


namespace nabu
{

class AccessImp;
class Database;
class IOOperation;
class Branch;
class Tag;


/** class Access : contains the information about an ongoing or requested access
 *  of the database, from a data (not security) point of view.
 *
 *  The state of the access (whether it is granted access or not) is the
 *  responsibility of the AccessTable for the Branch that the Access is
 *  addressing. That state is tracked in the entries of the AccessTable
 *  (AccessState), not in this object.
 *
 */
class Access
{
public:
    //Access();
    Access(std::shared_ptr<Branch> branch,
           const muuid::uuid& handle,
           AccessType type,
           const cor::TimeRange& timeRange);
    Access(std::shared_ptr<Tag> tag,
           const muuid::uuid& handle,
           const cor::TimeRange& timeRange);
    virtual ~Access();

    bool IsRead() const;
    bool IsWrite() const;
    bool Valid() const;

    muuid::uuid GetHandle() const;
    const cor::TimeRange& GetTimeRange() const { return mTimeRange; }

    // waits up to waitSeconds seconds for access to be ready, and returns
    // true if it is ready or false if it timed out; if waitSeconds is negative,
    // waits indefinitely
    virtual bool Open(int waitSeconds = -1) = 0;
    // convenience method to loop forever on Open while printing a string
    // every few seconds
    void Open(const char* format, ... );
    // returns if the access is open
    bool IsOpen() const;
    virtual void Close() = 0;

    // A Read or Write Access can Select after it is Opened on a set of column
    // names. When this occurs successfully, the access will return from Select
    // as soon as a write has occurred inside the time range of the access in
    // any of the selected columns, and the Access will be Active, as though it
    // just returned from a successful Open. It will receive a digest of the
    // time ranges and columns that were written since it entered Select.
    //
    // If Select is unsuccessful, such as when a timeout expires, the Access is
    // no longer Open and operations (including creating an IOOperation) will
    // not succeed. In this state, the Access must continue to call Open/Select
    // until it is successful, or be abandoned.
    SelectResult Select(WrittenColumnsMap& writtenColumnsMap, int waitSeconds = -1);
    virtual SelectResult Select(const std::set<MetaKey>& selectColumns,
                        WrittenColumnsMap& writtenColumnsMap,
                        int waitSeconds = -1) = 0;
    // abort any Select that the access might be doing; returns true if a
    // Select was actually aborted, false otherwise
    virtual bool AbortSelect() = 0;

    // return the columns under 'column'
    virtual void GetColumns(const MetaKey& column, std::vector<MetaKey>& columns) = 0;
    virtual bool HasColumn(const MetaKey& column) = 0;

    // returns the extents of data available in the columns indicated; if selectColumns
    // is empty, return extents of all columns
    virtual void Extents(const std::set<MetaKey>& selectColumns,
                         WrittenColumnsMap& writtenColumnsMap) = 0;
    void Extents(const MetaKey& column, cor::TimeRange& timeRange);

    // keep access open
    virtual void Tick() = 0;

    // disable garbage collection; this is used by database internals only
    virtual void DisableGarbageCollection() = 0;
    virtual void EnableGarbageCollection() = 0;

    // this needs to be defined for template in proc/nabu_server/resource_cache.h
    virtual void GetChildKeys(std::set<std::string>& keys) = 0;

    virtual AccessImp& getImp()
    {
        // this is a programming error
        throw nabu::FatalException(cor::Url(), "AccessImp::getImp() called on a non-concrete instance");
    }

    virtual const AccessImp& getImp() const
    {
        // this is a programming error
        throw nabu::FatalException(cor::Url(), "AccessImp::getImp() called on a non-concrete instance");
    }

    bool IsBranch() const { return (bool)mBranch; }
    bool IsTag() const { return (bool)mTag; }

    // return name of either branch or tag, as applicable
    std::string GetLabelName() const;

    // return version of tag; throws if this is not a tag access
    Version GetTagVersion() const;

protected:
    Database& mDatabase;
    // exactly one of the following is non-null
    std::shared_ptr<Branch> mBranch;
    std::shared_ptr<Tag> mTag;

    muuid::uuid mHandle;
    AccessType mType;
    cor::TimeRange mTimeRange;

    mutable cor::MMutex mMutex;
    bool mIsOpen;

    friend class AccessPtr;
    virtual std::shared_ptr<IOOperation> CreateIOOperation(const cor::TimeRange& timeRange,
                                                           IterationDirection direction = eIterateForwards) = 0;

};

//typedef std::shared_ptr<Access> AccessPtr;

class AccessPtr : public std::shared_ptr<Access>
{
public:
    AccessPtr() {}
    AccessPtr(Access* ptr) : std::shared_ptr<Access>(ptr) {}
    AccessPtr(const std::shared_ptr<Access>& other) : std::shared_ptr<Access>(other) {}

    std::shared_ptr<Access>& operator=(const std::shared_ptr<Access>& other) {
        return std::shared_ptr<Access>::operator=(other);
    }
    std::shared_ptr<IOOperation> CreateIOOperation(const cor::TimeRange& timeRange,
                                                   IterationDirection direction = eIterateForwards);
};

}

#endif
