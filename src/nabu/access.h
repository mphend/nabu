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
#include <vector>

#include <mcor/big_number_range.h>
#include <mcor/mmutex.h>
#include <mcor/timerange.h>
#include <mcor/muuid.h>

#include "exception.h"
#include "interface_types.h"
#include "column_name.h"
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
           const cor::BigNumberRange& timeRange);
    Access(std::shared_ptr<Tag> tag,
           const muuid::uuid& handle,
           const cor::BigNumberRange& timeRange);
    virtual ~Access();

    bool isRead() const;
    bool isWrite() const;
    bool valid() const;

    muuid::uuid getHandle() const;
    const cor::BigNumberRange& getTimeRange() const { return mTimeRange; }

    // waits up to waitSeconds seconds for access to be ready, and returns
    // true if it is ready or false if it timed out; if waitSeconds is negative,
    // waits indefinitely
    virtual bool open(int waitSeconds = -1) = 0;
    // convenience method to loop forever on Open while printing a string
    // every few seconds
    void open(const char* format, ... );
    // returns if the access is open
    bool isOpen() const;
    virtual void close() = 0;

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
    SelectResult select(WrittenColumnsMap& writtenColumnsMap, int waitSeconds = -1);
    virtual SelectResult select(const std::set<ColumnName>& selectColumns,
                        WrittenColumnsMap& writtenColumnsMap,
                        int waitSeconds = -1) = 0;
    // abort any Select that the access might be doing; returns true if a
    // Select was actually aborted, false otherwise
    virtual bool abortSelect() = 0;

    // return the columns under 'column'
    virtual void getColumns(const ColumnName& column, std::vector<ColumnName>& columns) = 0;
    virtual bool hasColumn(const ColumnName& column) = 0;

    // returns the extents of data available in the columns indicated; if selectColumns
    // is empty, return extents of all columns
    virtual void extents(const std::set<ColumnName>& selectColumns,
                         WrittenColumnsMap& writtenColumnsMap) = 0;
    void extents(const ColumnName& column, cor::BigNumberRange& timeRange);

    // keep access open
    virtual void tick() = 0;

    // disable garbage collection; this is used by database internals only
    virtual void disableGarbageCollection() = 0;
    virtual void enableGarbageCollection() = 0;

    // this needs to be defined for template in proc/nabu_server/resource_cache.h
    virtual void getChildKeys(std::set<std::string>& keys) = 0;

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

    bool isBranch() const { return (bool)mBranch; }
    bool isTag() const { return (bool)mTag; }

    // return name of either branch or tag, as applicable
    std::string getLabelName() const;

    // return version of tag; throws if this is not a tag access
    Version getTagVersion() const;

protected:
    Database& mDatabase;
    // exactly one of the following is non-null
    std::shared_ptr<Branch> mBranch;
    std::shared_ptr<Tag> mTag;

    muuid::uuid mHandle;
    AccessType mType;
    cor::BigNumberRange mTimeRange;

    mutable cor::MMutex mMutex;
    bool mIsOpen;

    friend class AccessPtr;
    virtual std::shared_ptr<IOOperation> createIOOperation(const cor::BigNumberRange& timeRange,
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
    std::shared_ptr<IOOperation> createIOOperation(const cor::BigNumberRange& timeRange,
                                                   IterationDirection direction = eIterateForwards);
};

}

