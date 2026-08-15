//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//

#ifndef PKG_NABU_ACCESS_IMP_INCLUDED
#define PKG_NABU_ACCESS_IMP_INCLUDED


#include <map>
#include <memory>
#include <set>
#include <string>
#include <vector>

#include <mcor/mcondition.h>
#include <mcor/timerange.h>


#include <nabu/access.h>
#include <nabu/metadata_table.h>

#include "column.h"

namespace nabu
{

class AccessTable;
class BranchImp;
class TagImp;
class DatabaseImp;
class IOOperationImp;



/** class AccessImp : contains the information about an ongoing or requested access
 *  of the database, from a data (not security) point of view.
 *
 *  The state of the access (whether it is granted access or not) is the
 *  responsibility of the AccessTable for the Branch that the Access is
 *  addressing. That state is tracked in the entries of the AccessTable
 *  (AccessState), not in this object.
 *
 */
class AccessImp : public Access {
public:
    virtual ~AccessImp();

    bool IsRead() const { return mType == eRead; }
    bool IsWrite() const { return mType == eWrite; }
    bool Valid() const { return mType != eInvalid; }

    muuid::uuid GetHandle() const { return mHandle; }
    const cor::TimeRange& GetTimeRange() const { return mTimeRange; }

    void AddOperation(IOOperationImp* iop);
    void RemoveOperation(IOOperationImp* iop);

    std::string Print() const;

    std::shared_ptr<BranchImp> GetBranchImp() { return mBranchImp; }
    std::shared_ptr<TagImp> GetTagImp() { return mTagImp; }

    const WrittenColumnsMap& GetWrittenColumns(cor::TimeRange& extents) const;

    // ---- Access methods
    std::shared_ptr<IOOperation> CreateIOOperation(const cor::TimeRange& timeRange,
                                                   IterationDirection direction);
    bool Open(int waitSeconds = -1);
    void Close();
    SelectResult Select(const std::set<MetaKey>& selectColumns,
                        WrittenColumnsMap& writtenColumnsMap,
                        int waitSeconds = -1);
    bool AbortSelect();
    void GetColumns(const MetaKey& column, std::vector<MetaKey>& columns);
    bool HasColumn(const MetaKey& column);
    void Extents(const std::set<MetaKey>& selectColumns, WrittenColumnsMap& writtenColumnsMap);
    void Tick();

    void DisableGarbageCollection();
    void EnableGarbageCollection();

    MetaDataTable GetHead() const;

    bool HasColumn(const MetaKey& column) const;
    DatabaseImp& GetDatabase() const;

    virtual AccessImp& getImp() { return *this;}
    virtual const AccessImp& getImp() const {return *this;}
    ColumnPtr getColumn(const MetaKey& columnName);
    ColumnPtr openColumn(const MetaKey& columnName);

    // this needs to be defined for template in proc/nabu_server/resource_cache.h
    void GetChildKeys(std::set<std::string>& keys);

protected:
    friend class AccessTable;
    friend class DatabaseImp;

    AccessImp(std::shared_ptr<BranchImp> branchImp,
              const muuid::uuid& handle,
              AccessType type,
              const cor::TimeRange& timeRange);

    // form for internal database use
    // XXX this is motivated for column deletion, specifically  to avoid taking
    // out new smart pointers for columns while handling the deletion of a column
    // itself; this causes a feedback which results in infinite recursion.
    // Using an Access like this is useful for engage the deletion of data through
    // the normal code paths, but it otherwise is not a user Access. --MPH July 2026
    AccessImp(std::shared_ptr<BranchImp> branchImp,
              const muuid::uuid& handle);

    AccessImp(std::shared_ptr<TagImp> tag,
              const muuid::uuid& handle,
              const cor::TimeRange& timeRange);

    std::shared_ptr<BranchImp> mBranchImp;
    // internal access, which:
    //    does not participate in AccessTable R/W scheme
    //    is of infinite TimeRange
    //    does not hold copies of Column lifetime objects
    bool mIsInternal;

    // column names and lifetime objects
    ColumnTable mColumnTable;

    // the IOOperations that are using this access
    typedef std::map<muuid::uuid, IOOperationImp* > IOOperationMap;
    IOOperationMap mIOOperations;

    WrittenColumnsMap mWrittenColumnsMap;
    cor::TimeRange mWrittenTimeRange;

    std::shared_ptr<TagImp> mTagImp;
};

typedef std::shared_ptr<AccessImp> AccessImpPtr;


/*bool operator >(const AccessImp& a1, const AccessImp& a2);
bool operator <(const AccessImp& a1, const AccessImp& a2);
bool operator ==(const AccessImp& a1, const AccessImp& a2);
bool operator !=(const AccessImp& a1, const AccessImp& a2);*/

std::ostream& operator<<(std::ostream& os, const AccessImp& a);


}

#endif
