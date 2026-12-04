//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//

#pragma once


#include <map>
#include <memory>
#include <set>
#include <string>
#include <vector>

#include <mcor/big_number_range.h>
#include <mcor/mcondition.h>
#include <mcor/timerange.h>


#include <nabu/access.h>
#include <nabu/metadata_table.h>

#include "column.h"

namespace nabu
{

class AccessTable;
class LabelImp;
class DatabaseImp;
class IOOperationImp;



/** class AccessImp : contains the information about an ongoing or requested access
 *  of the database, from a data (not security) point of view.
 *
 *  The state of the access (whether it is granted access or not) is the
 *  responsibility of the AccessTable for the Label that the Access is
 *  addressing. That state is tracked in the entries of the AccessTable
 *  (AccessState), not in this object.
 *
 */
class AccessImp : public Access {
public:
    virtual ~AccessImp();

    bool isRead() const { return mType == eRead; }
    bool isWrite() const { return mType == eWrite; }
    bool valid() const { return mType != eInvalid; }

    muuid::uuid getHandle() const { return mHandle; }
    const cor::BigNumberRange& getTimeRange() const { return mTimeRange; }

    void addOperation(IOOperationImp* iop);
    void removeOperation(IOOperationImp* iop);

    std::string print() const;

    std::shared_ptr<LabelImp> getLabelImp() { return mLabelImp; }

    const WrittenColumnsMap& getWrittenColumns(cor::TimeRange& extents) const;

    // ---- Access methods
    std::shared_ptr<IOOperation> createIOOperation(const cor::BigNumberRange& timeRange,
                                                   IterationDirection direction);
    bool open(int waitSeconds = -1) override;
    void close();
    SelectResult select(const std::set<ColumnName>& selectColumns,
                        WrittenColumnsMap& writtenColumnsMap,
                        int waitSeconds = -1);
    bool abortSelect();
    void getColumns(const ColumnName& column, std::vector<ColumnName>& columns);
    bool hasColumn(const ColumnName& column);
    void extents(const std::set<ColumnName>& selectColumns, WrittenColumnsMap& writtenColumnsMap) override;
    void tick();

    void disableGarbageCollection();
    void enableGarbageCollection();

    MetaDataTable getHead() const;

    bool hasColumn(const ColumnName& column) const;
    DatabaseImp& getDatabase() const;

    virtual AccessImp& getImp() { return *this;}
    virtual const AccessImp& getImp() const {return *this;}
    ColumnPtr getColumn(const ColumnName& columnName);
    ColumnPtr openColumn(const ColumnName& columnName, const AddressResolver* templateResolver = nullptr);

    // this needs to be defined for template in proc/nabu_server/resource_cache.h
    void getChildKeys(std::set<std::string>& keys);

protected:
    friend class AccessTable;
    friend class DatabaseImp;

    // 'type' is only meaningful for a branch-kind label; throws if label is
    // a tag and type is not eRead
    AccessImp(std::shared_ptr<LabelImp> labelImp,
              const muuid::uuid& handle,
              AccessType type,
              const cor::BigNumberRange& timeRange);

    // form for internal database use (branch-only); infinite TimeRange
    // XXX this is motivated for column deletion, specifically  to avoid taking
    // out new smart pointers for columns while handling the deletion of a column
    // itself; this causes a feedback which results in infinite recursion.
    // Using an Access like this is useful for engage the deletion of data through
    // the normal code paths, but it otherwise is not a user Access. --MPH July 2026
    AccessImp(std::shared_ptr<LabelImp> labelImp,
              const muuid::uuid& handle);

    std::shared_ptr<LabelImp> mLabelImp;
    // internal access, which:
    //    does not participate in AccessTable R/W scheme
    //    is of infinite TimeRange
    //    does not hold copies of Column lifetime objects
    bool mIsInternal;

    // true once this Access holds mLabelImp's existence read-lock
    // (regular, non-internal Accesses only -- see the constructors)
    bool mHoldsExistenceLock = false;

    // column names and lifetime objects
    ColumnTable mColumnTable;

    // the IOOperations that are using this access
    typedef std::map<muuid::uuid, IOOperationImp* > IOOperationMap;
    IOOperationMap mIOOperations;

    WrittenColumnsMap mWrittenColumnsMap;
    cor::TimeRange mWrittenTimeRange;
};

typedef std::shared_ptr<AccessImp> AccessImpPtr;


/*bool operator >(const AccessImp& a1, const AccessImp& a2);
bool operator <(const AccessImp& a1, const AccessImp& a2);
bool operator ==(const AccessImp& a1, const AccessImp& a2);
bool operator !=(const AccessImp& a1, const AccessImp& a2);*/

std::ostream& operator<<(std::ostream& os, const AccessImp& a);


}
