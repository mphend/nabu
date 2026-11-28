//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//

#pragma once

#include <memory>
#include <vector>

#include <mcor/big_number_range.h>
#include <mcor/timerange.h>

#include "access.h"
#include "label.h"
#include "interface_types.h"
#include "column_name.h"
#include "record.h"


namespace nabu
{

class AddressResolver;
class IOOperationImp;

/** class IOOperation : an IO operation on the data
 *
 */

class IOOperation
{
public:
    IOOperation(const cor::BigNumberRange& timeRange,
                IterationDirection direction,
                const muuid::uuid& handle);
    virtual ~IOOperation();

    cor::BigNumberRange getTimeRange() const;
    muuid::uuid getHandle() const;

    // This smart pointer guarantees that the Access upon which this operation
    // is opened lives at least as long as it does. This object is not used
    // except for this purpose. Actions on the access are done on the child
    // class (AccessImp or client::Access) as appropriate.
    void setAccessLifetime(AccessPtr accessLifetimePtr)
    {
        mAccessLifetime = accessLifetimePtr;
    }

    // ---- Read operations

    // Read up to count records into records up to and including 'until'
    // If count is zero, then all valid records up to and including 'until'
    // will be returned.
    // For Region columns, count and until are ignored, and all regions in
    // the IO time range are returned.
    virtual void read(const ColumnName& column,
              RecordVector& records,
              size_t count = 0,
              BigNumber until = BigNumber::maxPositive()) = 0;
    bool read(const ColumnName& column,
                      Record& record,
                      BigNumber until = BigNumber::maxPositive());

    // read all records from column that intersect any time range in 'which'
    //void Read(const ColumnName& column, const SearchResultVector& which, RecordVector& records);

    // parallel reads
    static void read(nabu::AccessPtr access,
                     IterationDirection direction,
                     const std::vector<ColumnName>& columns,
                     std::vector<RecordVector>& records,
                     const cor::BigNumberRange& tr);
    // read up to count records in parallel
    static void read(nabu::AccessPtr access,
                     IterationDirection direction,
                     RecordMap& records,
                     const cor::BigNumberRange& tr);
    static void read(nabu::AccessPtr access,
                     IterationDirection direction,
                     const WrittenColumnsMap& wcm,
                     RecordMap& records);


    // skip over records, to resume at whence, the next record that will be read
    // returns true if there is data available, false if at end
    virtual bool readSeek(const ColumnName& column,
                          const BigNumber& whence) = 0;

    // ---- write operations

    // data write. If 'column' does not already exist, templateResolver (if
    // given) becomes its own AddressResolver, rather than the database's
    // default
    virtual void write(const ColumnName& column, const RecordVector& records,
                       const AddressResolver* templateResolver = nullptr) = 0;
    void write(const ColumnName& column, const Record& record);

    virtual void commit() = 0;
    virtual void abort() = 0;

    // parallel operations
    // write records
    void write(const std::vector<ColumnName>& columns, const std::vector<RecordVector>& records);
    // creates an IOOperationPtr per record extent, so to not erase any data in any column
    static void write(nabu::AccessPtr access,
                      IterationDirection direction,
                      const std::vector<ColumnName>& columns,
                      const std::vector<RecordVector>& records);
    void write(const std::map<ColumnName, RecordVector>& recordMap);
    // parallel write and commit of records, but with timerange of each entry
    // in records described in rangeMap
    static void write(nabu::AccessPtr access,
                      IterationDirection direction,
                      const RecordMap& records,
                      const RangeMap& rangeMap);

    // creates an IO Operation per record, as needed for Region columns
    void writeRegions(const std::map<ColumnName, RecordVector>& recordMap);

    // this needs to be defined for template in proc/nabu_server/resource_cache.h
    void getChildKeys([[maybe_unused]] std::set<std::string>& keys) {}


    virtual IOOperationImp& getImp()
    {
        throw nabu::FatalException(cor::Url(), "getImp() called on a non-concrete IOOperation instance");
    }

    virtual const IOOperationImp& getImp() const
    {
        throw nabu::FatalException(cor::Url(), "getImp() called on a non-concrete IOOperation instance");
    }


protected:
    const cor::BigNumberRange mTimeRange;
    IterationDirection mDirection;
    muuid::uuid mHandle;
    AccessPtr mAccessLifetime;

    // semantic sugar
    bool isForward() const { return mDirection == eIterateForwards; }
    bool isBackward() const { return !isForward(); }

    IterationDirection OppositeIteration() const
    { return mDirection == eIterateForwards ? eIterateBackwards : eIterateForwards; }

};

typedef std::shared_ptr<IOOperation> IOOperationPtr;

}

