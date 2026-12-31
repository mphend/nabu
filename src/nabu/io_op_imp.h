//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//

#pragma once

#include <memory>
#include <vector>

#include <mcor/mmutex.h>
#include <mcor/timerange.h>

#include "access_imp.h"
#include "label_state.h"
#include "data_file.h"
#include "io_op.h"
#include "column_name.h"
#include "metadata_table.h"

#include <mcor/muuid.h>

namespace nabu
{


class LabelState;

/** class IOOperationImp : an IO operation on the data
 *
 */

class IOOperationImp : public nabu::IOOperation
{
public:
    IOOperationImp(DatabaseImp& database,
                   const cor::TimeRange& timeRange,
                   IterationDirection direction,
                   const muuid::uuid& handle,
                   AccessImp* accessImp);

    virtual ~IOOperationImp();

    LabelStatePtr getLabelState() const { return mAccessImp->getLabelState(); }

    // ---- Read operations

    // returns whether the given column exists on the Branch
    bool hasColumn(const ColumnName& column);

    // Read up to count records into records up to and including 'until'
    // If count is zero, then all valid records up to and including 'until'
    // will be returned.
    // For Region columns, count and until are ignored, and all regions in
    // the IO time range are returned.
    void read(const ColumnName& column,
              RecordVector& records,
              size_t count = 0,
              BigNumber until = BigNumber::maxPositive());

    // skip over records, to resume at whence, the next record that will be read
    // returns true if there is data available, false if at end
    bool readSeek(const ColumnName& column,
                  const BigNumber& whence);

    //void Search(const ColumnName& column, const std::string& predicate, SearchResultVector& results);

    // ---- Write operations

    // data write. If 'column' does not already exist, templateResolver (if
    // given) becomes its own AddressResolver, rather than the database's
    // default
    void write(const ColumnName& column, const RecordVector& records,
              const AddressResolver* templateResolver = nullptr);

    // imp use only
    void writeColumn(const ColumnName& columnName, const AddressResolver& resolver, const RecordVector& records);

    void commit();
    void abort();

    // return the map of all columns, and the time range within, written
    // returns the time extents of the map
    void getWrittenColumns(WrittenColumnsMap& writtenColumnsMap, cor::TimeRange& extents);

    // this needs to be defined for template in proc/nabu_server/resource_cache.h
    void getChildKeys([[maybe_unused]] std::set<std::string>& keys) {}

    virtual IOOperationImp& getImp()
    {
        return *this;
    }

    virtual const IOOperationImp& getImp() const
    {
        return *this;
    }

    std::string print() const;

protected:
    DatabaseImp& mDataBase;

    AccessImp* mAccessImp;

    // the calendar-time equivalent of the (BigNumber-typed) mTimeRange
    // inherited from IOOperation; the on-disk file addressing scheme
    // (TimePath/UtcTimeScheme) is still calendar-time based, so all
    // internal Time-domain logic uses this instead of mTimeRange directly.
    const cor::TimeRange mCalendarRange;

    // The time-based access table
    AccessTable* mAccessTable;

    // data for read state of each column
    struct ReadImp
    {
        ReadImp();
        ~ReadImp();

        mutable cor::MMutex mMutex;

        // this column's own AddressResolver, looked up once per
        // IOOperation (see resolveColumn()) and kept here, since it can't
        // change while the label is open
        AddressResolver mAddressResolver;

        ChunkRow mReadTimePath; // for Read iteration
        bool mReadPathValid;

        RecordVector mReadBuffer;
        cor::Time mLastTimeRead;
        size_t mReadIndex;

        size_t dataRemaining() const { return mReadBuffer.size() - mReadIndex; }
        void read(Record& r)
        {
            r = mReadBuffer[mReadIndex++];
        }

        Record* mLastRegion;
    };

    // this must be held to access mReadImpMap
    mutable cor::MMutex mReadImpMutex;
    typedef std::map<ColumnName, ReadImp> ReadImpMap;
    ReadImpMap mReadImpMap;

    // data for write state of each column
    struct WriteImp
    {
        WriteImp();
        ~WriteImp();

        mutable cor::MMutex mMutex;

        // see ReadImp::mAddressResolver
        AddressResolver mAddressResolver;

        cor::Time mLastTime;

        // the files that were altered
        std::map<ChunkRow, Garbage::Entry> mNewFiles;
        // the files that were affected
        std::map<ChunkRow, Garbage::Entry> mOldFiles;

        // leaves locked (via LabelState::lockLeaf()) for this write so far,
        // released in commitColumn()/abort() -- see the rationale comment
        // above LabelState::lockLeaf() in label_state.cpp
        std::set<ChunkRow> mLockedLeaves;

        // the timerange of all records written
        cor::TimeRange mWrittenRange;

        RecordVector mWriteBuffer;
        // the data written by this operation that is in a shared file at the beginning
        RecordVector mLeadingEdge;
        // the data written by this operation that is in a shared file at the end
        RecordVector mTrailingEdge;

        // this keeps track of the end of the last region written; it is the
        // 'wet edge' of region rendering, and must be written only when the
        // next region is started. If it is eInvalid, there is no open region
        cor::Time mLastRegionEnd;

        // update write extents for given incoming record
        void updateWriteExtents(const Record& r);
    };

    // this must be held to access mWriteImpMap and before locking a node
    // of its contents; it must be Unlocked immediately
    // after acquiring the node lock
    mutable cor::MMutex mWriteImpMutex;
    typedef std::map<ColumnName, WriteImp> WriteImpMap;
    WriteImpMap mWriteImpMap;

    // records the files this operation writes and replaces; write
    // operations only
    GarbageIntentPtr mIntent;

    // this is used for Select, to keep track of what has been written;
    // it is not used for data or metadata version tracking
    WrittenColumnsMap mSelectMap;
    cor::TimeRange mSelectTimeRange;

    // ---- Read implementation functions

    // finds columnName's resolver; false if there is no such column
    bool resolveColumn(const ColumnName& columnName, AddressResolver& resolver);

    void readImpl(const MetaDataTable& root,
              const ColumnName& columnName, const AddressResolver& resolver,
              RecordVector& records,
              size_t count,
              cor::Time until);

    // Reads next file from disk into mReadBuffer
    // returns true if successful, false if end of data was reached
    bool fetchFromFile(const MetaDataTable& root,
                       const ColumnName& columnName, const AddressResolver& resolver, ReadImp* imp);

    // Reads all records in file described by column and timepath
    void fetchAllInFile(const MetaDataTable& root,
                   const ColumnName& columnName, const AddressResolver& resolver,
                   const ChunkRow& timePath,
                   RecordVector& records);

    // Reads the final previous record before or at a given time in a column,
    // respective of the direction of iteration for the IOOperation;
    // returns true if any such record exists, false otherwise
    enum Inclusivity { eInclusive, eExclusive };
    bool fetchLastRecord(const MetaDataTable& root,
                        const ColumnName& columnName, const AddressResolver& resolver,
                        const cor::Time& mark,
                        nabu::Record& record,
                        Inclusivity inclusivity);

    // Read from journal into mReadBuffer
    // returns true if successful, false if no records were found
    bool fetchFromJournal(const ColumnName& columnName, const AddressResolver& resolver, ReadImp* imp);

    // ---- Write implementation functions

    void writeImpl(const ColumnName& columnName, const AddressResolver& resolver, const RecordVector& records);

    void commitColumn(const ColumnName& columnName, const AddressResolver& resolver);

    // releases every leaf lock accumulated in imp.mLockedLeaves (by
    // flushToFile()/writeAllToFile()) for columnName, and clears the set.
    // Called once commitColumn() no longer needs them (commit succeeded or
    // threw) or on abort().
    void unlockLeaves(const ColumnName& columnName, WriteImp& imp);

    // records 'entry' as the new file for 'key' in imp.mNewFiles, replacing
    // whatever entry previously held that key
    void setNewFile(WriteImp* imp, const ChunkRow& key, const Garbage::Entry& entry);

    // writes 'records' as timePath's new data file
    void writeDataFile(WriteImp* imp, const ColumnName& columnName, const ChunkRow& timePath,
                       const RecordVector& records, IterationDirection direction,
                       const NodeAddress& placeholder);

    // if necessary, write the edges of the column if they have not been
    // already written with new data.
    // This handles the case where part of the edge file should be deleted,
    // but not the part which is outside the IO time range.
    void flushEdges(const ColumnName& columnName, const AddressResolver& resolver);

    // Writes all records described by column and timepath, and updates
    // newFiles/oldFiles for persistence
    void writeAllToFile(WriteImp* imp,
                        const ColumnName& columnName, const AddressResolver& resolver,
                        const ChunkRow& timePath,
                        RecordVector& records);

    // Write everything in mWriteBuffer to disk
    void flushToFile(const ColumnName& columnName, const AddressResolver& resolver, WriteImp* imp, const cor::Time& timeOfData);

    // put all records up to but excluding 'first' that exist in file into 'records'
    // if 'start' is Valid, records earlier than it from the file are ignored
    void fillBefore(const::std::string& fileName,
                    //const ColumnInfo& columnInfo,
                    RecordVector& records,
                    const cor::Time& first,
                    const cor::Time& start);
    // put all records after and including 'final' that exist in file into 'records'
    // if 'stop'is Valid, records later than it from the file are ignored
    void fillAfter(const::std::string& fileName,
                   //const ColumnInfo& columnInfo,
                   RecordVector& records,
                   const cor::Time& final,
                   const cor::Time& stop);

    friend class DatabaseImp;
};

typedef std::shared_ptr<IOOperationImp> IOOperationImpPtr;

}
