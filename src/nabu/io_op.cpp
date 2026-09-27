//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//

#include <sstream>
#include <stdio.h>

#include <mcor/mthread.h>
#include <mcor/thread_set.h>
#include <mcor/json_time.h>

#include "io_op.h"
#include "leak_detector.h"

#define DEBUG 0
#define DEBUG_LOCAL(fmt, ...) \
            do { if (DEBUG) fprintf(stderr, fmt, __VA_ARGS__); } while (0)

namespace nabu {


IOOperation::IOOperation(const cor::BigNumberRange &timeRange,
                         IterationDirection direction,
                         const muuid::uuid &handle) : mTimeRange(timeRange),
                                                      mDirection(direction),
                                                      mHandle(handle) {
    /*printf("IOOperation::IOOperation() %s%s\n",
           handle.string().c_str(),
           direction == eIterateBackwards ? " (backwards)" : "");*/
    LeakDetector::get().increment("IOOperation");
}


IOOperation::~IOOperation() {
    //printf("IOOperation::~IOOperation() %s\n", mHandle.string().c_str());
    LeakDetector::get().decrement("IOOperation");
}


cor::BigNumberRange IOOperation::getTimeRange() const {
    return mTimeRange;
}


muuid::uuid IOOperation::getHandle() const {
    return mHandle;
}


/** Class ReadIOPThread :
*
*/
class ReadIOPThread : public cor::Thread {
public:
    ReadIOPThread(nabu::IOOperationPtr readIOP,
                  const ColumnName &column,
                  RecordVector &recordVector);

    virtual ~ReadIOPThread();

    void assert() const {
        if (mException)
            throw mException;
    }

private:
    nabu::IOOperationPtr mReadIOP;
    const nabu::ColumnName mColumn;
    RecordVector &mRecordVector;
    std::set<cor::TimeRange> mTimeRangeSet;

    cor::Exception mException;

    void threadFunction();
};


ReadIOPThread::ReadIOPThread(nabu::IOOperationPtr readIOP,
                             const ColumnName &column,
                             RecordVector &recordVector) : cor::Thread("ReadIOPThread"),
                                                           mReadIOP(readIOP),
                                                           mColumn(column),
                                                           mRecordVector(recordVector) {
    LeakDetector::get().increment("ReadIOPThread");
}


ReadIOPThread::~ReadIOPThread() {
    LeakDetector::get().decrement("ReadIOPThread");
}


void
ReadIOPThread::threadFunction() {
    try {
        mRecordVector.clear();
        if (mTimeRangeSet.empty()) {
            mReadIOP->read(mColumn, mRecordVector);
        } else {
            std::set<cor::TimeRange>::const_iterator i = mTimeRangeSet.begin();
            for (; i != mTimeRangeSet.end(); i++) {
                mReadIOP->readSeek(mColumn, i->first());
                RecordVector rv;
                mReadIOP->read(mColumn, rv, 0, i->final());
                mRecordVector.append(rv);
            }
        }
    } catch (const cor::Exception &err) {
        printf("Error reading column '%s': %s\n",
               mColumn.getLiteral().c_str(), err.what());
        mException = err;
    }
}


void IOOperation::read(nabu::AccessPtr access,
                  IterationDirection direction,
                  const std::vector<ColumnName> &columns,
                  std::vector<RecordVector> &records,
                  const cor::BigNumberRange &timeRange) {
    // DEFENSIVE
    if (columns.size() != records.size())
        throw cor::Exception("IOOperation::read() -- columns (%ld) and records (%ld) must be same size",
                             columns.size(),
                             records.size());

    if (columns.empty())
        return; // nothing to do

    std::vector<std::shared_ptr<ReadIOPThread> > threads(columns.size());

    for (size_t i = 0; i < columns.size(); i++) {
        threads[i].reset(new ReadIOPThread(access.createIOOperation(timeRange, direction),
                                           columns[i],
                                           records[i]));
        threads[i]->start();
    }

    while (1) {
        size_t i;
        for (i = 0; i < threads.size(); i++) {
            if (threads[i]->isRunning()) {
                // at least one thread is not done yet; wait a bit and
                // try again
                usleep(10000);
                break;
            }
        }
        if (i == threads.size()) // done?
            break;
    }

    // make sure join is called to avoid leaking threads
    for (size_t i = 0; i < threads.size(); i++)
        threads[i]->stop();

    for (size_t i = 0; i < threads.size(); i++)
        threads[i]->assert();
}


void IOOperation::read(nabu::AccessPtr access,
                  IterationDirection direction,
                  nabu::RecordMap &recordMap,
                  const cor::BigNumberRange &timeRange) {
    if (recordMap.empty())
        return; // nothing to do

    std::vector<std::shared_ptr<ReadIOPThread> > threads(recordMap.size());

    nabu::RecordMap::iterator rmi = recordMap.begin();
    for (size_t i = 0; rmi != recordMap.end(); rmi++, i++) {
        threads[i].reset(new ReadIOPThread(access.createIOOperation(timeRange, direction),
                                           rmi->first,
                                           rmi->second));
        threads[i]->start();
    }

    while (1) {
        size_t i;
        for (i = 0; i < threads.size(); i++) {
            if (threads[i]->isRunning()) {
                // at least one thread is not done yet; wait a bit and
                // try again
                usleep(10000);
                break;
            }
        }
        if (i == threads.size()) // done?
            break;
    }

    // make sure join is called to avoid leaking threads
    for (size_t i = 0; i < threads.size(); i++)
        threads[i]->stop();

    for (size_t i = 0; i < threads.size(); i++)
        threads[i]->assert();
}


void IOOperation::read(nabu::AccessPtr access,
                  IterationDirection direction,
                  const WrittenColumnsMap &wcm,
                  RecordMap &records) {
    if (wcm.empty())
        return; // nothing to do

    cor::ThreadSet<ReadIOPThread> threads;

    nabu::WrittenColumnsMap::const_iterator rmi = wcm.begin();
    for (; rmi != wcm.end(); rmi++) {
        if (rmi->second.empty())
            continue;

        threads.add(new ReadIOPThread(access.createIOOperation(access->getTimeRange(), direction),
                                      rmi->first,
                                      records[rmi->first]));
    }

    threads.waitUntilDone();
}


bool IOOperation::read(const ColumnName &column,
                  Record &record,
                  BigNumber until) {
    RecordVector rv;
    read(column, rv, 1, until);

    if (!rv.empty())
        record = rv.front();
    return !rv.empty();
}



/** Class WriteIOPThread :
*
*/
class WriteIOPThread : public cor::Thread {
public:
    WriteIOPThread(nabu::IOOperation &writeIOP,
                   const ColumnName &column,
                   const RecordVector &recordVector);

    virtual ~WriteIOPThread();


    void assert() const {
        if (mException)
            throw mException;
    }

private:
    nabu::IOOperation &mWriteIOP;
    const nabu::ColumnName mColumn;
    const std::string mType;
    const RecordVector &mRecordVector;

    cor::Exception mException;

    void threadFunction();
};


WriteIOPThread::WriteIOPThread(nabu::IOOperation &writeIOP,
                               const ColumnName &column,
                               const RecordVector &recordVector) : cor::Thread("WriteIOPThread"),
                                                                   mWriteIOP(writeIOP),
                                                                   mColumn(column),
                                                                   mRecordVector(recordVector) {
    LeakDetector::get().increment("WriteIOPThread");
}


WriteIOPThread::~WriteIOPThread() {
    LeakDetector::get().decrement("WriteIOPThread");
}


void WriteIOPThread::threadFunction() {
    try {
        // write to database
        mWriteIOP.write(mColumn, mRecordVector);
        mWriteIOP.commit();
    } catch (const cor::Exception &err) {
        printf("Error writing to column '%s': %s\n",
               mColumn.getLiteral().c_str(), err.what());
        mException = err;
    }
}


void IOOperation::write(const ColumnName &column, const Record &record) {
    RecordVector rv;
    rv.push_back(record);

    write(column, rv);
}


void IOOperation::write(const std::vector<ColumnName> &columns, const std::vector<RecordVector> &records) {
    // DEFENSIVE
    if (columns.size() != records.size())
        throw cor::Exception("IOOperation::write() -- columns and records must be same size");

    if (columns.empty())
        return; // nothing to do

    std::vector<std::shared_ptr<WriteIOPThread> > threads(columns.size());

    for (size_t i = 0; i < columns.size(); i++) {
        threads[i].reset(new WriteIOPThread(*this, columns[i], records[i]));
        threads[i]->start();
    }

    while (1) {
        size_t i;
        for (i = 0; i < threads.size(); i++) {
            if (threads[i]->isRunning()) {
                // at least one thread is not done yet; wait a bit and
                // try again
                usleep(10000);
                break;
            }
        }
        if (i == threads.size()) // done?
            break;
    }

    // make sure join is called to avoid leaking threads
    for (size_t i = 0; i < threads.size(); i++)
        threads[i]->stop();

    for (size_t i = 0; i < threads.size(); i++)
        threads[i]->assert();
}


void IOOperation::write(nabu::AccessPtr access,
                   IterationDirection direction,
                   const std::vector<ColumnName> &columns,
                   const std::vector<RecordVector> &records) {
    // DEFENSIVE
    if (columns.size() != records.size())
        throw cor::Exception("IOOperation::write() -- columns and records must be same size");

    if (columns.empty())
        return; // nothing to do

    std::vector<std::shared_ptr<WriteIOPThread> > threads(columns.size());
    std::vector<nabu::IOOperationPtr> iops(columns.size());

    //printf("%ld columns to write\n", columns.size());

    try {
        for (size_t i = 0; i < columns.size(); i++) {
            if (records[i].empty()) {
                //printf("Skipping empty column %s\n", columns[i].getLiteral().c_str());
                continue;
            }
            cor::BigNumberRange tr(records[i].front().getTime(), records[i].back().getTime());
            //printf("%s %ld records\n", columns[i].getLiteral().c_str(), tr.IntegerSecondCount());
            iops[i] = access.createIOOperation(tr, direction);

            threads[i].reset(new WriteIOPThread(*(iops[i].get()), columns[i], records[i]));
            threads[i]->start();
        }
    } catch (const cor::Exception &err) {
        printf("Error writing: %s\n", err.what());
        throw;
    }

    while (1) {
        size_t i;
        for (i = 0; i < threads.size(); i++) {
            // there was no thread started for a columns with no data
            if (!threads[i])
                continue;

            if (threads[i]->isRunning()) {
                // at least one thread is not done yet; wait a bit and
                // try again
                usleep(10000);
                break;
            }
        }
        if (i == threads.size()) // done?
            break;
    }
    //printf("Writes are complete\n");

    // make sure join is called to avoid leaking threads
    for (size_t i = 0; i < threads.size(); i++) {
        if (threads[i])
            threads[i]->stop();
    }

    // destructors cause deletion of far end
    iops.clear();

    for (size_t i = 0; i < threads.size(); i++) {
        if (threads[i])
            threads[i]->assert();
    }
}


void IOOperation::write(const std::map<ColumnName, RecordVector> &recordMap) {
    if (recordMap.empty())
        return;

    std::vector<std::shared_ptr<WriteIOPThread> > threads(recordMap.size());

    size_t t = 0;
    for (auto i = recordMap.begin(); i != recordMap.end(); i++, t++) {
        threads[t].reset(new WriteIOPThread(*this, i->first, i->second));
        threads[t]->start();
    }

    while (1) {
        size_t i;
        for (i = 0; i < threads.size(); i++) {
            if (threads[i]->isRunning()) {
                // at least one thread is not done yet; wait a bit and
                // try again
                usleep(10000);
                break;
            }
        }
        if (i == threads.size()) // done?
            break;
    }

    // make sure join is called to avoid leaking threads
    for (size_t i = 0; i < threads.size(); i++)
        threads[i]->stop();

    for (size_t i = 0; i < threads.size(); i++)
        threads[i]->assert();
}


void IOOperation::write(nabu::AccessPtr access,
                   IterationDirection direction,
                   const RecordMap &recordMap,
                   const RangeMap &rangeMap) {
    if (recordMap.empty())
        return;

    std::vector<std::shared_ptr<WriteIOPThread> > threads(recordMap.size());

    size_t t = 0;
    std::vector<IOOperationPtr> iops(recordMap.size());
    for (auto i = recordMap.begin(); i != recordMap.end(); i++, t++) {
        iops[t] = access.createIOOperation(rangeMap.at(i->first), direction);
        threads[t].reset(new WriteIOPThread(*iops[t], i->first, i->second));
        threads[t]->start();
    }

    while (1) {
        size_t i;
        for (i = 0; i < threads.size(); i++) {
            if (threads[i]->isRunning()) {
                // at least one thread is not done yet; wait a bit and
                // try again
                usleep(10000);
                break;
            }
        }
        if (i == threads.size()) // done?
            break;
    }

    // make sure join is called to avoid leaking threads
    for (size_t i = 0; i < threads.size(); i++)
        threads[i]->stop();

    for (size_t i = 0; i < threads.size(); i++)
        threads[i]->assert();
}


void IOOperation::writeRegions(const std::map<ColumnName, RecordVector> &recordMap) {
}


}
