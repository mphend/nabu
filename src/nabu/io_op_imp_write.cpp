//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//

#include "label_state.h"
#include "cache.h"
#include "context.h"
#include "database_imp.h"
#include "garbage_intent.h"
#include "exception.h"
#include "io_op_imp.h"
#include "leak_detector.h"
#include "profiler.h"
#include <algorithm>

#include "trace.h"
#include "crash_point.h"

#include <mcor/profiler.h>

#define DEBUG 0
#define DEBUG_LOCAL(fmt, ...) \
            do { if (DEBUG) fprintf(stderr, fmt, __VA_ARGS__); } while (0)


namespace nabu {

IOOperationImp::WriteImp::WriteImp() :
        mMutex("IOOperationImp"),
        mLastTime(cor::Time::eInvalid),
        mLastRegionEnd(cor::Time::eInvalid)
{
    LeakDetector::get().increment("IOOperationImp::WriteImp");
}

IOOperationImp::WriteImp::~WriteImp()
{
    LeakDetector::get().decrement("IOOperationImp::WriteImp");
}

void
IOOperationImp::WriteImp::updateWriteExtents(const Record& r)
{
    if (!mWrittenRange.first().valid() ||
        (BigNumber(mWrittenRange.first()) > r.mTimeRange.first()))
    {
        mWrittenRange.first() = r.mTimeRange.first();
    }
    if (!mWrittenRange.final().valid() ||
        (BigNumber(mWrittenRange.final()) < r.mTimeRange.final()))
    {
        mWrittenRange.final() = r.mTimeRange.final();
    }
}

void
IOOperationImp::getWrittenColumns(WrittenColumnsMap& writtenColumnsMap, cor::TimeRange& extents)
{
    cor::ObjectLocker ol(mWriteImpMutex, "GetWrittenColumns");
    writtenColumnsMap = mSelectMap;
    extents = mSelectTimeRange;
}


void
IOOperationImp::write(const ColumnName& columnName, const RecordVector& records, const AddressResolver* templateResolver) {
    DEBUG_LOCAL("IOOperation::Write %s %zu records\n", columnName.getLiteral().c_str(), records.size());

    if (!mAccessImp->isWrite())
        throw cor::Exception("Write() -- Access for operation does not allow writes");

    // the column's resolver; a first write to the column creates it
    AddressResolver resolver;
    bool known = false;
    {
        cor::ObjectLocker ol(mWriteImpMutex, "Write (resolver)");
        WriteImpMap::const_iterator i = mWriteImpMap.find(columnName);
        if (i != mWriteImpMap.end()) {
            resolver = i->second.mAddressResolver;
            known = true;
        }
    }
    if (!known)
        getLabelState()->resolveColumn(columnName, resolver, templateResolver, true);

    writeColumn(columnName, resolver, records);
}

void
IOOperationImp::writeColumn(const ColumnName &columnName, const AddressResolver &resolver, const RecordVector& records)
  {
    DEBUG_LOCAL("IOOperation::Write %s %zu records\n", columnName.getLiteral().c_str(), records.size());

    // see if there is any such column


    {
        // overlap and out-of-bounds testing done in WriteImpl

        // one head for both edges, taken under a ReadGuard -- see
        // IOOperationImp::read()
        ReadGuard guard(mDataBase.getGarbage());
        MetaDataTable root = mAccessImp->getHead();

        // Test if initial existing TRR overlaps this timerange, but extends
        // before the beginning.
        // This is illegal because it would violate coherency by changing
        // the state of data outside the time range of the IO operation
        Record firstExistingTRR;
        if (fetchLastRecord(root, columnName, resolver, mCalendarRange.first(), firstExistingTRR, eInclusive))
        {
            // XXX alternative policy is to do nothing with this first TRR
            if (mCalendarRange.intersects(firstExistingTRR.mTimeRange) &&
                    firstExistingTRR.mTimeRange.first() < BigNumber(mCalendarRange.first()))
            {
                throw cor::Exception("IOOperation::Write() -- existing TRR record in %s ending at %s has start time %s "
                                     "which preceeds that of the IO operation (%s), but would be interfered by this write",
                                     columnName.getLiteral().c_str(),
                                     firstExistingTRR.mTimeRange.final().print().c_str(),
                                     firstExistingTRR.mTimeRange.first().print().c_str(),
                                     mCalendarRange.print().c_str());
            }
        }

        // Test if final existing TRR overlaps this timerange, but extends
        // past the end.
        // This is illegal because it would violate coherency by changing
        // the state of data outside the time range of the IO operation
        Record lastExistingTRR;
        if (fetchLastRecord(root, columnName, resolver, mCalendarRange.final(), lastExistingTRR, eInclusive))
        {
            // XXX alternative policy is to do nothing with this final TRR
            if (mCalendarRange.intersects(lastExistingTRR.mTimeRange) &&
                lastExistingTRR.mTimeRange.final() > BigNumber(mCalendarRange.final()))
            {
                throw cor::Exception("IOOperation::Write() -- existing TRR record in %s at %s has end time %s "
                                     "which exceeds that of the IO operation (%s), but would be cleared by this write",
                                     columnName.getLiteral().c_str(),
                                     lastExistingTRR.mTimeRange.first().print().c_str(),
                                     lastExistingTRR.mTimeRange.final().print().c_str(),
                                     mCalendarRange.print().c_str());
            }
        }

        IOOperationImp::writeImpl(columnName, resolver, records);
    }
}

void
IOOperationImp::writeImpl(const ColumnName &columnName, const AddressResolver &resolver, const RecordVector& recordsIn)
{

    DEBUG_LOCAL("IOOperationImp::Write -- %s %zu records\n",
                columnName.getLiteral().c_str(), recordsIn.size());
    cor::TimeRange tr; // used only for Context statement below
    if (!recordsIn.empty())
        tr = cor::TimeRange(recordsIn.front().mTimeRange.first(), recordsIn.back().mTimeRange.final());
    Context ctx("IOOperation::Write %s : %s, %ld records over timeRange %s",
                mHandle.string().c_str(),
                columnName.getLiteral().c_str(),
                recordsIn.size(),
                tr.print().c_str());

    if (!mAccessImp->isWrite())
        throw cor::Exception("Write() -- Access for operation does not allow writes");

    // do not allow write to tag
    //if (!GetTagName().empty())
    //    throw cor::Exception("IOOperation -- cannot write data to a tag ('%s')", getTagName().c_str());

    try {
        cor::ObjectLocker ol(mWriteImpMutex, "WriteImpl");
        WriteImp* imp = &mWriteImpMap[columnName];
        imp->mAddressResolver = resolver;
        cor::ObjectLocker iol(imp->mMutex);
        ol.unlock();

        // if this is backwards data, then just make a copy and reverse it; the rest of this function
        // assumes forward-oriented data
        RecordVector reversed;
        const RecordVector* records = &recordsIn;
        if (mDirection == eIterateBackwards)
        {
            std::reverse_copy(recordsIn.begin(), recordsIn.end(), std::back_inserter(reversed));
            records = &reversed;
        }

        // find the last moment in the file for the initial record
        cor::Time finalInFile;
        size_t begin = 0;
        size_t end = records->size();
        if (!records->empty())
        {
            if (!records->front().getTime().valid() || records->front().getTime().isInfinite())
                throw cor::Exception("IOOperation::Write() -- column %s, Invalid time value (%s) in records\n",
                                     columnName.getLiteral().c_str(),
                                     records->front().getTime().print().c_str());

            // cannot write backwards
            if (imp->mLastTime.valid() && (records->front().getTime() <= BigNumber(imp->mLastTime)))
            {
                throw cor::Exception("IOOperation::Write() -- attempted to write backwards in time in column %s (%s after %s)",
                    columnName.getLiteral().c_str(),
                    records->front().getTime().print().c_str(),
                    imp->mLastTime.print().c_str());
            }

            cor::TimeRange firstBucket = cor::TimeRange(resolver.reconstruct(0, resolver.resolveRow(0, records->front().getTime())));
            cor::Time firstInFile = firstBucket.first();
            finalInFile = firstBucket.final();

            // copy leading data, if necessary
            if (!mCalendarRange.in(firstInFile))
            {
                for (; begin != records->size(); begin++)
                {
                    const Record& r = (*records)[begin];

                    if (r.getTime() > BigNumber(finalInFile))
                        break;
                    imp->mLeadingEdge.push_back(r);
                    imp->updateWriteExtents(r);
                }

                // SANITY
                if (begin == 0)
                    throw FatalException(getLabelState()->getLiteral(),
                                         "IOOperation::Write() -- no leading data");

                if (!imp->mLeadingEdge.empty())
                {
                    DEBUG_LOCAL("IOOperation::Write() -- leading data is from %s to %s\n",
                           imp->mLeadingEdge.front().getTime().print().c_str(),
                           imp->mLeadingEdge.back().getTime().print().c_str());
                }
            }

            cor::TimeRange finalBucket = cor::TimeRange(resolver.reconstruct(0, resolver.resolveRow(0, records->back().getTime())));
            cor::Time finalInFinalFile = finalBucket.final();

            // copy trailing data, if necessary
            if (!mCalendarRange.in(finalInFinalFile))
            {
                end = begin;
                cor::Time firstInFinalFile = finalBucket.first();
                for (; end != records->size(); end++)
                {
                    if ((*records)[end].getTime() >= BigNumber(firstInFinalFile))
                        break;
                }

                // end points to first record in the final file

                for (size_t i = end; i != records->size(); i++)
                {
                    const Record& r = (*records)[i];

                    // check for out-of-bounds record
                    if (!mCalendarRange.in(r.getTime()))
                    {
                        throw cor::Exception("%s: %s -- time in record (%s) is outside of write access range (%s)",
                                             mHandle.string().c_str(),
                                             columnName.getLiteral().c_str(),
                                             r.getTime().print().c_str(),
                                             mCalendarRange.print().c_str());
                    }
                    imp->mTrailingEdge.push_back(r);
                    imp->updateWriteExtents(r);
                }

                if (!imp->mTrailingEdge.empty())
                {
                    DEBUG_LOCAL("IOOperation::Write() -- trailing data is from %s to %s\n",
                           imp->mTrailingEdge.front().getTime().print().c_str(),
                           imp->mTrailingEdge.back().getTime().print().c_str());
                }
            }

            // handle case that the last record written (by a previous Write) was
            // the last record for its file, but did not get put to disk yet (because
            // the loop below looks for crossing the file boundary, and it had not)
            if (imp->mLastTime.valid() && (imp->mLastTime < firstInFile))
            {
                flushToFile(columnName, resolver, imp, imp->mWriteBuffer.front().getTime());
            }
        }

        for (size_t i = begin; i < end; i++)
        {
            const Record& r = (*records)[i];
            if (!r.getTime().valid() || r.getTime().isInfinite())
                throw cor::Exception("Invalid time value (%s) in records\n", r.getTime().print().c_str());

            if (imp->mLastTime.valid() && (r.getTime() <= BigNumber(imp->mLastTime)))
            {
                throw cor::Exception("%s: %s -- Non-increasing time value in write (current = %s, last = %s)",
                                     mHandle.string().c_str(),
                                     columnName.getLiteral().c_str(),
                                     r.getTime().print().c_str(),
                                     imp->mLastTime.print().c_str());
            }
            // check for out-of-bounds record
            if (!mCalendarRange.in(r.getTime()))
            {
                throw cor::Exception("%s: %s -- time in record (%s) is outside of write access range (%s)",
                                     mHandle.string().c_str(),
                                     columnName.getLiteral().c_str(),
                                     r.getTime().print().c_str(),
                                     mCalendarRange.print().c_str());
            }
            if (r.getTime() > BigNumber(finalInFile))
            {
                if (!imp->mWriteBuffer.empty())
                {
                    flushToFile(columnName, resolver, imp, imp->mWriteBuffer.front().getTime());
                }
                finalInFile = cor::TimeRange(resolver.reconstruct(0, resolver.resolveRow(0, r.getTime()))).final();
            }
            imp->updateWriteExtents(r);
            imp->mWriteBuffer.push_back(r);
            imp->mLastTime = r.getTime();

            // if we have passed outside the time range for the write, we are done
            if (!mCalendarRange.in(r.getTime()))
            {
                break;
            }
        }
    }
    catch (...)
    {
        abort();
        throw;
    }
}

void
IOOperationImp::commit()
{
    DEBUG_LOCAL("IOOperation::Commit() -- %s\n", mHandle.string().c_str());
    Context ctx("IOOperation::Commit %s %s, access %s %s",
                mHandle.string().c_str(),
                mCalendarRange.print().c_str(),
                mAccessImp->getHandle().string().c_str(),
                mAccessImp->getTimeRange().print().c_str());
    if (!mAccessImp->isWrite())
        throw cor::Exception("Commit() -- Access for operation does not allow writes");

    //if (!GetTagName().empty())
    //{
        // do not allow ordinary commit to tag
    //    throw cor::Exception("IOOperation -- cannot commit to a tag ('%s')", getTagName().c_str());
    //}

    size_t total = 0;
    cor::ObjectLocker ol(mWriteImpMutex, "Commit");

    WriteImpMap::iterator i = mWriteImpMap.begin();
    while (i != mWriteImpMap.end())
    {
        // writes to a single column within an Access need FlushToFile,
        // FlushEdges, and Branch->Commit to be atomic
        //cor::ObjectLocker columnLock(mAccessImp->getColumnMutex(i->first));

        DEBUG_LOCAL("   > Commiting %s\n", i->first.getLiteral().c_str());
        WriteImp& imp = i->second;
        {
            cor::ObjectLocker iol(imp.mMutex);

            // note the range written to this column, if anything was
            if (i->second.mWrittenRange.valid())
            {
                mSelectMap[i->first.getLiteral()].insert(i->second.mWrittenRange);
                mSelectTimeRange = mSelectTimeRange.superUnion(i->second.mWrittenRange);
                /*printf("Commit() -- adding written range %s into %s\n",
                       i->second.mWrittenRange.print().c_str(),
                       i->first.getLiteral().c_str());*/
            }
            else
            {
                //printf("Commit() -- Nothing actually written to column %s\n", i->first.getLiteral().c_str());
            }

            // this state entry's own AddressResolver was captured when
            // writeImpl() first created it -- the column's resolver,
            // recorded in the head before any of its data was written
            commitColumn(i->first, imp.mAddressResolver);
        }
        // use post-increment because pre-C++11 no iterator is returned
        mWriteImpMap.erase(i++);
    }

    // every file written is now in use, or was queued as it was replaced
    mIntent->finish();
    DEBUG_LOCAL("IOOperation::Commit() -- %s committed %zu files\n", mHandle.string().c_str(), total);
}

void
IOOperationImp::commitColumn(const ColumnName &columnName, const AddressResolver &resolver)
{

    // both map mutex and column mutex should be held during this call
    DEBUG_LOCAL("IOOperation::CommitColumn() -- %s column %s\n", mHandle.string().c_str(), columnName.getLiteral().c_str());
    Context ctx("IOOperation::CommitColumn %s %s",
                mHandle.string().c_str(),
                columnName.getLiteral().c_str());

    WriteImp& imp = mWriteImpMap[columnName];

    size_t total = 0;
    if (!imp.mWriteBuffer.empty())
    {
        DEBUG_LOCAL("IOOperation::CommitColumn() -- Committing final data: %s to %s\n",
                    imp.mWriteBuffer.front().getTime().print().c_str(),
                    imp.mWriteBuffer.back().getTime().print().c_str());
        flushToFile(columnName, resolver, &imp, imp.mWriteBuffer.front().getTime());
    }

    try
    {
        flushEdges(columnName, resolver);

        // recorded before the commit, and queued once it is durable (by
        // LabelState::commitHead()), along with the metadata it replaces
        std::set<Garbage::Entry> oldFiles;
        for (auto j = imp.mOldFiles.begin(); j != imp.mOldFiles.end(); j++)
            oldFiles.insert(j->second);
        mIntent->recordOld(oldFiles);

        getLabelState()->commit(columnName, resolver, imp.mNewFiles, mCalendarRange, *mIntent);
    } catch (const cor::Exception& err)
    {
        printf("Exception committing column %s: %s\n", columnName.getLiteral().c_str(), err.what());
        printf("IO handle %s\n", mHandle.string().c_str());
        printf("Access handle %s\n", mAccessImp->getHandle().string().c_str());
        printf("written range %s\n", imp.mWrittenRange.print().c_str());
        printf("IO range %s\n", mCalendarRange.print().c_str());

        // the commit that would have published tree references to these
        // files never landed. They are left for abort() (run at the
        // latest by the destructor), which queues them for deletion.
        unlockLeaves(columnName, imp);
        throw err;
    }

    // any writer now reading this leaf's version will see this commit's
    // result, so these leaves no longer need to be held
    unlockLeaves(columnName, imp);

    total += imp.mNewFiles.size();

    DEBUG_LOCAL("IOOperation::CommitImp() -- %s committed %zu files\n", mHandle.string().c_str(), total);
}


void
IOOperationImp::abort()
{
    DEBUG_LOCAL("IOOperation::Abort() -- %s\n", mHandle.string().c_str());
    Context ctx("IOOperation::Abort %s", mHandle.string().c_str());
    // do nothing if this was opened as a read; there was no data written anyway
    if (!mAccessImp->isWrite())
        return;

    size_t total = 0;
    cor::ObjectLocker ol(mWriteImpMutex, "Abort");

    WriteImpMap::iterator i = mWriteImpMap.begin();
    while (i != mWriteImpMap.end())
    {
        WriteImp& imp = i->second;
        {
            cor::ObjectLocker iol(imp.mMutex);

            total += imp.mNewFiles.size();

            unlockLeaves(i->first, imp);
        }

        // use post-increment because pre-C++11 no iterator is returned
        mWriteImpMap.erase(i++);
    }

    // every file this operation wrote, including any of a column already
    // committed, which the collector finds in use
    mIntent->aborted();

    DEBUG_LOCAL("IOOperationImp::Abort() %s aborted %zu files\n", mHandle.string().c_str(), total);
}


void
IOOperationImp::unlockLeaves(const ColumnName& columnName, WriteImp& imp)
{
    for (const ChunkRow& leaf : imp.mLockedLeaves)
    {
        getLabelState()->unlockLeaf(columnName, leaf);
    }
    imp.mLockedLeaves.clear();
}


// A timePath is flushed once per operation (flushEdges() skips one
// already written). Should one ever be flushed again, the file it
// replaces is queued, since nothing will ever use it -- unless it is the
// very same file.
void
IOOperationImp::setNewFile(WriteImp* imp, const ChunkRow& key, const Garbage::Entry& entry)
{
    mIntent->recordNew(entry);

    std::map<ChunkRow, Garbage::Entry>::iterator existing = imp->mNewFiles.find(key);
    if (existing != imp->mNewFiles.end())
    {
        Garbage::Entry replaced = existing->second;
        existing->second = entry;
        if (replaced != entry)
            mIntent->queueNew(replaced);
    }
    else
        imp->mNewFiles[key] = entry;
}


// Writes 'records' as the data file of 'timePath', named by its own
// content. It is written under a temporary name, then recorded and
// claimed (setNewFile()), and only then renamed into place: under its own
// name it may be a file another label is done with, already queued, which
// the collector must not delete now that this write is about to use it.
void
IOOperationImp::writeDataFile(WriteImp* imp, const ColumnName& columnName, const ChunkRow& timePath,
                              const RecordVector& records, IterationDirection direction,
                              const NodeAddress& placeholder)
{
    std::string tempName = mDataBase.getFileNamer().temporaryName();
    cor::filesystem::makePath(tempName);
    DataFile dataFile(tempName);
    Version v;
    try
    {
        v = dataFile.write(records, direction, placeholder);
    } catch (...)
    {
        cor::filesystem::remove(tempName);
        throw;
    }
    crashPoint();

    NodeAddress ta(timePath, v);
    ta.setColumn(columnName);
    setNewFile(imp, timePath, Garbage::Entry(ta, FileType::eData));
    dataFile.rename(mDataBase.getFileNamer().nameOf(ta, FileType::eData));
    crashPoint();
}


void
IOOperationImp::flushEdges(const ColumnName &columnName, const AddressResolver &resolver)
{

    ChunkRow first = resolver.resolveRow(0, mCalendarRange.first());
    ChunkRow final = resolver.resolveRow(0, mCalendarRange.final());
    DEBUG_LOCAL("FlushEdges: tr = %s, first = %s, final = %s\n",
                mCalendarRange.print().c_str(),
                first.getLiteral().c_str(),
                final.getLiteral().c_str());

    cor::ObjectLocker ol(mWriteImpMutex, "FlushEdges");

    // the first and final file are always written in order to deal with
    // edges. If they are not already in the writtenLeaves collection,
    // explicitly write them now.

    WriteImpMap::iterator i = mWriteImpMap.find(columnName);
    if (i != mWriteImpMap.end())
    {
        //cor::ObjectLocker iol(i->second.mMutex);
        //printf("FlushEdges: column %s\n", i->first.getLiteral().c_str());

        if (i->second.mNewFiles.find(first) == i->second.mNewFiles.end())
        {
            //printf("Did not find write to front edge (%s) of %s: flushing it.\n",
            //            first.getLiteral().c_str(), i->first.getLiteral().c_str());
            i->second.mWriteBuffer.clear();
            flushToFile(columnName, resolver, &(i->second), mCalendarRange.first());
        }
        if (i->second.mNewFiles.find(final) == i->second.mNewFiles.end())
        {
            //printf("Did not find write to back edge (%s) of %s: flushing it.\n",
            //            final.getLiteral().c_str(), i->first.getLiteral().c_str());
            i->second.mWriteBuffer.clear();
            flushToFile(columnName, resolver, &(i->second), mCalendarRange.final());
        }
    }
}

void
IOOperationImp::writeAllToFile(WriteImp* imp,
                               const ColumnName &columnName, const AddressResolver &resolver,
                               const ChunkRow& timePath,
                               RecordVector& records)
{

    DEBUG_LOCAL("WriteAllToFile %s length = %zu\n",
                columnName.getLiteral().c_str(),
                records.size());

    // DEFENSIVE
    if (!timePath.valid())
    {
        throw cor::Exception("IOOperation::WriteAllToFile() -- called with invalid timePath\n");
    }
    cor::TimeRange tr;
    if (!records.empty())
        tr = cor::TimeRange(records.front().mTimeRange.first(), records.back().mTimeRange.final());

    Context ctx("IOOperation::WriteAllToFile %s timepath %s records span %s",
                columnName.getLiteral().c_str(),
                timePath.getLiteral().c_str(),
                tr.print().c_str());

    // hold this leaf exclusively from here through commitColumn()'s call to
    // LabelState::commit() -- otherwise the lookupVersion() below can race
    // with a concurrent writer to the same leaf; see the rationale comment
    // above LabelState::lockLeaf() in label_state.cpp
    if (imp->mLockedLeaves.find(timePath) == imp->mLockedLeaves.end()) {
        getLabelState()->lockLeaf(columnName, timePath);
        imp->mLockedLeaves.insert(timePath);
    }

    // the head is taken under a ReadGuard -- see IOOperationImp::read()
    ReadGuard guard(mDataBase.getGarbage());
    MetaDataTable root = mAccessImp->getHead();
    Version version = root->lookupVersion(mDataBase, columnName, resolver, timePath);

    // taNew is a temporary name at this point, to be changed to the hash of the data file just below
    NodeAddress taNew(timePath, version.newVersion());
    taNew.setColumn(columnName);
    NodeAddress taOld(timePath, version);
    taOld.setColumn(columnName);
    std::string newFileName = mDataBase.getFileNamer().nameOf(taNew, FileType::eData);
    std::string oldFileName = mDataBase.getFileNamer().nameOf(taOld, FileType::eData);

    // add the old file to potential garbage collection
    imp->mOldFiles[taOld.getTimePath()] = Garbage::Entry(taOld, FileType::eData);

    if (!records.empty())
    {
        DEBUG_LOCAL("WriteAllToFile : file = '%s', %zu records from %s to %s\n",
                    newFileName.c_str(),
                    records.size(),
                    records.front().getTime().print().c_str(),
                    records.back().getTime().print().c_str());

        writeDataFile(imp, columnName, timePath, records, mDirection, taNew);
    }
}

void
IOOperationImp::flushToFile(const ColumnName &columnName, const AddressResolver &resolver,
                            WriteImp* imp,
                            const cor::Time& timeOfData)
{

    Context ctx("IOOperation::FlushToFile %s", columnName.getLiteral().c_str());
    DEBUG_LOCAL("IOOperationImp::FlushToFile() -- column %s, %zu records, time %s\n",
                columnName.getLiteral().c_str(),
                imp->mWriteBuffer.size(),
                timeOfData.print().c_str());

    // DEFENSIVE
    if (!timeOfData.valid())
    {
        printf("!!!!! FlushToFile called with invalid timeOfData\n");
        return;
    }

    // all the data in the buffer goes to the same file (this is checked
    // during the Write, and CommitData is called just before that
    // is violated). So find filename appropriate for first record,
    // and write everything to that file

    ChunkRow path = resolver.resolveRow(0, timeOfData);

    // see the matching comment in writeAllToFile()
    if (imp->mLockedLeaves.find(path) == imp->mLockedLeaves.end()) {
        getLabelState()->lockLeaf(columnName, path);
        imp->mLockedLeaves.insert(path);
    }

    // the head is taken under a ReadGuard, held while the old file is read
    // below too -- see IOOperationImp::read()
    ReadGuard guard(mDataBase.getGarbage());
    MetaDataTable root = mAccessImp->getHead();
    Version version = root->lookupVersion(mDataBase, columnName, resolver, path);

    // taNew is a temporary name at this point, to be changed to the hash of the data file just below
    NodeAddress taNew(path, version.newVersion());
    taNew.setColumn(columnName);
    NodeAddress taOld(path, version);
    taOld.setColumn(columnName);
    std::string newFileName = mDataBase.getFileNamer().nameOf(taNew, FileType::eData);
    std::string oldFileName = mDataBase.getFileNamer().nameOf(taOld, FileType::eData);

    // need to stitch in data included in the first and final files that
    // are outside the range of the access so that it is not erased
    cor::TimeRange fileTimeRange = cor::TimeRange(resolver.reconstruct(0, path));

    //const ColumnInfo& columnInfo = mDataBase.getColumnInfo(columnName, resolver);

    // fill in leading data, if necessary
    if (!mCalendarRange.in(fileTimeRange.first()))
    {
        //printf("Reading existing data into write buffer from %s before %s\n", oldFileName.c_str(), mCalendarRange.first().print().c_str());
        fillBefore(oldFileName, imp->mWriteBuffer, mCalendarRange.first(), cor::Time(cor::Time::eInvalid));
        //printf("got %ld records\n", imp->mWriteBuffer.size());

        const size_t n = imp->mWriteBuffer.size();
        imp->mWriteBuffer.resize(imp->mWriteBuffer.size() + imp->mLeadingEdge.size());

        // copy edge data to mWriteBuffer
        for (size_t i = 0; i < imp->mLeadingEdge.size(); i++)
        {
            imp->mWriteBuffer[n + i] = imp->mLeadingEdge[i];
        }
    }

    // fill in trailing data, if necessary
    if (!mCalendarRange.in(fileTimeRange.final()))
    {
        const size_t n = imp->mWriteBuffer.size();
        imp->mWriteBuffer.resize(imp->mWriteBuffer.size() + imp->mTrailingEdge.size());

        // copy edge data to mWriteBuffer
        for (size_t i = 0; i < imp->mTrailingEdge.size(); i++)
            imp->mWriteBuffer[n + i] = imp->mTrailingEdge[i];

        //printf("Reading existing data into write buffer from %s after %s\n", oldFileName.c_str(), mCalendarRange.final().print().c_str());
        fillAfter(oldFileName, imp->mWriteBuffer, mCalendarRange.final(), cor::Time(cor::Time::eInvalid));
        //printf("got %ld records\n", imp->mWriteBuffer.size());
    }

    if (imp->mWriteBuffer.size() == 0)
    {
        //printf("Flush to file %s: no data\n", column.getLiteral().c_str());
        return; // nothing to do
    }

    imp->mOldFiles[taOld.getTimePath()] = Garbage::Entry(taOld, FileType::eData);

    DEBUG_LOCAL("IOOperationImp::FlushToFile() -- writing file '%s', %zu records from %s to %s\n",
                newFileName.c_str(),
                imp->mWriteBuffer.size(),
                imp->mWriteBuffer.front().getTime().print().c_str(),
                imp->mWriteBuffer.back().getTime().print().c_str());
    writeDataFile(imp, columnName, path, imp->mWriteBuffer, eIterateForwards, taNew);

    imp->mWriteBuffer.clear();
}

void
IOOperationImp::fillBefore(const::std::string& oldFileName,
                              RecordVector& records,
                              const cor::Time& first,
                              const cor::Time& start)
{
    DataFile existing(oldFileName);

    RecordVector existingRecords;
    if (existing.exists())
    {
        // this is only called by FlushToFile, which has data in positive order
        existing.read(existingRecords, eIterateForwards);

        // insert into records until we hit the beginning of the access range
        size_t i;
        size_t begin = 0;
        for (i = 0; i < existingRecords.size(); i++)
        {
            if (start.valid() && existingRecords[i].getTime() < BigNumber(start))
                begin = i + 1;
            if (existingRecords[i].getTime() >= BigNumber(first))
                break;
        }

        // from start to i need to be copied into the front of records
        if (i != begin)
        {
            records.insert(records.begin(), existingRecords.begin() + begin, existingRecords.begin() + i);
            /*printf("Filled %ld before, from %s to %s\n",
                        i - begin,
                        (existingRecords.begin() + begin)->getTime().print(true).c_str(),
                        (existingRecords.begin() + i - 1)->getTime().print(true).c_str());*/
        }
    }
}

void
IOOperationImp::fillAfter(const::std::string& oldFileName,
                          RecordVector& records,
                          const cor::Time& final,
                          const cor::Time& stop)
{
    DataFile existing(oldFileName);
    RecordVector existingRecords;
    if (existing.exists())
    {
        // this is only called by FlushToFile, which has data in positive order
        existing.read(existingRecords, eIterateForwards);

        int i;
        size_t end = existingRecords.size();
        for (i = existingRecords.size() - 1; i >= 0; i--)
        {
            if (stop.valid() && existingRecords[i].getTime() > BigNumber(stop))
                end = i;
            if (existingRecords[i].getTime() <= BigNumber(final))
                break;
        }
        i++;

        // from i to end need to be copied into the back of records
        if (i != existingRecords.size())
        {
            records.insert(records.end(), existingRecords.begin() + i, existingRecords.begin() + end);
        }
    }
}


}
