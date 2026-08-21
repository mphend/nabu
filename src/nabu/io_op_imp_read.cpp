//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//

#include "branch.h"
#include "cache.h"
#include "context.h"
#include "database_imp.h"
#include "exception.h"
#include "io_op_imp.h"
#include "leak_detector.h"

#include <mcor/profiler.h>

#define DEBUG 0
#define DEBUG_LOCAL(fmt, ...) \
            do { if (DEBUG) fprintf(stderr, fmt, __VA_ARGS__); } while (0)


namespace nabu {



/** class IOOperationImp implementation
 *
 */

IOOperationImp::IOOperationImp(DatabaseImp& database,
                               const cor::TimeRange& timeRange,
                               IterationDirection direction,
                               const ColumnId& handle,
                               AccessImp* accessImp) :
                               IOOperation(timeRange, direction, handle),
                               mDataBase(database),
                               mAccessImp(accessImp),
                               mReadImpMutex("ReadImpMap"),
                               mWriteImpMutex("WriteImpMap")
{
    // enforce that access must be open before operations can
    // reference it

    if (!mAccessImp->open(0))
        throw cor::Exception("IOOperation -- access is not open");

    // this verifies the timerange is within that of the access
    mAccessImp->AddOperation(this);

    LeakDetector::Get().Increment("IOOperationImp");
}

IOOperationImp::~IOOperationImp()
{
    //printf("IOOperationImp::~IOOperationImp %s\n", mHandle.string().c_str());
    LeakDetector::Get().Decrement("IOOperationImp");
    Abort(); // discard anything not fully committed; normally empty

    try {
        mAccessImp->RemoveOperation(this);
    } catch (const cor::Exception& err)
    {
        printf("~IOOperation RemoveOperation() -- %s\n", err.what());
    }

}

IOOperationImp::ReadImp::ReadImp() :
        mMutex("ReadImp"),
        mReadPathValid(false),
        mLastTimeRead(cor::Time::eInvalid),
        mReadIndex(0),
        mLastRegion(NULL)
{
    LeakDetector::Get().Increment("IOOperationImp::ReadImp");
}

IOOperationImp::ReadImp::~ReadImp()
{
    LeakDetector::Get().Decrement("IOOperationImp::ReadImp");
}

void
IOOperationImp::Read(const MetaKey& columnName,
                       RecordVector& records,
                       size_t countIn,
                       cor::Time until)
{
    records.clear();

    // default argument is positive inf (read until no more data is left) for forward
    // iteration. Rather than invent a "directionless infinite" type, translate +inf
    // to -inf for backwards iteration
    if ((mDirection == eIterateBackwards) && (until.isInfinite()))
        until = cor::Time::negativeInf();

    size_t count = countIn;

    // see if there is any such column
    ColumnPtr columnPtr = mAccessImp->getColumn(columnName);
    if (!columnPtr)
        return;
    std::string columnId = columnPtr->getId().string();

    cor::ObjectLocker ol(mReadImpMutex, "Read");
    ReadImp* imp = &mReadImpMap[columnPtr->getId()];
    cor::ObjectLocker iol(imp->mMutex);
    ol.unlock();

    Record r;
    // find any TRR that starts before this range but still overlaps
    // (first time only)
    // FetchLastRecord is iteration-direction aware, so 'last' is really
    // 'next' for a backwards-iterating IOP
    if (imp->mReadBuffer.empty() &&
        FetchLastRecord(columnPtr->getId(), mTimeRange.first(), r, eExclusive))
    {
        if (mDirection == eIterateForwards)
        {
            if ((r.mTimeRange.first() < mTimeRange.first()) &&
                (r.mTimeRange.intersects(mTimeRange)))
            {
                records.push_back(r);

                if (count != 0)
                {
                    if (count == 1)
                        return; // done
                    count--;
                }
                if (r.mTimeRange.final() >= until)
                    return; // done
            }
        }
        else // backwards iteration
        {
            if ((r.mTimeRange.final() > mTimeRange.final()) &&
                (r.mTimeRange.intersects(mTimeRange)))
            {
                records.push_back(r);

                if (count != 0)
                {
                    if (count == 1)
                        return; // done
                    count--;
                }
                if (r.mTimeRange.first() < until)
                    return; // done
            }
        }
    }
    ReadImpl(columnPtr->getId(), records, count, until);
}

void
IOOperationImp::ReadImpl(const ColumnId& columnId,
                       RecordVector& records,
                       size_t count,
                       cor::Time until)
{
    DEBUG_LOCAL("IOOperationImp::ReadImpl() -- reading up to %ld from '%s' until %s\n",
           count,
           columnId.string().c_str(),
           until.print().c_str());

    // imp mutex must be held during this function

    ReadImp* imp = &mReadImpMap[columnId];

    // Initialize path to point to beginning (or end, if iterating backwards) of time range,
    // first time only
    if (!imp->mReadPathValid)
    {
        MetaDataTable root = GetHead();
        TimePath begin;
        if (!root->RootFind(mDataBase, begin, columnId.string(), mDirection,
            mDirection == eIterateForwards ? mTimeRange.first() : mTimeRange.final()))
        {
            if (mDirection == eIterateForwards)
            {
                DEBUG_LOCAL("IOOperationImp::ReadImpl() -- Could find no data at or before %s\n",
                       mTimeRange.first().print().c_str());
            }
            else
            {
                DEBUG_LOCAL("IOOperationImp::ReadImpl() -- Could find no data at or after %s\n",
                       mTimeRange.final().print().c_str());
            }
            // note we leave mReadPathValid == false here deliberately; the path
            // is not valid, because nothing was there
            return;
        }
        // if this is past the access range, it is not readable for this IOP
        // XXX exclusive
        if (IsForward())
        {
            if (mDataBase.GetTimeScheme().GetTime(begin).first() > mTimeRange.final())
            {
                DEBUG_LOCAL("IOOperationImp::ReadImpl() -- First data at %s is after IOP, beginning at %s\n",
                       mDataBase.GetTimeScheme().GetTime(begin).first().print().c_str(),
                       mTimeRange.final().print().c_str());
                return;
            }
        }
        else
        {
            if (mDataBase.GetTimeScheme().GetTime(begin).final() <= mTimeRange.first())
            {
                DEBUG_LOCAL("IOOperationImp::ReadImpl() -- First data at %s is before backwards-iterating IOP, beginning at %s\n",
                            mDataBase.GetTimeScheme().GetTime(begin).first().print().c_str(),
                            mTimeRange.first().print().c_str());
                return;
            }
        }
        imp->mReadTimePath = begin;
        imp->mReadPathValid = true;
    }

    size_t n = 0;
    while ((count == 0) || n < count)
    {
        Record r;
        if (imp->DataRemaining() == 0)
        {
            if (!FetchFromFile(columnId, imp))
            {
                if (IsBackward() || !FetchFromJournal(columnId, imp))
                {
                    break; // no more data
                }
            }
        }

        // read next record, but only advance index if we intend to keep it
        r = imp->mReadBuffer[imp->mReadIndex];
        if (IsForward())
        {
            if ((r.GetTime() > until) || (r.GetTime() > mTimeRange.final()))
                break; // past the 'until' marker or end of IO range; the read is done
        }
        else // backwards
        {
            //printf("ReadImpl -- final time record read is at %s\n", r.GetTime().print().c_str());
            //printf("mTimeRange = %s, until = %s\n", mTimeRange.print().c_str(), until.print().c_str());
            if ((r.GetTime() < until) || (r.GetTime() < mTimeRange.first()))
                break; // past the 'until' marker or end of IO range; the read is done
        }
        imp->mReadIndex++;

        // if record is before the time range for the read, skip it
        if (IsForward())
        {
            if (mTimeRange.first() > r.GetTime())
                continue;
        }
        else // backwards
        {
            if (mTimeRange.final() < r.GetTime())
                continue;
        }

        records.push_back(r);

        n++;
    }
    DEBUG_LOCAL("IOOperationImp::ReadImpl() -- Read %ld records\n", records.size());
}

bool
IOOperationImp::ReadSeek(const MetaKey& columnName,
                         const cor::Time& whence)
{
    DEBUG_LOCAL("IOOperationImp::ReadSeek() -- seeking %s to %s%s\n",
                columnName.GetLiteral().c_str(),
                whence.print().c_str(),
                mDirection == eIterateBackwards ? " (backwards)" : "");

    if (!mTimeRange.in(whence))
    {
        throw cor::Exception("IOOperationImp : ReadSeek attempted to seek out of range");
    }

    // see if there is any such column
    ColumnPtr columnPtr = mAccessImp->getColumn(columnName);
    if (!columnPtr)
        return false;
    std::string columnId = columnPtr->getId().string();

    cor::ObjectLocker ol(mReadImpMutex, "ReadSeek");
    ReadImp* imp = &mReadImpMap[columnPtr->getId()];
    cor::ObjectLocker iol(imp->mMutex);
    ol.unlock();

    imp->mReadBuffer.clear();
    imp->mReadIndex = 0;
    imp->mReadTimePath = mDataBase.GetTimeScheme().GetPath(whence);

    MetaDataTable root = GetHead();
    Version version = root->LookupVersion(mDataBase, columnId, imp->mReadTimePath);
    bool b = false;
    if (version.Invalid())
    {
        // no data at whence; look for next data
        if (root->RootAdvance(mDataBase, imp->mReadTimePath, columnId, mDirection))
        {
            b = FetchFromFile(columnPtr->getId(), imp);
        }
        else
        {
            // out of data, will return false below, and should clear the
            // read path to indicate no more data can be read subsequently
            imp->mReadTimePath.clear();
        }
    }
    else
    {
        b = FetchFromFile(columnPtr->getId(), imp);
    }

    // depending on direction, either drop all data up to or after whence
    if (b)
    {
        if (mDirection == eIterateForwards)
        {
            size_t i = 0;
            for (; i < imp->mReadBuffer.size(); i++)
            {
                const Record& r = imp->mReadBuffer[i];
                if (r.GetTime() < whence)
                {
                    imp->mReadIndex++;
                }
                else
                    break;
            }

            b = (i != imp->mReadBuffer.size());
        }
        else
        {
            size_t i = 0;
            for (; i < imp->mReadBuffer.size(); i++)
            {
                const Record& r = imp->mReadBuffer[i];
                if (r.GetTime() > whence)
                {
                    imp->mReadIndex++;
                }
                else
                    break;
            }

            b = (i != imp->mReadBuffer.size());
        }
    }

    if (b)
        imp->mReadPathValid = true;

    return b;
}

std::string
IOOperationImp::print() const
{
    std::string s = mHandle.string() + "  " + mTimeRange.print();
    if (IsForward())
        s += "\n";
    else
        s += " (backwards)\n";

    {
        cor::ObjectLocker ol(mReadImpMutex, "Print");
        if (mReadImpMap.empty())
            s += "  no reads\n";
        else
            s += "reads:\n";
        std::map<ColumnId, ReadImp>::const_iterator i = mReadImpMap.begin();
        for (; i != mReadImpMap.end(); i++)
        {
            s += "   " + i->first.string() + "\n";
        }
    }

    {
        cor::ObjectLocker ol(mWriteImpMutex);
        if (mWriteImpMap.empty())
            s += "  no writes\n";
        else
            s += "writes:\n";
        std::map<ColumnId, WriteImp>::const_iterator i = mWriteImpMap.begin();
        for (; i != mWriteImpMap.end(); i++)
        {
            s += "   " + i->first.string() + "\n";
        }
    }

    return s;
}

bool
IOOperationImp::FetchFromFile(const ColumnId& columnId, ReadImp* imp)
{
    DEBUG_LOCAL("IOOperationImp::FetchFromFile() -- reading '%s'\n", columnId.string().c_str());
    Context ctx("FetchFromFile %s", columnId.string().c_str());
    // end of data
    if (imp->mReadTimePath.empty())
    {
        return false;
    }

    const TimePath fetchTimePath = imp->mReadTimePath;
    const cor::TimeRange fetchTr = mDataBase.GetTimeScheme().GetTime(fetchTimePath);
    //printf("FetchFromFile: %s fetchTimePath = %s\n", column.GetLiteral().c_str(), fetchTr.print().c_str());

    // do not read anything at all if this is already out of range; this will be
    // the case when file boundaries fall on top of range boundaries
    if (IsForward() && (fetchTr.first() > mTimeRange.final()))
    {
        return false;
    }
    if (IsBackward() && (fetchTr.final() < mTimeRange.first()))
    {
        return false;
    }

    //ColumnInfo columnInfo = mDataBase.GetColumnInfo(column);

    MetaDataTable root = GetHead();

    Version version = root->LookupVersion(mDataBase, columnId.string(), fetchTimePath);

    // DEFENSIVE
    if (version.Invalid())
    {
        throw FatalException(mAccessImp->GetDatabase().GetUrl(),
                             "IOOperationImp::FetchFromFile() -- %s tried to read non-existent data at %s:%s",
                             mHandle.string().c_str(),
                             columnId.string().c_str(),
                             fetchTimePath.GetLiteral().c_str());
    }

    std::string fileName = mDataBase.GetFileNamer().NameOf(columnId.string(), fetchTimePath, version, FileType::eData);

    DEBUG_LOCAL("IOOperationImp::FetchFromFile() -- reading from file '%s'\n", fileName.c_str());


    // DEFENSIVE
    if (imp->DataRemaining())
    {
        throw FatalException(mAccessImp->GetDatabase().GetUrl(),
                "Read buffer is not empty (%ld of %ld) during FetchFromFile",
                imp->mReadIndex,
                imp->mReadBuffer.size());
    }
    imp->mReadBuffer.clear();
    imp->mReadIndex = 0;
    DataFile dataFile(fileName);
    dataFile.Read(imp->mReadBuffer, mDirection);
    if (!imp->mReadBuffer.empty())
    {
        imp->mLastTimeRead = imp->mReadBuffer.back().GetTime();
    }
    else
    {
        // SANITY
        throw cor::Exception("IOperationImp::FetchFromFile() -- read empty data file '%s'\n", fileName.c_str());
    }

    //printf("\n\nCalling Next...\n");
    root->RootAdvance(mDataBase, imp->mReadTimePath, columnId.string(), mDirection);

    //printf("Timepath after advancing: %s\n", imp->mReadTimePath.GetLiteral().c_str());

    return true;
}

void
IOOperationImp::FetchAllInFile(const ColumnId& columnId,
                               const TimePath& timePath,
                               RecordVector& records)
{
    DEBUG_LOCAL("IOOperationImp::FetchAllInFile() -- '%s' %s\n",
                columnId.string().c_str(),
                timePath.GetLiteral().c_str());

    records.clear();

    MetaDataTable root = GetHead();
    Version version = root->LookupVersion(mDataBase, columnId.string(), timePath);
    if (!version.Valid())
    {
        //printf("No data file for %s:%s\n", column.GetLiteral().c_str(), timePath.GetLiteral().c_str());
        return; // no data file
    }

    std::string fileName = mDataBase.GetFileNamer().NameOf(columnId.string(), timePath, version, FileType::eData);
    //printf("Reading all data from file %s\n", fileName.c_str());
    DataFile dataFile(fileName);
    dataFile.Read(records, mDirection);
}

bool
IOOperationImp::FetchLastRecord(const ColumnId& columnId,
                                    const cor::Time& mark,
                                    nabu::Record& record,
                                    Inclusivity inclusivity)
{
    DEBUG_LOCAL("IOOperationImp::FetchLastRecord -- column %s, before or at %s\n",
                columnId.string().c_str(),
                mark.print().c_str());
    MetaDataTable root = GetHead();

    TimePath timePath;
    if (!root->RootFind(mDataBase, timePath, columnId.string(), OppositeIteration(), mark))
    {
        //printf("No TRRs in %s at %s\n", column.GetLiteral().c_str(), mark.print().c_str());
        return false; // no TRRs within this time range
    }

    // if exclusive, then if this is not 'before' then advance (backwards) one
    if (inclusivity == eExclusive)
    {
        if (mDataBase.GetTimeScheme().GetTime(timePath).first() == mark)
        {
            if (!root->RootAdvance(mDataBase, timePath, columnId.string(), OppositeIteration()))
                return false;
        }
    }

    // timePath points to final block of records in this time range
    RecordVector records;
    FetchAllInFile(columnId, timePath, records);

    // SANITY
    if (records.empty())
    {
        throw FatalException(mAccessImp->GetDatabase().GetUrl(),
                             "IOOperationImp::FetchLastRecord -- records are empty at %s:%s",
                             columnId.string().c_str(),
                             timePath.GetLiteral().c_str());
    }

    // find last record that is < or <= (depending on Inclusivity) the mark
    //size_t i = 0;

    if (IsForward())
    {
        nabu::RecordVector::iterator i = records.begin();

        if (inclusivity == eInclusive)
        {
            //for (; i < records.size(); i++)
            for (; i != records.end(); i++)
            {
                if (i->mTimeRange.first() > mark)
                    break;
            }
        }
        else
        {
            //for (; i < records.size(); i++)
            for (; i != records.end(); i++)
            {
                if (i->mTimeRange.first() >= mark)
                    break;
            }
        }

        // i can be begin() in the case of an inclusive match; otherwise, it is the
        // element after the first invalid record. It can't be begin() for an exclusive
        // match due to the Find stuff above.
        if (i != records.begin())
            i--;

        record = *i;
    }
    else // backwards
    {
        nabu::RecordVector::reverse_iterator i = records.rbegin();

        if (inclusivity == eInclusive)
        {
            //for (; i < records.size(); i++)
            for (; i != records.rend(); i++)
            {
                if (i->mTimeRange.first() > mark)
                    break;
            }
        }
        else
        {
            //for (; i < records.size(); i++)
            for (; i != records.rend(); i++)
            {
                if (i->mTimeRange.first() >= mark)
                    break;
            }
        }

        // i can be rbegin() in the case of an inclusive match; otherwise, it is the
        // element after the first invalid record. It can't be rbegin() for an exclusive
        // match due to the Find stuff above.
        if (i != records.rbegin())
            i--;

        record = *i;
    }


    return true;
}

bool
IOOperationImp::FetchFromJournal(const ColumnId& columnId, ReadImp* imp)
{
    DEBUG_LOCAL("IOOperationImp::FetchFromJournal() -- reading '%s'\n", columnId.string().c_str());

    // DEFENSIVE!  No journals on a tag
    if (!GetBranchImp())
        return false;

    Journal j = GetBranchImp()->GetJournal(columnId.string());
    if (!j)
        return false;

    cor::Time readStart = imp->mLastTimeRead;
    if (!readStart.valid())
        readStart = mTimeRange.first();

    if (readStart == mTimeRange.final())
        return false; // done

    if (imp->DataRemaining())
    {
        throw FatalException(mAccessImp->GetDatabase().GetUrl(),
                             "Read buffer is not empty (%ld of %ld) during FetchFromFile",
                             imp->mReadIndex,
                             imp->mReadBuffer.size());
    }
    imp->mReadBuffer.clear();
    imp->mReadIndex = 0;


    DEBUG_LOCAL("Reading from journal %ld to %ld\n",
                readStart.secondPortion(),
                mTimeRange.final().secondPortion());
    j->Read(cor::TimeRange(readStart, mTimeRange.final()), imp->mReadBuffer);

    if (!imp->mReadBuffer.empty())
    {
        DEBUG_LOCAL("Fetched %ld to %ld from journal\n",
                    imp->mReadBuffer.front().GetTime().secondPortion(),
                    imp->mReadBuffer.back().GetTime().secondPortion());
        imp->mLastTimeRead = imp->mReadBuffer.back().GetTime();
        return true;
    }

    return false;
}

MetaDataTable
IOOperationImp::GetHead()
{
    return mAccessImp->GetHead();
}

    
}
