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
#include "exception.h"
#include "io_op_imp.h"
#include "leak_detector.h"

#include <cinttypes>

#include <mcor/profiler.h>

#define DEBUG 0
#define DEBUG_LOCAL(fmt, ...) \
            do { if (DEBUG) fprintf(stderr, fmt, __VA_ARGS__); } while (0)

namespace nabu {


/** class IOOperationImp implementation
 *
 */

IOOperationImp::IOOperationImp(DatabaseImp &database,
                               const cor::TimeRange &timeRange,
                               IterationDirection direction,
                               const muuid::uuid &handle,
                               AccessImp *accessImp) : IOOperation(timeRange, direction, handle),
                                                       mDataBase(database),
                                                       mAccessImp(accessImp),
                                                       mCalendarRange(timeRange),
                                                       mReadImpMutex("ReadImpMap"),
                                                       mWriteImpMutex("WriteImpMap") {
    // enforce that access must be open before operations can
    // reference it

    if (!mAccessImp->open(0))
        throw cor::Exception("IOOperation -- access is not open");

    // this verifies the timerange is within that of the access
    mAccessImp->addOperation(this);

    if (mAccessImp->isWrite())
        mIntent = mDataBase.getGarbage().newIntent();

    LeakDetector::get().increment("IOOperationImp");
}


IOOperationImp::~IOOperationImp() {
    //printf("IOOperationImp::~IOOperationImp %s\n", mHandle.string().c_str());
    LeakDetector::get().decrement("IOOperationImp");
    abort(); // discard anything not fully committed; normally empty

    try {
        mAccessImp->removeOperation(this);
    } catch (const cor::Exception &err) {
        printf("~IOOperation RemoveOperation() -- %s\n", err.what());
    }
}


IOOperationImp::ReadImp::ReadImp() : mMutex("ReadImp"),
                                     mReadPathValid(false),
                                     mLastTimeRead(cor::Time::eInvalid),
                                     mReadIndex(0),
                                     mLastRegion(NULL) {
    LeakDetector::get().increment("IOOperationImp::ReadImp");
}


IOOperationImp::ReadImp::~ReadImp() {
    LeakDetector::get().decrement("IOOperationImp::ReadImp");
}


// One head is used for the whole call, taken under a ReadGuard: the
// label's head can move on meanwhile, and the collector delete what the
// head this call took still uses -- the nodes on the way down to a leaf
// above all, which a writer replaces even when it writes elsewhere, and a
// leaf an admitted writer of a neighbouring range rewrites (a leaf can
// span both ranges, and fetchLastRecord() reaches outside this one).
// Between calls the label can move on; the next call takes its newest
// head.
void IOOperationImp::read(const ColumnName &columnName,
                     RecordVector &records,
                     size_t countIn,
                     BigNumber until) {
    records.clear();

    // default argument is positive inf (read until no more data is left) for forward
    // iteration. Rather than invent a "directionless infinite" type, translate +inf
    // to -inf for backwards iteration
    if ((mDirection == eIterateBackwards) && (until.isInfinite()))
        until = BigNumber::maxNegative();

    size_t count = countIn;

    // see if there is any such column
    AddressResolver resolver;
    if (!resolveColumn(columnName, resolver))
        return;

    cor::ObjectLocker ol(mReadImpMutex, "Read");
    ReadImp *imp = &mReadImpMap[columnName];
    imp->mAddressResolver = resolver;
    cor::ObjectLocker iol(imp->mMutex);
    ol.unlock();

    ReadGuard guard(mDataBase.getGarbage());
    MetaDataTable root = mAccessImp->getHead();

    Record r;
    // find any TRR that starts before this range but still overlaps
    // (first time only)
    // FetchLastRecord is iteration-direction aware, so 'last' is really
    // 'next' for a backwards-iterating IOP
    if (imp->mReadBuffer.empty() &&
        fetchLastRecord(root, columnName, resolver, mCalendarRange.first(), r, eExclusive)) {
        if (mDirection == eIterateForwards) {
            if ((r.mTimeRange.first() < BigNumber(mCalendarRange.first())) &&
                (r.mTimeRange.intersects(mCalendarRange))) {
                records.push_back(r);

                if (count != 0) {
                    if (count == 1)
                        return; // done
                    count--;
                }
                if (r.mTimeRange.final() >= until)
                    return; // done
            }
        } else // backwards iteration
        {
            if ((r.mTimeRange.final() > BigNumber(mCalendarRange.final())) &&
                (r.mTimeRange.intersects(mCalendarRange))) {
                records.push_back(r);

                if (count != 0) {
                    if (count == 1)
                        return; // done
                    count--;
                }
                if (r.mTimeRange.first() < until)
                    return; // done
            }
        }
    }
    readImpl(root, columnName, resolver, records, count, cor::Time(until));
}


// A column's resolver can't change while its label is open -- deleting
// the column needs the label's write lock, which excludes every open --
// so it is looked up in the head only on this IOOperation's first read
// of the column, and taken from that column's ReadImp after that. The
// head lookup is made without holding mReadImpMutex.
bool IOOperationImp::resolveColumn(const ColumnName &columnName, AddressResolver &resolver) {
    {
        cor::ObjectLocker ol(mReadImpMutex, "resolveColumn");
        ReadImpMap::const_iterator i = mReadImpMap.find(columnName);
        if (i != mReadImpMap.end()) {
            resolver = i->second.mAddressResolver;
            return true;
        }
    }
    return getLabelState()->resolveColumn(columnName, resolver, nullptr, false);
}


void IOOperationImp::readImpl(const MetaDataTable &root,
                         const ColumnName &columnName, const AddressResolver &resolver,
                         RecordVector &records,
                         size_t count,
                         cor::Time until) {

    DEBUG_LOCAL("IOOperationImp::ReadImpl() -- reading up to %zu from '%s' until %s\n",
                count,
                columnName.getLiteral().c_str(),
                until.print().c_str());

    // imp mutex must be held during this function

    ReadImp *imp = &mReadImpMap[columnName];
    imp->mAddressResolver = resolver;

    // Initialize path to point to beginning (or end, if iterating backwards) of time range,
    // first time only
    if (!imp->mReadPathValid) {
        ChunkRow begin;
        if (!root->rootFind(mDataBase, begin, columnName, resolver, mDirection,
                            mDirection == eIterateForwards ? mCalendarRange.first() : mCalendarRange.final())) {
            if (mDirection == eIterateForwards) {
                DEBUG_LOCAL("IOOperationImp::ReadImpl() -- Could find no data at or before %s\n",
                            mCalendarRange.first().print().c_str());
            } else {
                DEBUG_LOCAL("IOOperationImp::ReadImpl() -- Could find no data at or after %s\n",
                            mCalendarRange.final().print().c_str());
            }
            // note we leave mReadPathValid == false here deliberately; the path
            // is not valid, because nothing was there
            return;
        }
        // if this is past the access range, it is not readable for this IOP
        // XXX exclusive
        if (isForward()) {
            if (cor::TimeRange(resolver.reconstruct(0, begin)).first() > mCalendarRange.final()) {
                DEBUG_LOCAL("IOOperationImp::ReadImpl() -- First data at %s is after IOP, beginning at %s\n",
                            cor::TimeRange(resolver.reconstruct(0, begin)).first().print().c_str(),
                            mCalendarRange.final().print().c_str());
                return;
            }
        } else {
            if (cor::TimeRange(resolver.reconstruct(0, begin)).final() <= mCalendarRange.first()) {
                DEBUG_LOCAL(
                    "IOOperationImp::ReadImpl() -- First data at %s is before backwards-iterating IOP, beginning at %s\n",
                    cor::TimeRange(resolver.reconstruct(0, begin)).first().print().c_str(),
                    mCalendarRange.first().print().c_str());
                return;
            }
        }
        imp->mReadTimePath = begin;
        imp->mReadPathValid = true;
    }

    size_t n = 0;
    while ((count == 0) || n < count) {
        Record r;
        if (imp->dataRemaining() == 0) {
            if (!fetchFromFile(root, columnName, resolver, imp)) {
                if (isBackward() || !fetchFromJournal(columnName, resolver, imp)) {
                    break; // no more data
                }
            }
        }

        // read next record, but only advance index if we intend to keep it
        r = imp->mReadBuffer[imp->mReadIndex];
        if (isForward()) {
            if ((r.getTime() > BigNumber(until)) || (r.getTime() > BigNumber(mCalendarRange.final())))
                break; // past the 'until' marker or end of IO range; the read is done
        } else // backwards
        {
            //printf("ReadImpl -- final time record read is at %s\n", r.getTime().print().c_str());
            //printf("mCalendarRange = %s, until = %s\n", mCalendarRange.print().c_str(), until.print().c_str());
            if ((r.getTime() < BigNumber(until)) || (r.getTime() < BigNumber(mCalendarRange.first())))
                break; // past the 'until' marker or end of IO range; the read is done
        }
        imp->mReadIndex++;

        // if record is before the time range for the read, skip it
        if (isForward()) {
            if (BigNumber(mCalendarRange.first()) > r.getTime())
                continue;
        } else // backwards
        {
            if (BigNumber(mCalendarRange.final()) < r.getTime())
                continue;
        }

        records.push_back(r);

        n++;
    }
    DEBUG_LOCAL("IOOperationImp::ReadImpl() -- Read %zu records\n", records.size());
}


bool IOOperationImp::readSeek(const ColumnName &columnName,
                         const BigNumber &whenceIn) {
    cor::Time whence(whenceIn);
    DEBUG_LOCAL("IOOperationImp::ReadSeek() -- seeking %s to %s%s\n",
                columnName.getLiteral().c_str(),
                whence.print().c_str(),
                mDirection == eIterateBackwards ? " (backwards)" : "");

    if (!mCalendarRange.in(whence)) {
        throw cor::Exception("IOOperationImp : ReadSeek attempted to seek out of range");
    }

    // see if there is any such column
    AddressResolver resolver;
    if (!resolveColumn(columnName, resolver))
        return false;

    cor::ObjectLocker ol(mReadImpMutex, "ReadSeek");
    ReadImp *imp = &mReadImpMap[columnName];
    imp->mAddressResolver = resolver;
    cor::ObjectLocker iol(imp->mMutex);
    ol.unlock();

    imp->mReadBuffer.clear();
    imp->mReadIndex = 0;
    imp->mReadTimePath = resolver.resolveRow(0, whence);

    // one head for the whole call -- see read()
    ReadGuard guard(mDataBase.getGarbage());
    MetaDataTable root = mAccessImp->getHead();
    Version version = root->lookupVersion(mDataBase, columnName, resolver, imp->mReadTimePath);
    bool b = false;
    if (version.invalid()) {
        // no data at whence; look for next data
        if (root->rootAdvance(mDataBase, imp->mReadTimePath, columnName, resolver, mDirection)) {
            b = fetchFromFile(root, columnName, resolver, imp);
        } else {
            // out of data, will return false below, and should clear the
            // read path to indicate no more data can be read subsequently
            imp->mReadTimePath.clear();
        }
    } else {
        b = fetchFromFile(root, columnName, resolver, imp);
    }

    // depending on direction, either drop all data up to or after whence
    if (b) {
        if (mDirection == eIterateForwards) {
            size_t i = 0;
            for (; i < imp->mReadBuffer.size(); i++) {
                const Record &r = imp->mReadBuffer[i];
                if (r.getTime() < whenceIn) {
                    imp->mReadIndex++;
                } else
                    break;
            }

            b = (i != imp->mReadBuffer.size());
        } else {
            size_t i = 0;
            for (; i < imp->mReadBuffer.size(); i++) {
                const Record &r = imp->mReadBuffer[i];
                if (r.getTime() > whenceIn) {
                    imp->mReadIndex++;
                } else
                    break;
            }

            b = (i != imp->mReadBuffer.size());
        }
    }

    if (b)
        imp->mReadPathValid = true;

    return b;
}


std::string IOOperationImp::print() const {
    std::string s = mHandle.string() + "  " + mCalendarRange.print();
    if (isForward())
        s += "\n";
    else
        s += " (backwards)\n";

    {
        cor::ObjectLocker ol(mReadImpMutex, "Print");
        if (mReadImpMap.empty())
            s += "  no reads\n";
        else
            s += "reads:\n";
        std::map<ColumnName, ReadImp>::const_iterator i = mReadImpMap.begin();
        for (; i != mReadImpMap.end(); i++) {
            s += "   " + i->first.getLiteral() + "\n";
        }
    }

    {
        cor::ObjectLocker ol(mWriteImpMutex);
        if (mWriteImpMap.empty())
            s += "  no writes\n";
        else
            s += "writes:\n";
        std::map<ColumnName, WriteImp>::const_iterator i = mWriteImpMap.begin();
        for (; i != mWriteImpMap.end(); i++) {
            s += "   " + i->first.getLiteral() + "\n";
        }
    }

    return s;
}


bool IOOperationImp::fetchFromFile(const MetaDataTable &root,
                                   const ColumnName &columnName, const AddressResolver &resolver, ReadImp *imp) {

    DEBUG_LOCAL("IOOperationImp::FetchFromFile() -- reading '%s'\n", columnName.getLiteral().c_str());
    Context ctx("FetchFromFile %s", columnName.getLiteral().c_str());
    // end of data
    if (imp->mReadTimePath.empty()) {
        return false;
    }

    const ChunkRow fetchTimePath = imp->mReadTimePath;
    const cor::TimeRange fetchTr = cor::TimeRange(resolver.reconstruct(0, fetchTimePath));
    //printf("FetchFromFile: %s fetchTimePath = %s\n", column.getLiteral().c_str(), fetchTr.print().c_str());

    // do not read anything at all if this is already out of range; this will be
    // the case when file boundaries fall on top of range boundaries
    if (isForward() && (fetchTr.first() > mCalendarRange.final())) {
        return false;
    }
    if (isBackward() && (fetchTr.final() < mCalendarRange.first())) {
        return false;
    }

    //ColumnInfo columnInfo = mDataBase.getColumnInfo(columnName, resolver);

    Version version = root->lookupVersion(mDataBase, columnName, resolver, fetchTimePath);

    // DEFENSIVE
    if (version.invalid()) {
        throw FatalException(mAccessImp->getDatabase().getUrl(),
                             "IOOperationImp::FetchFromFile() -- %s tried to read non-existent data at %s:%s",
                             mHandle.string().c_str(),
                             columnName.getLiteral().c_str(),
                             fetchTimePath.getLiteral().c_str());
    }

    std::string fileName = mDataBase.getFileNamer().nameOf(NodeAddress(fetchTimePath, version), FileType::eData);

    DEBUG_LOCAL("IOOperationImp::FetchFromFile() -- reading from file '%s'\n", fileName.c_str());


    // DEFENSIVE
    if (imp->dataRemaining()) {
        throw FatalException(mAccessImp->getDatabase().getUrl(),
                             "Read buffer is not empty (%ld of %ld) during FetchFromFile",
                             imp->mReadIndex,
                             imp->mReadBuffer.size());
    }
    imp->mReadBuffer.clear();
    imp->mReadIndex = 0;
    DataFile dataFile(fileName);
    dataFile.read(imp->mReadBuffer, mDirection);
    if (!imp->mReadBuffer.empty()) {
        imp->mLastTimeRead = imp->mReadBuffer.back().getTime();
    } else {
        // SANITY
        throw cor::Exception("IOperationImp::FetchFromFile() -- read empty data file '%s'\n", fileName.c_str());
    }

    //printf("\n\nCalling Next...\n");
    root->rootAdvance(mDataBase, imp->mReadTimePath, columnName, resolver, mDirection);

    //printf("Timepath after advancing: %s\n", imp->mReadTimePath.getLiteral().c_str());

    return true;
}


void IOOperationImp::fetchAllInFile(const MetaDataTable &root,
                                    const ColumnName &columnName, const AddressResolver &resolver,
                               const ChunkRow &timePath,
                               RecordVector &records) {

    DEBUG_LOCAL("IOOperationImp::FetchAllInFile() -- '%s' %s\n",
                columnName.getLiteral().c_str(),
                timePath.getLiteral().c_str());

    records.clear();

    Version version = root->lookupVersion(mDataBase, columnName, resolver, timePath);
    if (!version.valid()) {
        //printf("No data file for %s:%s\n", column.getLiteral().c_str(), timePath.getLiteral().c_str());
        return; // no data file
    }

    std::string fileName = mDataBase.getFileNamer().nameOf(NodeAddress(timePath, version), FileType::eData);
    //printf("Reading all data from file %s\n", fileName.c_str());
    DataFile dataFile(fileName);
    dataFile.read(records, mDirection);
}


bool IOOperationImp::fetchLastRecord(const MetaDataTable &root,
                                     const ColumnName &columnName, const AddressResolver &resolver,
                                const cor::Time &mark,
                                nabu::Record &record,
                                Inclusivity inclusivity) {

    DEBUG_LOCAL("IOOperationImp::FetchLastRecord -- column %s, before or at %s\n",
                columnName.getLiteral().c_str(),
                mark.print().c_str());

    ChunkRow timePath;
    if (!root->rootFind(mDataBase, timePath, columnName, resolver, OppositeIteration(), mark)) {
        //printf("No TRRs in %s at %s\n", column.getLiteral().c_str(), mark.print().c_str());
        return false; // no TRRs within this time range
    }

    // if exclusive, then if this is not 'before' then advance (backwards) one
    if (inclusivity == eExclusive) {
        if (cor::TimeRange(resolver.reconstruct(0, timePath)).first() == mark) {
            if (!root->rootAdvance(mDataBase, timePath, columnName, resolver, OppositeIteration()))
                return false;
        }
    }

    // timePath points to final block of records in this time range
    RecordVector records;
    fetchAllInFile(root, columnName, resolver, timePath, records);

    // SANITY
    if (records.empty()) {
        throw FatalException(mAccessImp->getDatabase().getUrl(),
                             "IOOperationImp::FetchLastRecord -- records are empty at %s:%s",
                             columnName.getLiteral().c_str(),
                             timePath.getLiteral().c_str());
    }

    // find last record that is < or <= (depending on Inclusivity) the mark
    //size_t i = 0;

    if (isForward()) {
        nabu::RecordVector::iterator i = records.begin();

        if (inclusivity == eInclusive) {
            //for (; i < records.size(); i++)
            for (; i != records.end(); i++) {
                if (cor::Time(i->mTimeRange.first()) > mark)
                    break;
            }
        } else {
            //for (; i < records.size(); i++)
            for (; i != records.end(); i++) {
                if (cor::Time(i->mTimeRange.first()) >= mark)
                    break;
            }
        }

        // i can be begin() in the case of an inclusive match; otherwise, it is the
        // element after the first invalid record. It can't be begin() for an exclusive
        // match due to the Find stuff above.
        if (i != records.begin())
            i--;

        record = *i;
    } else // backwards
    {
        nabu::RecordVector::reverse_iterator i = records.rbegin();

        if (inclusivity == eInclusive) {
            //for (; i < records.size(); i++)
            for (; i != records.rend(); i++) {
                if (cor::Time(i->mTimeRange.first()) > mark)
                    break;
            }
        } else {
            //for (; i < records.size(); i++)
            for (; i != records.rend(); i++) {
                if (cor::Time(i->mTimeRange.first()) >= mark)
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


bool IOOperationImp::fetchFromJournal(const ColumnName &columnName, const AddressResolver &resolver, ReadImp *imp) {

    DEBUG_LOCAL("IOOperationImp::FetchFromJournal() -- reading '%s'\n", columnName.getLiteral().c_str());

    // DEFENSIVE!  No journals on a tag
    if (!getLabelState())
        return false;

    Journal j = getLabelState()->getJournal(columnName);
    if (!j)
        return false;

    cor::Time readStart = imp->mLastTimeRead;
    if (!readStart.valid())
        readStart = mCalendarRange.first();

    if (readStart == mCalendarRange.final())
        return false; // done

    if (imp->dataRemaining()) {
        throw FatalException(mAccessImp->getDatabase().getUrl(),
                             "Read buffer is not empty (%ld of %ld) during FetchFromFile",
                             imp->mReadIndex,
                             imp->mReadBuffer.size());
    }
    imp->mReadBuffer.clear();
    imp->mReadIndex = 0;


    DEBUG_LOCAL("Reading from journal %" PRId64 " to %" PRId64 "\n",
                readStart.secondPortion(),
                mCalendarRange.final().secondPortion());
    j->read(cor::TimeRange(readStart, mCalendarRange.final()), imp->mReadBuffer);

    if (!imp->mReadBuffer.empty()) {
        DEBUG_LOCAL("Fetched %" PRId64 " to %" PRId64 " from journal\n",
                    imp->mReadBuffer.front().getTime().integerPart(),
                    imp->mReadBuffer.back().getTime().integerPart());
        imp->mLastTimeRead = imp->mReadBuffer.back().getTime();
        return true;
    }

    return false;
}


}
