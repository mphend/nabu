//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//

#include <mcor/json_time.h>

#include "access_imp.h"
#include "database.h"
#include "database_imp.h"
#include "label_imp.h"
#include "io_op_imp.h"
#include "leak_detector.h"
#include "nabu_client/access.h"

#define DEBUG 0
#define DEBUG_LOCAL(fmt, ...) \
            do { if (DEBUG) fprintf(stderr, fmt, __VA_ARGS__); } while (0)

namespace nabu {
AccessImp::AccessImp(std::shared_ptr<LabelImp> labelImp,
                     const muuid::uuid &handle,
                     AccessType type,
                     const cor::BigNumberRange &timeRange) : Access(labelImp, handle, type, timeRange),
                                                        mLabelImp(labelImp),
                                                        mIsInternal(false),
                                                        mColumnTable(labelImp.get()) {
    DEBUG_LOCAL("AccessImp::AccessImp() %s on %s %s\n", mHandle.string().c_str(),
                labelTypeToString(labelImp->getType()).c_str(), mLabelImp->getLiteral().c_str());
    // DEFENSIVE!
    if (!mLabelImp)
        throw cor::Exception("AccessImp::AccessImp() -- LabelImp is null");
    if (labelImp->isTag() && (type != eRead))
        throw cor::Exception("AccessImp::AccessImp() -- a tag access must be read-only");

    // held for this Access's whole open lifetime (released in close()) --
    // see the M5 writeup in the rearch plan. 0 == block indefinitely; in
    // practice this only ever contends against a concurrent delete that
    // is still draining other, earlier accesses, which clears quickly.
    mLabelImp->getExistenceLock().readLock(0);
    mHoldsExistenceLock = true;

    // re-check after acquiring the lock: a delete that marked this label
    // deleted and started draining *after* the caller's own by-name
    // lookup (DatabaseImp::getBranchImp()/getTagImp()) found it, but
    // *before* the readLock() above, could have been granted its
    // writeLock() first (rwlock reader/writer ordering between two brand
    // new, simultaneous requests is unspecified) and already completed --
    // in which case this Access lost the race and must not proceed.
    if (mLabelImp->isDeleted()) {
        mLabelImp->getExistenceLock().unlock();
        mHoldsExistenceLock = false;
        throw cor::Exception("AccessImp::AccessImp() -- label '%s' was deleted", mLabelImp->getLiteral().c_str());
    }

    if (labelImp->isBranch())
        mLabelImp->getAccessTable().addAccess(this);
    mLabelImp->getColumns(mColumnTable);
    LeakDetector::get().increment("Access");
}


AccessImp::AccessImp(std::shared_ptr<LabelImp> labelImp, const muuid::uuid &handle) : Access(labelImp, handle,
        eWrite, cor::BigNumberRange::infinity()),
    mLabelImp(labelImp),
    mIsInternal(true),
    mColumnTable(labelImp.get()) {
    DEBUG_LOCAL("AccessImp::AccessImp() %s on branch %s\n", mHandle.string().c_str(), mLabelImp->getLiteral().c_str());
    // DEFENSIVE!
    if (!mLabelImp)
        throw cor::Exception("AccessImp::AccessImp() -- LabelImp is null");
    // note comments in header about not copying access table here
    mIsOpen = true;
    LeakDetector::get().increment("Access");
}


AccessImp::~AccessImp() {
    DEBUG_LOCAL("~AccessImp() %s (%s %s)\n", mHandle.string().c_str(),
                labelTypeToString(mLabelImp->getType()).c_str(), mLabelImp->getLiteral().c_str());

    close();

    // this does not actually enable GC unless it is the final access out
    enableGarbageCollection();
    LeakDetector::get().decrement("Access");
}


void AccessImp::addOperation(IOOperationImp *iop) {
    DEBUG_LOCAL("AccessImp::AddOperation %s\n", iop->getHandle().string().c_str());
    cor::ObjectLocker ol(mMutex);

    // verify time range of IOP
    if (!iop->getTimeRange().within(mTimeRange)) {
        throw cor::Exception(
            "Access::AddOperation() -- IOOperation time range (%s) extends outside that of access (%s)",
            iop->getTimeRange().print().c_str(),
            mTimeRange.print().c_str());
    }

    // DEFENSIVE
    if (mIOOperations.find(iop->getHandle()) != mIOOperations.end()) {
        throw cor::Exception("AccessImp::AddOperation() -- IOP has already been added");
    }

    mIOOperations[iop->getHandle()] = iop;
}


void AccessImp::removeOperation(IOOperationImp *iop) {
    DEBUG_LOCAL("AccessImp::RemoveOperation %s\n", iop->getHandle().string().c_str());
    cor::ObjectLocker ol(mMutex);

    IOOperationMap::iterator i = mIOOperations.find(iop->getHandle());

    // DEFENSIVE
    if (i == mIOOperations.end()) {
        printf("\n\n\n!!!!!!!!!!!!!!!!!!!!!!!\n\nAccessImp::RemoveOperation() -- IOP '%s' not found\n\n\n",
               iop->getHandle().string().c_str());
        throw cor::Exception("AccessImp::RemoveOperation() -- IOP '%s' not found\n",
                             iop->getHandle().string().c_str());
    }

    WrittenColumnsMap wcm;
    cor::TimeRange wtr;

    iop->getWrittenColumns(wcm, wtr);
    mWrittenColumnsMap.merge(wcm);
    if (!wtr.valid()) {
        wtr = mWrittenTimeRange;
    } else {
        mWrittenTimeRange = mWrittenTimeRange.superUnion(wtr);
    }
    /*printf("RemoveOperation() -- %s Access %s has %ld written columns\n",
           mType == eWrite ? "Write" : "Read",
           getHandle().string().c_str(),
           mWrittenColumnsMap.size());*/

    mIOOperations.erase(i);
}


std::string AccessImp::print() const {
    cor::ObjectLocker ol(mMutex);

    std::string type = mType == eRead ? "Read" : mType == eWrite ? "Write" : "Invalid";
    return mHandle.string() + " : " + type + " " + mTimeRange.print();
}


const WrittenColumnsMap& AccessImp::getWrittenColumns(cor::TimeRange &extents) const {
    cor::ObjectLocker ol(mMutex);
    extents = mWrittenTimeRange;
    return mWrittenColumnsMap;
}


IOOperationPtr AccessImp::createIOOperation(const cor::BigNumberRange &timeRange, IterationDirection direction) {
    DEBUG_LOCAL("AccessImp::CreateIOOperation %s\n", timeRange.print().c_str());

    if (!isOpen())
        throw cor::Exception("CreateIOOperation -- access is not open");

    IOOperationImpPtr iop(new IOOperationImp(mDatabase.getImp(),
                                             timeRange,
                                             direction,
                                             muuid::uuid::random(),
                                             this));

    return iop;
}


bool AccessImp::open(int waitSeconds) {
    DEBUG_LOCAL("AccessImp::open() -- timeout is %jd seconds\n", (intmax_t)waitSeconds);
    cor::ObjectLocker ol(mMutex);

    if (mLabelImp->isBranch()) {
        if (!mIsOpen) {
            mIsOpen = mLabelImp->getAccessTable().ready(this, waitSeconds);
        }
    } else {
        mIsOpen = true; // access of a tag
    }

    return mIsOpen;
}


void AccessImp::close() {
    DEBUG_LOCAL("AccessImp::Close%s\n", "");
    cor::ObjectLocker ol(mMutex);

    // DEFENSIVE
    if (!mIOOperations.empty()) {
        printf("AccessImp::Close() : not empty\n");
        printf("   Access: %s\n", print().c_str());
        printf("IOs:\n");
        IOOperationMap::const_iterator i = mIOOperations.begin();
        for (; i != mIOOperations.end(); i++) {
            printf("%s\n", i->second->print().c_str());
        }

        throw cor::Exception("~AccessImp : not empty");
    }

    if (mLabelImp->isBranch() && !mIsInternal) {
        mLabelImp->getAccessTable().removeAccess(this);
    }

    // idempotent: close() is called by both the explicit caller and the
    // destructor
    if (mHoldsExistenceLock) {
        mLabelImp->getExistenceLock().unlock();
        mHoldsExistenceLock = false;
    }

    mIsOpen = false;
}


SelectResult AccessImp::select(const std::set<ColumnName> &selectColumns,
                  WrittenColumnsMap &writtenColumnsMap,
                  int waitSeconds) {
    DEBUG_LOCAL("AccessImp::Select()%s\n", "");

    // can't select on a tag since no write will occur
    if (mLabelImp->isTag())
        throw cor::Exception("AccessImp::Select() : cannot Select on a tag");

    if (!isOpen()) {
        throw cor::Exception("AccessImp::Select() - access is not open");
    }

    AccessTable &at = mLabelImp->getAccessTable();
    SelectResult r = at.select(this, selectColumns, writtenColumnsMap, waitSeconds);
    return r;
}


bool AccessImp::abortSelect() {
    DEBUG_LOCAL("AccessImp::AbortSelect()%s\n", "");

    if (mLabelImp->isTag())
        return false; // no Select aborted

    AccessTable &at = mLabelImp->getAccessTable();
    return at.abortSelect(this);
}


void AccessImp::getColumns(const ColumnName &column, std::vector<ColumnName> &columns) {
    try {
        DEBUG_LOCAL("AccessImp::getColumns %s\n", column.getLiteral().c_str());

        columns.clear();
        cor::ObjectLocker ol(mMutex, "getColumns");
        columns.resize(mColumnTable.size());
        size_t ii = 0;
        for (auto i = mColumnTable.begin(); i != mColumnTable.end(); ++i, ii++) {
            columns[ii] = i->first;
        }
    } catch (cor::Exception &err) {
        err.setWhat("AccessImp::getColumns() -- %s", err.what());
        throw err;
    }
}


bool AccessImp::hasColumn(const nabu::ColumnName &column) {
    try {
        DEBUG_LOCAL("AccessImp::HasColumn %s\n", column.getLiteral().c_str());

        cor::ObjectLocker ol(mMutex, "HasColumn");
        return mColumnTable.find(column) != mColumnTable.end();
    } catch (cor::Exception &err) {
        err.setWhat("AccessImp::HasColumn() -- %s", err.what());
        throw err;
    }
}


void AccessImp::extents(const std::set<ColumnName> &selectColumns, WrittenColumnsMap &wcm) {
    DEBUG_LOCAL("AccessImp::Extents()%s\n", "");
    cor::ObjectLocker ol(mMutex);
    wcm.clear();

    // look at each column, and put a single entry into the wcm that is the
    // total extent of the data that exists. Limit this to the time range of
    // this access.
    // Since data is not actually being written, there is no meaning to the set
    // of timeranges as demarcation of write operations.

    // if selectColumns is empty, then get all columns
    if (selectColumns.empty()) {
        std::vector<nabu::ColumnName> allColumns;
        getColumns(nabu::ColumnName(), allColumns);

        for (size_t i = 0; i < allColumns.size(); i++) {
            cor::TimeRange tr;
            if (mLabelImp->isBranch())
                tr = mLabelImp->extents(allColumns[i], nabu::Label::eReadable);
            else {
                ColumnPtr columnPtr = getColumn(allColumns[i]);
                tr = mLabelImp->getHead()->rootWriteExtents(mDatabase.getImp(), *columnPtr);
            }
            wcm[allColumns[i].getLiteral()].insert(tr);
        }

        return;
    }

    std::set<ColumnName>::const_iterator i = selectColumns.begin();
    for (; i != selectColumns.end(); i++) {
        if (mLabelImp->isBranch())
            wcm[*i].insert(mLabelImp->extents(*i, Label::eReadable).intersection(mTimeRange));
        else {
            ColumnPtr columnPtr = getColumn(*i);
            wcm[*i].insert(mLabelImp->getHead()->rootWriteExtents(mDatabase.getImp(), *columnPtr).intersection(mTimeRange));
        }
    }
}


void AccessImp::tick() {
}


void AccessImp::disableGarbageCollection() {
    mDatabase.getImp().getGarbage().lock(mHandle.string());
}


void AccessImp::enableGarbageCollection() {
    mDatabase.getImp().getGarbage().unlock(mHandle.string());
}


void AccessImp::getChildKeys(std::set<std::string> &keys) {
    cor::ObjectLocker ol(mMutex);
    IOOperationMap::const_iterator i = mIOOperations.begin();
    for (; i != mIOOperations.end(); i++)
        keys.insert(i->first.string());
}


MetaDataTable AccessImp::getHead() const {
    return mLabelImp->getHead();
}


ColumnPtr AccessImp::getColumn(const ColumnName &columnName) {
    cor::ObjectLocker ol(mMutex, "getColumn");
    auto i = mColumnTable.find(columnName);
    return i == mColumnTable.end() ? ColumnPtr() : i->second;
}


ColumnPtr AccessImp::openColumn(const ColumnName &columnName, const AddressResolver *templateResolver) {
    DEBUG_LOCAL("AccessImp::openColumn %s\n", columnName.getLiteral().c_str());
    cor::ObjectLocker ol(mMutex, "openColumn");
    // if columnName does not exist here, it is new; add it to the branch
    if (mColumnTable.find(columnName) == mColumnTable.end()) {
        // DEFENSIVE
        if (!mLabelImp->isBranch())
            throw FatalException(cor::Url(), "AccessImp::openColumn -- No branch");
        mColumnTable[columnName] = mLabelImp->openColumn(columnName, templateResolver);
    }
    return mColumnTable[columnName];
}


DatabaseImp &
AccessImp::getDatabase() const {
    return mLabelImp->getDatabaseImp();
}


std::ostream &
operator<<(std::ostream &os, const AccessImp &a) {
    os << a.print();
    return os;
}
}
