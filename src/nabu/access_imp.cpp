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
#include "branch.h"
#include "io_op_imp.h"
#include "leak_detector.h"
#include "nabu_client/access.h"

#define DEBUG 0
#define DEBUG_LOCAL(fmt, ...) \
            do { if (DEBUG) fprintf(stderr, fmt, __VA_ARGS__); } while (0)

namespace nabu {
AccessImp::AccessImp(std::shared_ptr<BranchImp> branchImp,
                     const muuid::uuid &handle,
                     AccessType type,
                     const cor::BigNumberRange &timeRange) : Access(branchImp, handle, type, timeRange),
                                                        mBranchImp(branchImp),
                                                        mIsInternal(false),
                                                        mColumnTable(branchImp.get()) {
    DEBUG_LOCAL("AccessImp::AccessImp() %s on branch %s\n", mHandle.string().c_str(), mBranchImp->getLiteral().c_str());
    // DEFENSIVE!
    if (!mBranchImp)
        throw cor::Exception("AccessImp::AccessImp() -- BranchImp is null");

    mBranchImp->getAccessTable().addAccess(this);
    mBranchImp->getColumnTable(mColumnTable);
    LeakDetector::get().increment("Access");
}


AccessImp::AccessImp(std::shared_ptr<BranchImp> branchImp, const muuid::uuid &handle) : Access(branchImp, handle,
        eWrite, cor::BigNumberRange::infinity()),
    mBranchImp(branchImp),
    mIsInternal(true),
    mColumnTable(branchImp.get()) {
    DEBUG_LOCAL("AccessImp::AccessImp() %s on branch %s\n", mHandle.string().c_str(), mBranchImp->getLiteral().c_str());
    // DEFENSIVE!
    if (!mBranchImp)
        throw cor::Exception("AccessImp::AccessImp() -- BranchImp is null");
    // note comments in header about not copying access table here
    mIsOpen = true;
    LeakDetector::get().increment("Access");
}


AccessImp::AccessImp(TagImpPtr tagImp,
                     const muuid::uuid &handle,
                     const cor::BigNumberRange &timeRange) : Access(tagImp, handle, timeRange),
                                                        mTagImp(tagImp),
                                                        mIsInternal(false),
                                                        mColumnTable(NULL) {
    DEBUG_LOCAL("AccessImp::AccessImp() %s on tag %s\n", mHandle.string().c_str(), mTagImp->getLiteral().c_str());
    // DEFENSIVE!
    if (!mTagImp)
        throw cor::Exception("AccessImp::AccessImp() -- TagImp is null");

    mTagImp->getColumns(mColumnTable);
    LeakDetector::get().increment("Access");
}


AccessImp::~AccessImp() {
    DEBUG_LOCAL("~AccessImp() %s (%s)\n", mHandle.string().c_str(),
                mBranchImp ? ("Branch " + mBranchImp->getLiteral()).c_str() :
                ("Tag " + mTagImp->getLiteral()).c_str());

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

    if (mBranchImp) {
        if (!mIsOpen) {
            mIsOpen = mBranchImp->getAccessTable().ready(this, waitSeconds);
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

    if (mBranchImp && !mIsInternal) {
        mBranchImp->getAccessTable().removeAccess(this);
    }

    mIsOpen = false;
}


SelectResult AccessImp::select(const std::set<ColumnName> &selectColumns,
                  WrittenColumnsMap &writtenColumnsMap,
                  int waitSeconds) {
    DEBUG_LOCAL("AccessImp::Select()%s\n", "");

    // can't select on a tag since no write will occur
    if (mTagImp)
        throw cor::Exception("AccessImp::Select() : cannot Select on a tag");

    if (!isOpen()) {
        throw cor::Exception("AccessImp::Select() - access is not open");
    }

    AccessTable &at = mBranchImp->getAccessTable();
    SelectResult r = at.select(this, selectColumns, writtenColumnsMap, waitSeconds);
    return r;
}


bool AccessImp::abortSelect() {
    DEBUG_LOCAL("AccessImp::AbortSelect()%s\n", "");

    if (mTagImp)
        return false; // no Select aborted

    AccessTable &at = mBranchImp->getAccessTable();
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
            if (mBranchImp)
                tr = mBranchImp->extents(allColumns[i], nabu::Branch::eReadable);
            else {
                ColumnPtr columnPtr = getColumn(allColumns[i]);
                tr = mTagImp->getHead()->rootWriteExtents(mDatabase.getImp(), columnPtr->getId(),
                                                          columnPtr->getAddressResolver());
            }
            wcm[allColumns[i].getLiteral()].insert(tr);
        }

        return;
    }

    std::set<ColumnName>::const_iterator i = selectColumns.begin();
    for (; i != selectColumns.end(); i++) {
        if (mBranchImp)
            wcm[*i].insert(mBranchImp->extents(*i, Branch::eReadable).intersection(mTimeRange));
        else {
            ColumnPtr columnPtr = getColumn(*i);
            wcm[*i].insert(mTagImp->getHead()->rootWriteExtents(mDatabase.getImp(),
                                                                 columnPtr->getId(),
                                                                 columnPtr->getAddressResolver()).intersection(mTimeRange));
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
    if (mTagImp)
        return mTagImp->getHead();
    return mBranchImp->getHead();
}


ColumnPtr AccessImp::getColumn(const ColumnName &columnName) {
    cor::ObjectLocker ol(mMutex, "getColumn");
    auto i = mColumnTable.find(columnName);
    return i == mColumnTable.end() ? ColumnPtr() : i->second;
}


ColumnPtr AccessImp::openColumn(const ColumnName &columnName, const AddressResolver *templateResolver) {
    DEBUG_LOCAL("AccessImp::openColumn %s\n", columnName.getLiteral().c_str());
    cor::ObjectLocker ol(mMutex, "openColumn");
    // if columnName does not exist here, it is new; add it to branch
    if (mColumnTable.find(columnName) == mColumnTable.end()) {
        // DEFENSIVE
        if (!mBranchImp)
            throw FatalException(cor::Url(), "AccessImp::openColumn -- No branch");
        mColumnTable[columnName] = mBranchImp->openColumn(columnName, templateResolver);
    }
    return mColumnTable[columnName];
}


DatabaseImp &
AccessImp::getDatabase() const {
    if (mBranchImp)
        return mBranchImp->getDatabaseImp();
    return *mTagImp->getDatabaseImp();
}


std::ostream &
operator<<(std::ostream &os, const AccessImp &a) {
    os << a.print();
    return os;
}
}
