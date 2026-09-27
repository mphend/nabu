//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//

#include <stdarg.h>

#include <mcor/json_time.h>

#include "access.h"
#include "io_op.h"

#define DEBUG 0
#define DEBUG_LOCAL(fmt, ...) \
            do { if (DEBUG) fprintf(stderr, fmt, __VA_ARGS__); } while (0)


namespace nabu {


/*Access::Access() :
    mType(eInvalid)
{}*/

Access::Access(std::shared_ptr<Branch> branch,
               const muuid::uuid& handle,
               AccessType type,
               const cor::BigNumberRange& timeRange) :
               mDatabase(branch->getDatabase()),
               mBranch(branch),
               mHandle(handle),
               mType(type),
               mTimeRange(timeRange),
               mMutex("Access"),
               mIsOpen(false)
{
    DEBUG_LOCAL("Access::Access() branch %s id %s\n", branch->getLiteral().c_str(),
        mHandle.string().c_str());
}

Access::Access(TagPtr tag,
               const muuid::uuid& handle,
               const cor::BigNumberRange& timeRange) :
               mDatabase(tag->getDatabase()),
               mTag(tag),
               mType(eRead),
               mHandle(handle),
               mTimeRange(timeRange),
               mMutex("Access"),
               mIsOpen(false)
{
    DEBUG_LOCAL("Access::Access() tag %s id %s\n", tag->getLiteral().c_str(),
        mHandle.string().c_str());
}

Access::~Access()
{
    DEBUG_LOCAL("Access::~Access() %s\n", mHandle.string().c_str());
}


bool
Access::isRead() const
{
    return mType == eRead;
}

bool
Access::isWrite() const
{
    return mType == eWrite;
}

bool
Access::valid() const
{
    return mType != eInvalid;
}

muuid::uuid
Access::getHandle() const
{
    return mHandle;
}

void
Access::open(const char* format, ... )
{
    char buffer[4056]; // lame length assumption

    va_list args;
    va_start(args, format);
    vsnprintf(buffer, sizeof(buffer), format, args);
    va_end (args);

    while (!open(1))
    {
        printf("%s...\n", buffer);
    }
}

bool Access::isOpen() const {
    cor::ObjectLocker ol(mMutex, "IsOpen");
    return mIsOpen;
}

std::string
Access::getLabelName() const
{
    if (isBranch())
        return mBranch->getLiteral();
    else
        return mTag->getLiteral();
}

Version
Access::getTagVersion() const
{
    if (!isTag())
        throw cor::Exception("Access::GetTagVersion() called on a non-tag object");
    return mTag->getVersion();
}

void
Access::extents(const ColumnName& column, cor::BigNumberRange& timeRange)
{
    std::set<ColumnName> columnSet;
    columnSet.insert(column);

    WrittenColumnsMap wcm;
    extents(columnSet, wcm);

    timeRange = cor::BigNumberRange(); // invalid

    // wcm should hold, at most, a single timerange in the set, but be
    // safe against it not holding anything
    if (!wcm.empty())
    {
        if (!wcm[column].empty())
            timeRange = *(wcm[column].begin());
    }
}

SelectResult
Access::select(WrittenColumnsMap& writtenColumnsMap, int waitSeconds)
{
    return select(std::set<ColumnName>(), writtenColumnsMap, waitSeconds);
}

IOOperationPtr
AccessPtr::createIOOperation(const cor::BigNumberRange& timeRange,
                             IterationDirection direction)
{
    IOOperationPtr iop = operator->()->createIOOperation(timeRange, direction);
    iop->setAccessLifetime(*this);

    return iop;
}

}
