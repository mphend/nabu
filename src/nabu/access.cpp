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
#include "label.h"

#define DEBUG 0
#define DEBUG_LOCAL(fmt, ...) \
            do { if (DEBUG) fprintf(stderr, fmt, __VA_ARGS__); } while (0)


namespace nabu {


/*Access::Access() :
    mType(eInvalid)
{}*/

Access::Access(std::shared_ptr<Label> label,
               const muuid::uuid& handle,
               AccessType type,
               const cor::BigNumberRange& timeRange) :
               mDatabase(label->getDatabase()),
               mLabel(label),
               mHandle(handle),
               mType(type),
               mTimeRange(timeRange),
               mMutex("Access"),
               mIsOpen(false)
{
    DEBUG_LOCAL("Access::Access() %s %s id %s\n", labelTypeToString(label->getType()).c_str(),
        label->getLiteral().c_str(), mHandle.string().c_str());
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


bool
Access::isBranch() const
{
    return mLabel->isBranch();
}

bool
Access::isTag() const
{
    return mLabel->isTag();
}

std::string
Access::getLabelName() const
{
    return mLabel->getLiteral();
}

Version
Access::getTagVersion() const
{
    if (!isTag())
        throw cor::Exception("Access::GetTagVersion() called on a non-tag object");
    return mLabel->getVersion();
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
