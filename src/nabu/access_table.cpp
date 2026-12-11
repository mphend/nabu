//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//
//

#include "access_imp.h"
#include "access_table.h"
#include "database_imp.h"
#include "exception.h"

#define DEBUG 0
#define DEBUG_LOCAL(fmt, ...) \
            do { if (DEBUG) fprintf(stderr, fmt, __VA_ARGS__); } while (0)

// these are mutually exclusive policies, but split out for readability
//#define READ_WRITE_POLICY
#define WRITE_MUTEX_POLICY

namespace nabu {

/** class AccessStateImp : the 'value' type of access tracking
 *
 */
class AccessStateImp
{
public:
    enum State { ePending, eActive, eInvalid };

    std::set<ColumnName> mSelectColumns;
    WrittenColumnsMap mWrittenColumnMap;
    const muuid::uuid mHandle;
    const AccessType mType;
    const cor::TimeRange mSnappedTimeRange;
    const cor::TimeRange mTimeRange;

    bool isRead() const { return mType == eRead; }
    bool isWrite() const { return mType == eWrite; }
    muuid::uuid getHandle() const { return mHandle; }

    //AccessStateImp();
    AccessStateImp(State state,
                   const muuid::uuid& handle,
                   AccessType type,
                   const cor::TimeRange& snappedTimeRange,
                   const cor::TimeRange& timeRange);
    ~AccessStateImp();

    bool isActive() const;
    bool isPending() const;
    bool isInSelect() const;

    void setState(State);
    void setInSelect(bool b);

    std::string print() const;

    // negative value => wait indefinitely
    SelectResult wait(int waitSeconds);
    void signal();
    void abort();

private:
    mutable cor::MMutex mMutex;
    cor::MCondition mCondition;

    State mState;
    // this is true when in a Select call; it is both set and cleared
    // only by the thread calling Select(), not by the thread that
    // signals.
    bool mInSelect;

    bool mAbort; // abort a Select

};

AccessStateImp::AccessStateImp(State state,
                               const muuid::uuid& handle,
                               AccessType type,
                               const cor::TimeRange& snappedTimeRange,
                               const cor::TimeRange& timeRange) :
        mState(state),
        mInSelect(false),
        mHandle(handle),
        mType(type),
        mSnappedTimeRange(snappedTimeRange),
        mTimeRange(timeRange),
        mMutex("AccessState", false),
        mCondition("AccessState", mMutex),
        mAbort(false)
{
    //printf("AccessStateImp::AccessStateImp '%s'\n", mHandle.string().c_str());
}

AccessStateImp::~AccessStateImp()
{
    //printf("AccessStateImp::~AccessStateImp '%s'\n", mHandle.string().c_str());
}

bool
AccessStateImp::isActive() const { cor::ObjectLocker ol(mMutex, "IsActive"); return mState == eActive; }
bool
AccessStateImp::isPending() const {  cor::ObjectLocker ol(mMutex, "IsPending"); return mState == ePending; }
bool
AccessStateImp::isInSelect() const {  cor::ObjectLocker ol(mMutex, "IsInSelect"); return mInSelect; }

void
AccessStateImp::setState(State s)
{
    cor::ObjectLocker ol(mMutex, "SetState");
    mState = s;
}

void
AccessStateImp::setInSelect(bool b)
{
    cor::ObjectLocker ol(mMutex, "SetInSelect");
    mInSelect = b;
}

std::string
AccessStateImp::print() const
{
    std::string type = mType == eRead ? "Read" : mType == eWrite ? "Write" : "Invalid";
    std::string s = mHandle.string() + " : " + type + " " + mSnappedTimeRange.print();
    s += mState == ePending ? " (Pending)" : mState == eActive ? " (Active)" : " (Invalid)";
    return s;
}

SelectResult
AccessStateImp::wait(int waitSeconds)
{
    DEBUG_LOCAL("AccessStateImp::wait() %d seconds\n", waitSeconds);
    cor::ObjectLocker ol(mMutex, "wait");

    // Don't try using IsActive() here; mutex is not reentrant
    if (mState == eActive)
        return eComplete;
    if (waitSeconds < 0)
    {
        mCondition.wait();
        return eComplete;
    }
    if (mCondition.wait(waitSeconds * 1000))
    {
        return mAbort ? eAbort : eComplete;
    }
    return eTimeout;
}

void
AccessStateImp::signal()
{
    DEBUG_LOCAL("AccessStateImp::Signal()%s\n", "");
    mCondition.signal();
}

void
AccessStateImp::abort()
{
    DEBUG_LOCAL("AccessStateImp::Abort()%s\n", "");
    mAbort = true;
    mCondition.signal();
}


AccessTable::AccessTable(const std::string& name, AccessPolicy policy) :
    mName(name),
    mAccessPolicy(policy),
    mMutex("AccessTable")
{}

AccessTable::~AccessTable()
{}

void
AccessTable::addAccess(AccessImp* newAccess)
{
    cor::ObjectLocker ol(mMutex);

    DEBUG_LOCAL("Adding access %s to table %s\n", newAccess->print().c_str(), mName.c_str());

    // DEFENSIVE : check for having already been added
    if (newAccess->isRead())
    {
        if (mReads.find(newAccess->getHandle()) != mReads.end())
            throw cor::Exception("AccessTable::Add() -- read access '%s' already exists",
                                 newAccess->getHandle().string().c_str());
    }
    else if (newAccess->isWrite())
    {
        if (mWrites.find(newAccess->getHandle()) != mWrites.end())
            throw cor::Exception("AccessTable::Add() -- write access '%s' already exists",
                                 newAccess->getHandle().string().c_str());
    }

    // if write, see if it overlaps an ongoing or pending conflicting access
    if (newAccess->isWrite())
    {
        if (mAccessPolicy == eWriteMutex)
        {
            if (intersectsAny(newAccess->mTimeRange, mWrites))
            {
                DEBUG_LOCAL("Enqueueing new Access %s on table %s due to conflict with a write\n",
                            newAccess->print().c_str(),
                            mName.c_str());
                addPending(newAccess);
                return;
            }
        }
        else
        {
            if (intersectsAny(newAccess->mTimeRange, mReads))
            {
                DEBUG_LOCAL("Enqueueing new write Access %s on table %s due to conflict with a read\n",
                            newAccess->print().c_str(),
                            mName.c_str());
                addPending(newAccess);
                return;
            }
        }
    }

    if (mAccessPolicy == eReadWrite)
    {
        // all newAccesses must be exclusive of ongoing or pending writes
        if (intersectsAny(newAccess->mTimeRange, mWrites))
        {
            DEBUG_LOCAL("Enqueueing new Access %s on table %s due to conflict with a write\n",
                        newAccess->print().c_str(),
                        mName.c_str());
            addPending(newAccess);
            return;
        }
    }

    // no conflict; add this to appropriate
    DEBUG_LOCAL("Activating access %s on table %s\n", newAccess->print().c_str(), mName.c_str());
    addActive(newAccess);
}

void
AccessTable::removeAccess(AccessImp* accessImp)
{
    DEBUG_LOCAL("AccessTable::RemoveAccess%s\n", "");
    cor::ObjectLocker ol(mMutex);

    // find in one of the tables (read, write, or select)
    AccessState as = removeAccessFromMaps(accessImp->getHandle());

    DEBUG_LOCAL("Removing access %s from table %s\n", as->print().c_str(), mName.c_str());

    if (as->isPending())
    {
        clearPending(as);
    }
    else if (accessImp->isWrite())
    {
        //printf("Write %s being removed\n", as->print().c_str());
        cor::TimeRange extents;
        const WrittenColumnsMap& wcm = accessImp->getWrittenColumns(extents);

        // Nothing might have been written (for instance, because of an Abort or
        // just closing the access after opening it), so extents can be Invalid
        if (extents.valid())
        {
            // move any access in the select state that have intersection
            // with the writes that occurred into Pending
            consumeSelected(wcm, extents);
        }
    }

    consumePending();
}

bool
AccessTable::ready(AccessImp* accessImp, unsigned int waitSeconds)
{
    DEBUG_LOCAL("AccessTable::Ready%s\n", "");
    AccessState state;
    {
        cor::ObjectLocker ol(mMutex);

        if (!query(accessImp, state))
            throw cor::Exception("AccessTable::Ready() -- Could not find access '%s'", accessImp->print().c_str());

        // DEFENSIVE -- don't allow an access already in select to be opened
        if (state->isInSelect())
            throw cor::Exception("Access is in Select and cannot be Opened");
    }

    SelectResult r = state->wait(waitSeconds);

    cor::ObjectLocker ol(mMutex);
    // SANITY
    if (r == eComplete && state->isPending())
        throw FatalException(accessImp->getLabelState()->getLiteral(),
                             "AccessTable::Ready() -- Wait returned true while Pending on table %s", mName.c_str());

    // this occurs if the process is being stopping or if this object is being
    // deleted, for instance if a tag is being destroyed by one thread (a writer) while
    // other (read) threads are waiting for access.
    //if (r == eAbort)
    //    throw cor::Exception("Access aborted");

    return r == eComplete;
}

SelectResult
AccessTable::select(AccessImp* accessImp,
                    const std::set<ColumnName>& selectColumns,
                    WrittenColumnsMap& writtenColumnsMap,
                    unsigned int waitSeconds)
{
    DEBUG_LOCAL("AccessTable::Select%s\n", "");
    AccessState state;
    {
        cor::ObjectLocker ol(mMutex);
        {
            if (!query(accessImp, state))
            {
                accessImp->print();
                throw cor::Exception("AccessTable::Select() -- Could not find access '%s'", accessImp->print().c_str());
            }
        }
        //printf("Select %s\n", accessImp->GetHandle().string().c_str());
        if (!state->isInSelect()) // a new select?
        {
            if (!state->isActive())
                throw cor::Exception("AccessTable::Select() -- access is not yet open");

            // move from Read/Write to Select
            mSelects[accessImp->getHandle()] = state;
            if (accessImp->isRead())
            {
                mReads.erase(accessImp->getHandle());
            }
            else if (accessImp->isWrite())
            {
                mWrites.erase(accessImp->getHandle());
            }
            else
            {
                throw FatalException(accessImp->getLabelState()->getLiteral(),
                                     "Access entering select state is neither read nor write");
            }

            // state is active; make it 'pending' (even though it is in select queue)
            state->setState(AccessStateImp::ePending);
            state->mSelectColumns = selectColumns;
            state->setInSelect(true);
            //printf("%s mInSelect is true\n", accessImp->GetHandle().string().c_str());
            // this removes the access from the read/write tables, and lets other accesses
            // that may be waiting enter the active state
            // RemoveAccess(accessImp);
            consumePending();
        }
    }

    //printf("Selecting ... %d sec wait\n", waitSeconds);
    // wait to see if this state becomes active
    SelectResult result = state->wait(waitSeconds);
    if (result == eAbort)
        return result;
    //printf("Select: %s %s\n", accessImp->GetHandle().string().c_str(), SelectResultToString(result).c_str());

    cor::ObjectLocker ol(mMutex);
    if (result == eComplete)
    {
        writtenColumnsMap = state->mWrittenColumnMap;
        state->setInSelect(false);
    }

    // SANITY
    if ((result == eComplete) && state->isPending())
        throw FatalException(accessImp->getLabelState()->getLiteral(),
                             "AccessTable::Select() -- Wait returned eComplete while Pending");

    return result;
}

bool
AccessTable::abortSelect(AccessImp* accessImp)
{
    DEBUG_LOCAL("AccessTable::AbortSelect()  %s\n", accessImp->print().c_str());
    AccessState state;
    {
        cor::ObjectLocker ol(mMutex);
        {
            if (!query(accessImp, state))
            {
                accessImp->print();
                throw cor::Exception("AccessTable::AbortSelect() -- Could not find access '%s'", accessImp->print().c_str());
            }
        }
        if (!state->isInSelect())
        {
            return false;
        }
    }

    state->abort();

    return true;
}

AccessState
AccessTable::removeAccessFromMaps(const muuid::uuid accessHandle)
{
    DEBUG_LOCAL("AccessTable::RemoveAccessFromMaps%s\n", "");
    // mutex should already be held
    AccessStateMap::iterator i;

    AccessState r;
    i = mReads.find(accessHandle);
    if (i != mReads.end())
    {
        r = i->second;
        mReads.erase(i);
        return r;
    }

    i = mWrites.find(accessHandle);
    if (i != mWrites.end())
    {
        r = i->second;
        mWrites.erase(i);
        return r;
    }

    i = mSelects.find(accessHandle);
    if (i != mSelects.end())
    {
        r = i->second;
        mSelects.erase(i);
        return r;
    }

    throw cor::Exception("AccessTable::RemoveAccessFromMaps() -- access does not exist");
}

// attempt to advance the next pending access
void
AccessTable::consumePending()
{
    cor::ObjectLocker ol(mMutex);

    DEBUG_LOCAL("ConsumePending() table %s\n", mName.c_str());
    DEBUG_LOCAL("   Pending queue size %zu\n", mPendingQueue.size());

    std::list<AccessState>::iterator ali = mPendingQueue.begin();
    for (; ali != mPendingQueue.end();)
    {
        AccessState next = *ali;

        /*AccessState state;
        //printf("Looking up access %s\n", next->GetHandle().string().c_str());
        if (next->IsWrite())
        {
            state = mWrites.at(next->GetHandle());
        }
        else
        {
            state = mReads.at(next->GetHandle());
        }*/

        DEBUG_LOCAL("   top item: %s\n", next->print().c_str());

        // if write, see if it overlaps an ongoing access
        if (next->isWrite())
        {
            if (mAccessPolicy == eWriteMutex)
            {
                if (intersectsActive(next->mSnappedTimeRange, mWrites))
                {
                    ali++;
                    continue;
                }
            }
            else // read-write
            {
                if (intersectsActive(next->mSnappedTimeRange, mReads))
                {
                    ali++;
                    continue;
                }
            }
        }

        if (mAccessPolicy == eReadWrite)
        {
            // all accesses must be exclusive of ongoing writes
            if (intersectsActive(next->mSnappedTimeRange, mWrites))
            {
                ali++;
                continue;
            }

            // test for write exclusion for all newer items than it
            if (intersectsNewer(ali))
            {
                ali++;
                continue;
            }
        }

        DEBUG_LOCAL("   Activating %s\n", next->print().c_str());
        DEBUG_LOCAL("   which has %zu written columns\n", next->mWrittenColumnMap.size());
        next->setState(AccessStateImp::eActive);
        ali = mPendingQueue.erase(ali);
        next->signal();

    }
}

void
AccessTable::consumeSelected(const WrittenColumnsMap& wcm, const cor::TimeRange& extents)
{
    DEBUG_LOCAL("AccessTable::ConsumeSelected%s\n", "");
    cor::ObjectLocker ol(mMutex);

    DEBUG_LOCAL("ConsumeSelected() table %s\n", mName.c_str());
    DEBUG_LOCAL("   Number of accesses in Select state: %zu\n", mSelects.size());
    DEBUG_LOCAL("   %zu time ranges written\n", wcm.size());
    DEBUG_LOCAL("   extents: %s\n", extents.print().c_str());

    // iterate all accesses in select queue
    AccessStateMap::iterator ami = mSelects.begin();
    for (; ami != mSelects.end();)
    {
        AccessState item = ami->second;

        // this is an optimization to avoid more lengthy checks if the
        // Access that is Selecting() does not even overlap in time with
        // anything in the WrittenColumnsMap
        if (!item->mTimeRange.intersects(extents))
        {
            //printf("no intersection between %s and %s\n", item->mTimeRange.print().c_str(), extents.print().c_str());
            ami++;
            continue;
        }

        // iterate columns written
        WrittenColumnsMap::const_iterator j = wcm.begin();
        item->mWrittenColumnMap.clear();
        for (; j != wcm.end(); j++)
        {
            if (item->mSelectColumns.empty() ||
               (item->mSelectColumns.find(j->first) != item->mSelectColumns.end()))
            {
                cor::TimeRange ctr = cor::TimeRange::superUnion(j->second);
                if (item->mTimeRange.intersects(ctr))
                {
                    item->mWrittenColumnMap[j->first] = j->second;
                }
            }
        }

        if (!item->mWrittenColumnMap.empty())
        {
            DEBUG_LOCAL("   Selecting %s\n", item->print().c_str());
            // careful with the order here...make sure new reference is made
            // before removing the old one, so that smart pointer doesn't
            // delete the underlying object
            mPendingQueue.push_back(item);

            // transfer from Select collection back to Read or Write
            if (ami->second->isWrite())
                mWrites[ami->first] = ami->second;
            else
                mReads[ami->first] = ami->second;

            AccessStateMap::iterator amix = ami;
            ami++;
            mSelects.erase(amix);
        }
        else
        {
            //printf("   Not selecting %s\n", item->print().c_str());
            ami++;
        }
    }

    // update all pending selects
    std::list<AccessState>::const_iterator pli = mPendingQueue.begin();
    for (; pli != mPendingQueue.end(); pli++)
    {
        (*pli)->mWrittenColumnMap.merge(wcm, (*pli)->mTimeRange, (*pli)->mSelectColumns);
    }
}

void
AccessTable::print(std::ostream& os)
{
    cor::ObjectLocker ol(mMutex);

    os << "Access table " << mName << std::endl;

    os << "Writes:" << std::endl;
    if (mWrites.empty())
        os << "   <none>" << std::endl;
    AccessStateMap::const_iterator amci = mWrites.begin();
    for (; amci != mWrites.end(); amci++)
    {
        os << amci->second->print() << std::endl;
    }

    os << "Reads:" << std::endl;
    if (mReads.empty())
        os << "   <none>" << std::endl;
    amci = mReads.begin();
    for (; amci != mReads.end(); amci++)
    {
        os << amci->second->print() << std::endl;
    }

    os << "Pending:" << std::endl;
    if (mPendingQueue.empty())
        os << "   <none>" << std::endl;
    std::list<AccessState>::const_iterator alci = mPendingQueue.begin();
    for (; alci != mPendingQueue.end(); alci++)
    {
        os << "   " << (*alci)->print() << std::endl;
    }
}

bool
AccessTable::query(AccessImp* access, AccessState& state)
{
    DEBUG_LOCAL("AccessTable::Query%s\n", "");
    // mutex should already be held

    // check select first, as one of IsRead() or IsWrite() will return true
    bool r = find(mSelects, access->getHandle(), state);
    if (r)
    {
        return r;
    }
    else if (access->isRead())
    {
        return find(mReads, access->getHandle(), state);
    }
    else if (access->isWrite())
    {
        return find(mWrites, access->getHandle(), state);
    }
    else
    {
        // DEFENSIVE
        throw cor::Exception("AccessTable::Query() -- Unspecified mode in access");
    }
}

bool
AccessTable::intersectsActive(const cor::TimeRange& tr, const AccessStateMap& set)
{
    AccessStateMap::const_iterator amci = set.begin();
    for (; amci != set.end(); amci++)
    {
        if (amci->second->isActive())
        {
            if (amci->second->mTimeRange.intersects(tr))
                return true;
        }
    }
    return false;
}

bool
AccessTable::intersectsAny(const cor::TimeRange& tr, const AccessStateMap& set)
{
    AccessStateMap::const_iterator amci = set.begin();
    for (; amci != set.end(); amci++)
    {
        if (amci->second->mTimeRange.intersects(tr))
            return true;
    }
    return false;
}

bool
AccessTable::intersectsNewer(std::list<AccessState>::iterator& iter)
{
    std::list<AccessState>::const_iterator cli = mPendingQueue.begin();
    for (; cli != iter; cli++)
    {
        if ((*iter)->isWrite() || (*cli)->isWrite())
        {
            if ((*cli)->mTimeRange.intersects((*iter)->mTimeRange))
            {
                return true;
            }
        }
    }
    return false;
}

void
AccessTable::addPending(AccessImp* access)
{
    AccessState newState(new AccessStateImp(AccessStateImp::ePending,
                                            access->getHandle(),
                                            access->mType,
                                            access->mTimeRange,
                                            access->mTimeRange));
    if (access->isRead())
    {
        mReads[access->getHandle()] = newState;
    }
    else
    {
        mWrites[access->getHandle()] = newState;
    }
    mPendingQueue.push_back(newState);
}

void
AccessTable::clearPending(AccessState as)
{
    std::list<AccessState>::iterator i = mPendingQueue.begin();
    for (;i != mPendingQueue.end(); i++)
    {
        if (as == *i)
        {
            mPendingQueue.erase(i);
            break;
        }
    }
}

void
AccessTable::addActive(AccessImp* access)
{
    AccessState newState(new AccessStateImp(AccessStateImp::eActive,
                                            access->getHandle(),
                                            access->mType,
                                            access->mTimeRange,
                                            access->mTimeRange));
    if (access->isRead())
    {
        mReads[access->getHandle()] = newState;
    }
    else
    {
        mWrites[access->getHandle()] = newState;
    }
}

bool
AccessTable::find(AccessStateMap& set, const muuid::uuid& handle, AccessState& state)
{
    AccessStateMap::iterator i = set.find(handle);
    if (i != set.end())
    {
        state = i->second;
        return true;
    }
    return false;
}

void
AccessTable::validate() const
{
    cor::ObjectLocker ol(mMutex);

    AccessStateMap::const_iterator i = mWrites.begin();
    for (; i != mWrites.end(); i++)
    {
        if (!i->second->isActive())
            continue;

        AccessStateMap::const_iterator j = i;
        j++;
        for (; j != mWrites.end(); j++)
        {
            if (!j->second->isActive())
                continue;

            if (j->second->mTimeRange.intersects(i->second->mTimeRange))
                throw cor::Exception("Write %s and %s intersect",
                                     i->second->print().c_str(),
                                     j->second->print().c_str());
        }

        j = mReads.begin();
        for (; j != mReads.end(); j++)
        {
            if (!j->second->isActive())
                continue;

            if (j->second->mTimeRange.intersects(i->second->mTimeRange))
                throw cor::Exception("Write %s and read %s intersect",
                                     i->second->print().c_str(),
                                     j->second->print().c_str());
        }
    }
}


}
