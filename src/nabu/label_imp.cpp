//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//

#include "access_imp.h"
#include "database_imp.h"
#include "label_imp.h"
#include "label_state.h"

#define DEBUG 0
#define DEBUG_LOCAL(fmt, ...) \
            do { if (DEBUG) fprintf(stderr, fmt, __VA_ARGS__); } while (0)

namespace nabu {

LabelImp::LabelImp(std::shared_ptr<LabelState> state, AccessType mode, bool holdsLock) :
    Label(state->getDatabaseImp(), state->getLiteral(), state->getType(), mode, muuid::uuid::random()),
    mState(state),
    mHoldsLock(holdsLock),
    mRemoved(false),
    mMutex("LabelImp") {
    DEBUG_LOCAL("LabelImp::LabelImp() %s open of '%s' (%s)\n", accessTypeToString(mode).c_str(),
                getLiteral().c_str(), mHandle.string().c_str());
}


// The existence lock is taken here, before the object exists, so that a
// LabelImp only ever exists while holding it. The isDeleted() re-check
// after acquiring it catches a delete that completed between the
// caller's by-name lookup and this lock: DatabaseImp::eraseLabel() marks
// the state deleted while still holding the write side, so any opener
// that was waiting behind it sees the mark once it gets in.
LabelImpPtr LabelImp::open(std::shared_ptr<LabelState> state, AccessType mode, int timeout) {
    if (!state)
        return LabelImpPtr();
    if ((mode != eRead) && (mode != eWrite))
        throw cor::Exception("LabelImp::open() -- invalid mode '%s' for label '%s'",
                             accessTypeToString(mode).c_str(), state->getLiteral().c_str());

    cor::RWLock &lock = state->getExistenceLock();
    bool locked = (mode == eWrite) ? lock.writeLock(timeout) : lock.readLock(timeout);
    if (!locked)
        return LabelImpPtr();

    if (state->isDeleted()) {
        lock.unlock();
        return LabelImpPtr();
    }

    return LabelImpPtr(new LabelImp(state, mode, true));
}


// Holds no lock: its only use is LabelState::deleteColumn(), whose own
// caller already holds the write side on this thread, and cor::RWLock is
// not recursive. Opened as eWrite since it writes (erases) data.
LabelImpPtr LabelImp::openInternal(std::shared_ptr<LabelState> state) {
    return LabelImpPtr(new LabelImp(state, eWrite, false));
}


// A removed label is erased here, while this open still holds the write
// lock, rather than in remove() itself: every Access created from this
// open holds a LabelPtr to it, so by the time this runs none of them can
// still be operating on the label.
LabelImp::~LabelImp() {
    DEBUG_LOCAL("LabelImp::~LabelImp() '%s' (%s)%s\n", getLiteral().c_str(), mHandle.string().c_str(),
                mRemoved ? " -- erasing" : "");

    if (mRemoved) {
        try {
            mState->getDatabaseImp().eraseLabel(mState);
        } catch (const std::exception &err) {
            printf("LabelImp::~LabelImp() -- error erasing label '%s': %s\n", getLiteral().c_str(), err.what());
        }
    }

    if (mHoldsLock)
        mState->getExistenceLock().unlock();
}


cor::BigNumberRange LabelImp::extents(const ColumnName &column, ExtentsType extentsType) {
    return mState->extents(column, extentsType);
}


size_t LabelImp::append(const ColumnName &column, const RecordVector &newData) {
    return mState->append(column, newData);
}


// Only a sync may move a branch to a version given by number: see
// DatabaseImp::createTagAtVersion(). The database's own creators, which
// take the version from a label held open, call LabelState::moveHead().
void LabelImp::moveHead(const Version &newHeadVersion) {
    if (!getDatabaseImp().getGarbage().isLocked())
        throw cor::Exception("Label::moveHead() -- '%s' moved while garbage collection is enabled",
                             mState->getLiteral().c_str());
    mState->moveHead(newHeadVersion);
}


void LabelImp::deleteColumn(const ColumnName &column) {
    if (!isWriteOpen())
        throw cor::Exception("LabelImp::deleteColumn() -- label '%s' is not open for write", getLiteral().c_str());
    mState->deleteColumn(column);
}


void LabelImp::persist() {
    mState->persist();
}


void LabelImp::getColumns(ColumnMap &columns) {
    mState->getColumns(columns);
}


MetaDataTable LabelImp::getHead() {
    return mState->getHead();
}


Version LabelImp::getVersion() const {
    return mState->getVersion();
}


size_t LabelImp::totalSize() {
    return mState->totalSize();
}


void LabelImp::remove() {
    if (!isWriteOpen())
        throw cor::Exception("LabelImp::remove() -- label '%s' is not open for write", getLiteral().c_str());
    if (isBranch() && (getLiteral() == mainBranchName()))
        throw cor::Exception("main branch cannot be deleted");
    mRemoved = true;
}


AccessPtr LabelImp::createAccess(const cor::BigNumberRange &timeRange, AccessType type) {
    LabelImpPtr self = std::static_pointer_cast<LabelImp>(shared_from_this());
    return mState->getDatabaseImp().makeAccess(self, muuid::uuid::random(), type, timeRange);
}


AccessPtr LabelImp::createInternalAccess() {
    LabelImpPtr self = std::static_pointer_cast<LabelImp>(shared_from_this());
    return AccessPtr(new AccessImp(self, muuid::uuid::random()));
}


void LabelImp::getChildKeys(std::set<std::string> &keys) {
    cor::ObjectLocker ol(mMutex);
    for (const auto &entry : mAccesses)
        keys.insert(entry.first.string());
}


DatabaseImp &LabelImp::getDatabaseImp() {
    return mState->getDatabaseImp();
}


const DatabaseImp &LabelImp::getDatabaseImp() const {
    return mState->getDatabaseImp();
}


void LabelImp::addAccess(AccessImp *access) {
    cor::ObjectLocker ol(mMutex);
    mAccesses[access->getHandle()] = access;
}


void LabelImp::removeAccess(AccessImp *access) {
    cor::ObjectLocker ol(mMutex);
    mAccesses.erase(access->getHandle());
}

}
