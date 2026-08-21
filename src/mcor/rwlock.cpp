//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//

#include <errno.h>

#include "rwlock.h"
#include "mexception.h"
#include "thread_analysis.h"

namespace cor {

RWLock::RWLock(const std::string &name) : mName(name) {
    pthread_rwlockattr_t attr;

    if (pthread_rwlockattr_init(&attr) == -1)
        throw ErrException("RWLock '%s' constructor -- pthread_rwlockattr_init: ", mName.c_str());

    if (pthread_rwlock_init(&mRWLock, &attr) == -1)
        throw ErrException("RWLock '%s' constructor -- pthread_rwlock_init: ", mName.c_str());
}


RWLock::~RWLock() {
    pthread_rwlock_destroy(&mRWLock);
}


void
RWLock::readLock() {
    int r = pthread_rwlock_rdlock(&mRWLock);
    if (r == EDEADLK) {
        cor::ThreadAnalysis::get().dump();
        throw Exception("Deadlock in ReadLock '%s'", mName.c_str());
    }
    if (r == EINVAL)
        throw Exception("Invalid pthread object in RWLock"); // defensive!
}


void
RWLock::writeLock() {
    int r = pthread_rwlock_wrlock(&mRWLock);
    if (r == EDEADLK) {
        cor::ThreadAnalysis::get().dump();
        throw Exception("Deadlock in WriteLock '%s'", mName.c_str());
    }
    if (r == EINVAL)
        throw Exception("Invalid pthread object in RWLock"); // defensive!
}


void
RWLock::unlock() {
    pthread_rwlock_unlock(&mRWLock);
}


ReadLocker::ReadLocker() : mRWLock(NULL), mLocked(false) {
}


ReadLocker::ReadLocker(RWLock &rWLock, const std::string &context) : mRWLock(&rWLock),
                                                                     mContext(context) {
    mLocked = true;
    ThreadAnalysis::get().registerTryReadLock(mRWLock, mContext);
    mRWLock->readLock();
    ThreadAnalysis::get().registerGotReadLock(mRWLock, mContext);
}


ReadLocker::~ReadLocker() {
    if (mLocked) {
        ThreadAnalysis::get().registerUnLock(mRWLock);
        mRWLock->unlock();
        mLocked = false;
    }
}


void
ReadLocker::subsume(RWLock &rWLock) {
    mRWLock = &rWLock;
    ThreadAnalysis::get().registerTryReadLock(mRWLock, mContext);
    mRWLock->readLock();
    ThreadAnalysis::get().registerGotReadLock(mRWLock, mContext);
    mLocked = true;
}


WriteLocker::WriteLocker() : mRWLock(NULL), mLocked(false) {
}


WriteLocker::WriteLocker(RWLock &rWLock, const std::string &context) : mRWLock(&rWLock),
                                                                       mContext(context) {
    ThreadAnalysis::get().registerTryWriteLock(mRWLock, mContext);
    mRWLock->writeLock();
    ThreadAnalysis::get().registerGotWriteLock(mRWLock, mContext);
    mLocked = true;
}


WriteLocker::~WriteLocker() {
    if (mLocked) {
        ThreadAnalysis::get().registerUnLock(mRWLock);
        mRWLock->unlock();
    }
}


void
WriteLocker::Subsume(RWLock &rWLock) {
    mRWLock = &rWLock;
    ThreadAnalysis::get().registerTryWriteLock(mRWLock, mContext);
    mRWLock->writeLock();
    ThreadAnalysis::get().registerGotWriteLock(mRWLock, mContext);
    mLocked = true;
}
} // end namespace
