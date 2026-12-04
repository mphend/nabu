//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//

#include <errno.h>
#include <sys/time.h>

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


// shared by writeLock(int)/readLock(int): computes the absolute deadline
// 'timeout' seconds from now, matching MCondition::wait(int)'s own
// gettimeofday()-based approach for consistency
static void absoluteDeadline(int timeout, struct timespec &ts) {
    struct timeval tv;
    gettimeofday(&tv, NULL);
    ts.tv_sec = tv.tv_sec + timeout;
    ts.tv_nsec = tv.tv_usec * 1000;
}


bool
RWLock::writeLock(int timeoutSeconds) {
    int r;
    if (timeoutSeconds < 0) {
        r = pthread_rwlock_trywrlock(&mRWLock);
    } else if (timeoutSeconds == 0) {
        writeLock();
        return true;
    } else {
        struct timespec ts;
        absoluteDeadline(timeoutSeconds, ts);
        r = pthread_rwlock_timedwrlock(&mRWLock, &ts);
    }

    if ((r == EBUSY) || (r == ETIMEDOUT))
        return false;
    if (r == EDEADLK) {
        cor::ThreadAnalysis::get().dump();
        throw Exception("Deadlock in WriteLock '%s'", mName.c_str());
    }
    if (r == EINVAL)
        throw Exception("Invalid pthread object in RWLock"); // defensive!
    return true;
}


bool
RWLock::readLock(int timeoutSeconds) {
    int r;
    if (timeoutSeconds < 0) {
        r = pthread_rwlock_tryrdlock(&mRWLock);
    } else if (timeoutSeconds == 0) {
        readLock();
        return true;
    } else {
        struct timespec ts;
        absoluteDeadline(timeoutSeconds, ts);
        r = pthread_rwlock_timedrdlock(&mRWLock, &ts);
    }

    if ((r == EBUSY) || (r == ETIMEDOUT))
        return false;
    if (r == EDEADLK) {
        cor::ThreadAnalysis::get().dump();
        throw Exception("Deadlock in ReadLock '%s'", mName.c_str());
    }
    if (r == EINVAL)
        throw Exception("Invalid pthread object in RWLock"); // defensive!
    return true;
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
