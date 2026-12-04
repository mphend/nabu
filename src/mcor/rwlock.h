//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//

#pragma once

#include <pthread.h>
#include <string>

namespace cor {
/** class RWLock
 *  Wraps a pthread read write lock.
 *
 *  Note that this primitive, unlike a mutex, will not allow recursion
 *
 */

class RWLock {
public:
    RWLock(const std::string &name);

    virtual ~RWLock();

    // take out the write lock
    void writeLock();

    // take out the read lock
    void readLock();

    // timed variants: 0 is indefinite timeout, negative is non-blocking return immediately
    bool writeLock(int timeoutSeconds);
    bool readLock(int timeoutSeconds);

    // unlock (either write or read)
    void unlock();

    const std::string &getName() const { return mName; }

private:
    const std::string mName;
    pthread_rwlock_t mRWLock;
};

/** class ReadLocker
 *
 */

class ReadLocker {
public:
    ReadLocker();

    ReadLocker(RWLock &rWLock, const std::string &context = "");

    virtual ~ReadLocker();

    // take over unlock ownership of rWLock
    void subsume(RWLock &rWLock);

private:
    RWLock *mRWLock;
    std::string mContext;
    bool mLocked;
};

/** class WriteLocker
 *
 */

class WriteLocker {
public:
    WriteLocker();

    WriteLocker(RWLock &rWLock, const std::string &context = "");

    virtual ~WriteLocker();

    void Subsume(RWLock &rWLock);

private:
    RWLock *mRWLock;
    std::string mContext;
    bool mLocked;
};
}
