//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//

#include <assert.h>
#include <errno.h>
#include <string.h>
#include <stdio.h>
#include <sys/time.h>

#include "mcondition.h"

namespace cor {

MCondition::MCondition(const std::string &name, MMutex &mutex) : mName(name), mMutex(mutex) {
    // On OSX, recurive mutexes cannot work with condition variables
    if (mMutex.ssRecursive())
        throw cor::Exception("MCondition::MCondition() -- condition '%s' using recursive mutex '%s'",
                             mName.c_str(),
                             mMutex.getName().c_str());
    assert(pthread_cond_init(&mCondition, NULL) == 0);
}


MCondition::~MCondition() {
    pthread_cond_destroy(&mCondition);
}


bool
MCondition::wait(int msec) {
    timespec ts;
    struct timeval tv;

    // must compute absolute time, and can't have nsec larger than one second
    gettimeofday(&tv, NULL);
    ts.tv_sec = tv.tv_sec + msec / 1000;
    ts.tv_nsec = tv.tv_usec * 1000 + 1000 * 1000 * (msec % 1000);
    ts.tv_sec += ts.tv_nsec / (1000 * 1000 * 1000);
    ts.tv_nsec %= (1000 * 1000 * 1000);

    int rc = pthread_cond_timedwait(&mCondition, &(mMutex.mMutex), &ts);

    if (rc == 0)
        return true;
    if (rc == ETIMEDOUT)
        return false;
    throw cor::Exception("MCondition %s: %s", mName.c_str(), strerror(rc));
}


bool
MCondition::wait(const cor::Time &wallClockTime) {
    timespec ts = wallClockTime.toTimeSpec();
    int rc = pthread_cond_timedwait(&mCondition, &(mMutex.mMutex), &ts);

    if (rc == 0)
        return true;
    if (rc == ETIMEDOUT)
        return false;
    throw cor::Exception("MCondition %s: %s", mName.c_str(), strerror(rc));
}


bool
MCondition::sleepUntil(const cor::Time &wallClockTime) {
    pthread_cond_t condition;
    pthread_mutex_t mutex;
    pthread_mutexattr_t attr;
    int rc;
    if ((rc = pthread_mutexattr_init(&attr)) != 0)
        throw Exception("MCondition::SleepUntil() -- pthread_mutexattr_init rc = %d, %s",
                        rc, strerror(rc));
    if ((rc = pthread_mutex_init(&mutex, NULL)) != 0)
        throw Exception("MCondition::SleepUntil() -- pthread_mutexattr_init rc = %d, %s",
                        rc, strerror(rc));
    if ((rc = pthread_cond_init(&condition, NULL)) != 0)
        throw Exception("MCondition::SleepUntil() -- pthread_cond_init rc = %d, %s",
                        rc, strerror(rc));

    timespec ts = wallClockTime.toTimeSpec();
    rc = pthread_cond_timedwait(&condition, &mutex, &ts);

    // cleanup and exit unless an error occurred
    if ((rc == 0) || (rc == ETIMEDOUT)) {
        if ((rc = pthread_cond_destroy(&condition)) != 0)
            throw Exception("MCondition::SleepUntil() -- pthread_cond_destroy rc = %d, %s",
                            rc, strerror(rc));
        if ((rc = pthread_mutex_destroy(&mutex)) != 0)
            throw Exception("MCondition::SleepUntil() -- pthread_mutex_destroy rc = %d, %s",
                            rc, strerror(rc));

        return rc == 0; // false, if timeout
    }

    throw cor::Exception("MCondition::SleepUntil : rc = %d, %s",
                         rc, strerror(rc));
}


void
MCondition::wait() {
    int rc;
    if ((rc = pthread_cond_wait(&mCondition, &(mMutex.mMutex))) != 0)
        throw cor::Exception("Mcondition::wait() -- (%s)", mName.c_str(), strerror(rc));
}


void
MCondition::signal() throw() {
    int rc = pthread_cond_signal(&mCondition);
    if (rc != 0) {
        printf("MCondition::Signal() : %d %s\n", rc, strerror(rc));
    }
}


void
MCondition::broadcast() throw() {
    int rc = pthread_cond_broadcast(&mCondition);
    if (rc != 0) {
        printf("MCondition::Broadcast() : %d %s\n", rc, strerror(rc));
    }
}
}
