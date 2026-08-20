//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//

#pragma once

#include <pthread.h>
#include <string>

#include "mcondition.h"

namespace cor {
/** class Thread
 *
 *  Wraps a pthread thread.
 *
 */
class Thread {
public:
    Thread(const std::string &name);

    virtual ~Thread();

    // Starts a thread that is to be Stopped; see StartDetached below
    virtual void start();

    // blocks until thread is joined
    virtual void stop();

    static pthread_t self();

    // Runs a thread that is fire-and-forget (detached) and is responsible
    // for stopping itself
    // this object is destroyed automatically too
    void startDetached();

    bool isDetached() const { return mDetached; }

    // tells thread to stop but does not join
    void askStop();

    bool isRunning() const { return mRunning; }

    std::string getName() const { return mThreadName; }

    // return thread ID
    unsigned long getId() const { return (unsigned long) mThreadId; }

protected:
    bool stopNow() const;

    virtual void threadFunction() = 0;

    // sleep for n seconds, unless asked to Stop; returns true if
    // stop request interrupts the sleep, false otherwise
    virtual bool wait(int seconds);

    const std::string mThreadName;
    pthread_t mThreadId;

    // the next three members implement thread stopping logic
    mutable MMutex mStopMutex;
    bool mStopNow;
    mutable MCondition mStopCondition;

    bool mRunning;
    bool mDetached;

    // class static function to invoke the thread function
    static void *threadStart(void *thisPtr);

    // class static function to clean up detached thread object
    static void threadDelete(void *thisPtr);
};
} // end namespace
