//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//

#include "mexception.h"
#include "mthread.h"
#include "thread_analysis.h"

#include <pthread.h>
#include <stdio.h>
#include <string>

#define DEBUG 0
#define DEBUG_LOCAL(fmt, ...) \
            do { if (DEBUG) fprintf(stderr, fmt, __VA_ARGS__); } while (0)

namespace cor {
Thread::Thread(const std::string &name) : mThreadName(name),
                                          mThreadId(static_cast<pthread_t>(NULL)),
                                          mStopMutex(name + "_stop_mutex", false), // false => non-recursive
                                          mStopNow(false),
                                          mStopCondition(name + "_stop_cond", mStopMutex),
                                          mRunning(false),
                                          mDetached(false) {
}


Thread::~Thread() {
    {
        cor::ObjectLocker ol(mStopMutex);
        mStopCondition.signal();
    }
    ThreadAnalysis::get().unregisterThread(this);
    //    assert(!IsRunning());
}


void
Thread::start() {
    if (!isRunning()) {
        pthread_attr_t attr;
        int n;
        n = pthread_attr_init(&attr);
        if (n != 0)
            throw cor::ErrException(n, "Thread '%s' Start", mThreadName.c_str());

        // default state is joinable, no need to adjust anything
        mRunning = true;
        n = pthread_create(&mThreadId, &attr, threadStart, (void *) this);
        if (n != 0)
            throw cor::ErrException(n, "Thread '%s' Start", mThreadName.c_str());

        // thread ID is now valid
        ThreadAnalysis::get().registerThread(this);

        pthread_attr_destroy(&attr);
    }
}


void
Thread::stop() {
    // static const std::string c = "[Thread::Stop] ";
    static const char *c = "[Thread::Stop] ";
    DEBUG_LOCAL("%s[%s]\n", c, mThreadName.c_str());

    DEBUG_LOCAL( "%s[%s][AskStop()]\n", c, mThreadName.c_str());
    askStop();

    if (!mDetached && (mThreadId != 0)) {
        DEBUG_LOCAL("%s[%s] [!mDetached && (mThreadId != 0)]\n", c, mThreadName.c_str());
        int n = pthread_join(mThreadId, NULL);
        if (n != 0) {
            DEBUG_LOCAL("%s[%s] [n != 0]; printing error and throwing.\n", c, mThreadName.c_str());
            printf("Stop error: this = %lu, thread = %lu\n",
                   (unsigned long) pthread_self(),
                   (unsigned long) mThreadId);

            throw cor::ErrException(n, "Thread '%s' Stop", mThreadName.c_str());
        } else {
            DEBUG_LOCAL("%s[%s] [n == 0]\n", c, mThreadName.c_str());
        }
        DEBUG_LOCAL("%s[%s] [mRunning = false]\n", c, mThreadName.c_str());
        mRunning = false;
    } else {
        DEBUG_LOCAL("%s[%s] [ !( !mDetached && (mThreadId != 0) ) ]\n", c, mThreadName.c_str());
    }
}


pthread_t
Thread::self() {
    return pthread_self();
}


void
Thread::startDetached() {
    if (!mRunning) {
        pthread_attr_t attr;
        int n;
        n = pthread_attr_init(&attr);
        if (n != 0)
            throw cor::ErrException(n, "Thread '%s' Detach", mThreadName.c_str());

        n = pthread_attr_setdetachstate(&attr, PTHREAD_CREATE_DETACHED);
        if (n != 0)
            throw cor::ErrException(n, "Thread '%s' Detach", mThreadName.c_str());

        mRunning = true;
        mDetached = true;
        n = pthread_create(&mThreadId, &attr, threadStart, (void *) this);
        if (n != 0)
            throw cor::ErrException(n, "Thread '%s' Detach", mThreadName.c_str());
    }
}


void
Thread::askStop() {
    static const char *c = "[Thread::AskStop] ";
    DEBUG_LOCAL("%s[%s] Locking mutex.\n", c, mThreadName.c_str());
    cor::ObjectLocker ol(mStopMutex);
    DEBUG_LOCAL("%s[%s] [mStopNow = true]\n", c, mThreadName.c_str());
    mStopNow = true;
    DEBUG_LOCAL("%s[%s] [mStopCondition.Signal()]\n", c, mThreadName.c_str());
    mStopCondition.signal();
    DEBUG_LOCAL("%s[%s] End.\n", c, mThreadName.c_str());
}


bool
Thread::stopNow() const {
    cor::ObjectLocker ol(mStopMutex);
    return mStopNow;
}


bool
Thread::wait(int seconds) {
    cor::ObjectLocker ol(mStopMutex);

    bool r = true;
    if (!mStopNow) {
        r = mStopCondition.wait(seconds * 1000); // convert to msec
    }

    return r;
}


void *Thread::threadStart(void *thisPtr) {
    Thread *thread = (Thread *) (thisPtr);

    /*  POSIX.1 says that the effect of using return, break, continue, or  goto
       to  prematurely  leave  a  block  bracketed  pthread_cleanup_push() and
       pthread_cleanup_pop() is undefined.  Portable applications should avoid
       doing this.*/
    pthread_cleanup_push(threadDelete, thisPtr);
        try {
            thread->threadFunction();
        }
        // ThreadFunction should handle all exceptions...but just in case...
        catch (const std::exception &err) {
            // std::cout << "Thread '" << thread->GetName() << "' error backstop: " << err.what() << std::endl;
            printf("Thread '%s' error backstop: %s\n", thread->getName().c_str(), err.what());
        }
    pthread_cleanup_pop(0);

    thread->mRunning = false;

    if (thread->isDetached()) {
        delete thread;
    }

    return NULL;
}


void Thread::threadDelete(void *thisPtr) {
    try {
        Thread *thread = (Thread *) (thisPtr);
        delete thread;
    } catch (const std::exception &err) {
        // std::cout << "Thread cleanup backstop: " << err.what() << std::endl;
        printf("Thread cleanup backstop: %s\n", err.what());
    }
}
}
