//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//

#include "async_status.h"

#define DEBUG 0
#define DEBUG_LOCAL(fmt, ...) \
            do { if (DEBUG) fprintf(stderr, fmt, __VA_ARGS__); } while (0)

namespace nabu {

AsyncStatus::AsyncStatus() : mMutex("AsyncStatus"), mTotal(0), mProcessed(0), mCount(0), mRunning(false) {
}


AsyncStatus::AsyncStatus(const AsyncStatus &other) : mMutex("AsyncStatus") {
    copy(other);
}


void AsyncStatus::operator=(const AsyncStatus &other) {
    copy(other);
}


size_t AsyncStatus::total() const {
    cor::ObjectLocker ol(mMutex);
    return mTotal;
}


void AsyncStatus::setTotal(size_t x) {
    cor::ObjectLocker ol(mMutex);
    mTotal = x;
}


void AsyncStatus::totalInc(size_t x) {
    cor::ObjectLocker ol(mMutex);
    mTotal += x;
}


size_t AsyncStatus::processed() const {
    cor::ObjectLocker ol(mMutex);
    return mProcessed;
}


void AsyncStatus::setProcessed(size_t x) {
    cor::ObjectLocker ol(mMutex);
    mProcessed = x;
}


void AsyncStatus::processedInc(size_t x) {
    cor::ObjectLocker ol(mMutex);
    mProcessed += x;
}


size_t AsyncStatus::count() const {
    cor::ObjectLocker ol(mMutex);
    return mCount;
}


void AsyncStatus::setCount(size_t x) {
    cor::ObjectLocker ol(mMutex);
    mCount = x;
}


void AsyncStatus::countInc(size_t x) {
    cor::ObjectLocker ol(mMutex);
    mCount += x;
}


bool AsyncStatus::done() const {
    cor::ObjectLocker ol(mMutex);
    return !mRunning;
}


bool AsyncStatus::setRunning(bool b) {
    cor::ObjectLocker ol(mMutex);
    bool old = mRunning;
    mRunning = b;
    return old;
}


// 'other' is read under its own mutex, since another thread may be
// updating it (a caller copies the status of work still running), and the
// values are then stored under this one's. The two mutexes are never held
// together, so no lock order between statuses arises, and copying a status
// onto itself does not lock one mutex twice.
void AsyncStatus::copy(const AsyncStatus &other) {
    size_t total, processed, count;
    bool running;
    {
        cor::ObjectLocker ol(other.mMutex);
        total = other.mTotal;
        processed = other.mProcessed;
        count = other.mCount;
        running = other.mRunning;
    }
    cor::ObjectLocker ol(mMutex);
    mTotal = total;
    mProcessed = processed;
    mCount = count;
    mRunning = running;
}
} //  end namespace
