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


void AsyncStatus::copy(const AsyncStatus &other) {
    cor::ObjectLocker ol(mMutex);
    mTotal = other.mTotal;
    mProcessed = other.mProcessed;
    mCount = other.mCount;
    mRunning = other.mRunning;
}
} //  end namespace
