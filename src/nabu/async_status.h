//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//

#pragma once

#include <mcor/mmutex.h>

namespace nabu
{

/** class AsyncStatus : thread-safe handling of progress state in iteration routines
     *
    */
class AsyncStatus
{
public:
    AsyncStatus();
    AsyncStatus(const AsyncStatus& other);

    void operator=(const AsyncStatus& other);

    // total number
    size_t total() const;           // get
    void total(size_t x);           // set
    void totalInc(size_t x);        // increment

    // number processed so far
    size_t processed() const;       // get
    void processed(size_t x);       // set
    void processedInc(size_t x);    // increment

    // number identified, altered, etc.
    size_t count() const;           // get
    void count(size_t x);           // set
    void countInc(size_t x);        // increment

    // returns if asynchronous activity is completed
    bool done() const;
    // returns old running state
    bool setRunning(bool running);

    void copy(const AsyncStatus& other);
private:
    mutable cor::MMutex mMutex;
    size_t mTotal;
    size_t mProcessed;
    size_t mCount;
    bool mRunning;
};

} // end namespace
