//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//

#pragma once

#include <string>

#include "mmutex.h"
#include "mtime.h"

namespace cor {
/** class MCondition
 *
 */

class MCondition {
public:
    MCondition(const std::string &name, MMutex &mutex);

    virtual ~MCondition();

    // returns false on timeout, true otherwise
    bool wait(int msec);

    bool wait(const cor::Time &wallClockTime);

    static bool sleepUntil(const cor::Time &wallClockTime);

    void wait(); // indefinite wait

    void signal() throw();

    // wakes every thread currently blocked in wait(), rather than just one
    void broadcast() throw();

private:
    const std::string mName;
    pthread_cond_t mCondition;
    MMutex &mMutex;
};
}
