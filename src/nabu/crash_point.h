//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//

#pragma once

#include <unistd.h>

#include <atomic>

namespace nabu
{

// For tests of recovery from a process dying part way through an
// operation. crashPoint() is called after each change to a database's
// files; once crashCountdown is set to n > 0, the n'th call ends the
// process at once, with kCrashExitCode and no cleanup.
inline std::atomic<long> crashCountdown{0};
constexpr int kCrashExitCode = 77;

inline void crashPoint() {
    if ((crashCountdown.load(std::memory_order_relaxed) > 0) && (--crashCountdown == 0))
        _exit(kCrashExitCode);
}

} // end namespace
