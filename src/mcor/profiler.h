//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//

#pragma once

#include <map>
#include <time.h>
#include <string>

#include <mcor/mmutex.h>

namespace cor {
/** Class profiler : use to roughly figure out where time is going; counts
    wall clock time, not CPU time.

    Also can tally counts of events.

 
    Use as so:

     cor::Profiler p;

     p.start("t1");
     for( size_t i = 0; i < 100000000; i++);
     p.stop("t1");

     // note nesting is OK; but not with same key

     p.start("t2");
     for( size_t i = 0; i < 200000000; i++)
         if (( i % 1000) == 0)
             p.Count("Millennium");
     p.start("t3");
     for( size_t i = 0; i < 200000000; i++);
     p.stop("t2");
     p.stop("t3");

     std::cout << p << std::endl;
 */

class Profiler {
public:
    Profiler();

    virtual ~Profiler();

    // start profiling 'what'
    void start(const std::string &what);

    // stop profiling 'what'
    void stop(const std::string &what);

    // increment count of 'what'
    void count(const std::string &what);

    // clear counts and times
    void clear();

    // dump the results
    friend std::ostream &operator<<(std::ostream &, const Profiler &p);

private:
    struct timespec mClock;

    // bookkeeping
    struct imp {
        timespec mStart; // when we started last
        timespec mDuration; // total so far
    };

    mutable MMutex mMutex;
    typedef std::map<std::string, imp> BaseMap;
    BaseMap mTally;

    typedef std::map<std::string, size_t> CountMap;
    CountMap mCounts;
};

std::ostream &operator<<(std::ostream &, const Profiler &p);
}
