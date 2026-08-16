//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//

#pragma once

#include <mcor/mthread.h>

namespace nabu
{

class DatabaseImp;

/** class JournalThread : thread that flushes all journals from a Nabu root
 *
 */
class JournalThread : public cor::Thread
{
public:
    JournalThread(DatabaseImp& database);
    ~JournalThread();

private:
    DatabaseImp& mDataBase;

    void ThreadFunction();

};

} // end namespace
