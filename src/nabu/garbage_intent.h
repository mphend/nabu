//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//

#pragma once

#include <memory>
#include <set>
#include <string>
#include <vector>

#include <mcor/mmutex.h>

#include "garbage.h"

namespace nabu
{

/** class GarbageIntent : one operation's durable record of the files it
 *  may leave unused.
 *
 *  This is used for two major purposes:
 *    * It keeps the collector from deleting a file the operation has
 *      just written whose name, a hash of its contents, matches an old
 *      file being collected
 *    * It avoids the need for orphan cleaning on startup by persisting
 *      every deletion candidate, including those not yet queued
 *
 *  Each file the operation is about to write is recorded first, as is
 *  each file its commit will stop using, so that whenever the process
 *  dies, every unused file is in some intent. Records are candidates
 *  only: the collector deletes a file only once nothing uses it. The
 *  file is removed when the operation is over and the collector has
 *  dealt with everything handed to it. Until its commit is published,
 *  each new file is also claimed, so the collector does not delete it.
 */
class GarbageIntent : public std::enable_shared_from_this<GarbageIntent>
{
public:
    // an empty intent, written to 'fileName' once it has a record
    GarbageIntent(Garbage& garbage, const std::string& fileName);
    ~GarbageIntent();

    // a file about to be written: unused if the operation never commits
    void recordNew(const Garbage::Entry& entry);
    // a file the commit will stop using
    void recordOld(const Garbage::Entry& entry);
    void recordOld(const std::set<Garbage::Entry>& entries);

    // the commit is durable: queues the files it stopped using
    void committed();
    // the commit that uses this new data file is published
    void published(const Garbage::Entry& entry);
    // the operation will not commit: queues the files it wrote
    void aborted();
    // queues one new file now, to be deleted unless something uses it by
    // the time the collector comes to it
    void queueNew(const Garbage::Entry& entry);
    // the operation is over, and every new file not queued is in use
    void finish();

    // reads the entries of an intent file left by an earlier process,
    // ignoring a partly written last line
    static void load(const std::string& fileName, std::vector<Garbage::Entry>& entries);

private:
    friend class Garbage;

    Garbage& mGarbage;
    const std::string mFileName;
    mutable cor::MMutex mMutex;
    bool mWritten;
    // recorded, and not yet queued or finished with
    std::set<Garbage::Entry> mNew;
    std::set<Garbage::Entry> mOld;
    // names of new files claimed, until the commit is published
    std::set<std::string> mClaimed;
    // queued, and not yet dealt with by the collector
    size_t mOutstanding;
    // set when an entry of this could not be dealt with, or the collector
    // is destroyed with entries of this still queued: the file is kept
    bool mAbandoned;

    void write(const std::vector<Garbage::Entry>& entries);
    void hand(const std::set<Garbage::Entry>& entries);
    void releaseClaims();
    void releaseClaim(const Garbage::Entry& entry);
    void processed(bool failed);
};

} //  end namespace
