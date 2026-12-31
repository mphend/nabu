//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//

#pragma once

#include <atomic>
#include <cstdint>
#include <list>
#include <map>
#include <memory>
#include <set>
#include <string>
#include <vector>


#include <mcor/lockout.h>
#include <mcor/mcondition.h>
#include <mcor/mmutex.h>
#include <mcor/mthread.h>

#include "private_types.h"
#include "node_address.h"

namespace nabu
{

class DatabaseImp;
class GarbageCheck;
class GarbageIntent;
class PendingHead;
class ReadGuard;
typedef std::shared_ptr<GarbageIntent> GarbageIntentPtr;

/** class Garbage : Singleton threadsafe set of files to be considered for deletion
 *  because they have dropped at least one reference; files without any references
 *  are permanently deleted.
 *
 *  Every queued entry comes from a GarbageIntent, the on-disk record
 *  that keeps it from being lost if the process dies first.
 */
class Garbage : public cor::Thread, public cor::lockout<std::string>
{
public:
    Garbage(DatabaseImp& database);
    virtual ~Garbage();

    struct Entry {
        Entry() : mType(FileType::eData) {}
        Entry(const NodeAddress& ga, FileType type ) : mNodeAddress(ga), mType(type) {}

        NodeAddress mNodeAddress;
        FileType mType;

        std::string print() const;
    };
    typedef std::map<NodeAddress, Garbage::Entry> EntryMap;

    // a new intent, for one operation's files
    GarbageIntentPtr newIntent();

    // queues every entry of every intent left on disk by an earlier
    // process; called at startup
    void recover();

    size_t size() const;
    bool isEmpty() const;

    // waits until all garbage is emptied
    void waitUntilEmpty();

    // synchronous call to empty garbage in the context of caller's thread;
    // this thread must not be running
    size_t emptyAll();

    // EmptyAll() and print progress to os
    void emptyAllInteractive();

    // for debug use only, this is not threadsafe
    void print(std::ostream& os);

    void printHistory() const;

    // takes the lockout, then waits until no check of files is under way,
    // so that nothing is deleted from the time it returns until unlock()
    void lock(const std::string& key);

    // cor::Lockout
    void onLock();
    void onUnlock();

private:
    friend class GarbageCheck;
    friend class GarbageIntent;
    friend class PendingHead;
    friend class ReadGuard;

    Garbage(const Garbage& other);

    // queues 'entry', recorded in 'intent', to be deleted if unused
    void insert(const Entry& entry, const GarbageIntentPtr& intent);

    DatabaseImp& mDataBase;

    struct Item {
        Entry mEntry;
        GarbageIntentPtr mIntent;
    };
    typedef std::list<Item> EntryList;

    // this mutex is not held by the background thread except to
    // access iterators. This is made safe by the public functions
    // not being able to do anything that invalidate those iterators.
    mutable cor::MMutex mMutex;
    cor::MCondition mCondition;
    EntryList mCurrent;

    void threadFunction();

    // deletes up to maxDelete files and returns the number of items actually deleted
    size_t deleteEntries(size_t maxDelete);
\
    // deletes file for the given entry
    bool deleteSingleEntry(const Entry& entry, GarbageCheck& check);

    // list of some recently deleted files, for debugging use only
    typedef std::list<std::string> HistoryList;
    HistoryList mHistory;

    // Files written by operations whose commits are not yet published,
    // by name, and the checks under way -- see claim()
    struct Claim {
        size_t mCount = 0;          // intents claiming the file now
        uint64_t mReleased = 0;     // mLastCheck when last released
    };
    mutable cor::MMutex mClaimMutex;
    std::map<std::string, Claim> mClaims;
    // Heads being adopted by new labels, by number -- see addPendingHead()
    struct Pending {
        Version mHead;
        bool mActive = true;
        uint64_t mReleased = 0;     // mLastCheck when released
    };
    std::map<uint64_t, Pending> mPendingHeads;
    uint64_t mLastPendingHead;
    // numbers checks and reads alike -- see beginRead()
    std::atomic<uint64_t> mLastCheck;
    std::multiset<uint64_t> mChecks;
    // signalled when a check ends -- see lock()
    cor::MMutex mCheckEndedMutex;
    cor::MCondition mCheckEnded;

    // A check under way, kept open while any file it retired waits
    struct CheckHold {
        CheckHold(Garbage& garbage);
        ~CheckHold();
        Garbage& mGarbage;
        const uint64_t mCheck;
    };
    typedef std::shared_ptr<CheckHold> CheckHoldPtr;

    // Reads under way, by number, and files found unused while an older
    // read was under way -- see beginRead()
    struct Retired {
        NodeAddress mNodeAddress;
        FileType mType;
        CheckHoldPtr mHold;
        GarbageIntentPtr mIntent;   // null for cleanOrphans()'s files
    };
    mutable cor::MMutex mReadMutex;
    std::multiset<uint64_t> mReads;
    std::list<Retired> mRetired;

    uint64_t beginRead();
    void endRead(uint64_t read);
    // removes each retired file no read under way can still use; returns
    // the number removed
    size_t removeRetired();

    void claim(const std::string& fileName);
    void release(const std::string& fileName);
    uint64_t addPendingHead(const Version& head);
    void releasePendingHead(uint64_t pending);
    uint64_t beginCheck();
    void endCheck(uint64_t check);
    // whether the file of 'ta' is claimed, or used by a pending head, for
    // 'check'; mClaimMutex is held
    bool isClaimed(const std::string& fileName, const NodeAddress& ta, uint64_t check);
    bool removeUnclaimed(const NodeAddress& ta, FileType type, const CheckHoldPtr& hold,
                         const GarbageIntentPtr& intent);
    void dropReleased();
};


/** class GarbageCheck : one check of whether files are unused, from
 *  before it reads any label's head until after its last removal
 */
class GarbageCheck
{
public:
    GarbageCheck(Garbage& garbage);
    ~GarbageCheck();

    // removes the file of 'ta', of 'type', unless an operation in flight
    // has written it, or a label is adopting a head that uses it; returns
    // whether it was removed, or will be once no read that may use it is
    // under way
    bool remove(const NodeAddress& ta, FileType type);

    // the intent whose entry this check deals with, kept until every file
    // the check removes is gone
    void setIntent(const GarbageIntentPtr& intent) { mIntent = intent; }

private:
    GarbageCheck(const GarbageCheck&) = delete;
    GarbageCheck& operator=(const GarbageCheck&) = delete;

    Garbage& mGarbage;
    Garbage::CheckHoldPtr mHold;
    GarbageIntentPtr mIntent;
};


/** class ReadGuard : one read of label heads, from before it takes a head
 *  until it is done with it; nothing such a head uses is deleted meanwhile
 */
class ReadGuard
{
public:
    ReadGuard(Garbage& garbage);
    ~ReadGuard();

private:
    ReadGuard(const ReadGuard&) = delete;
    ReadGuard& operator=(const ReadGuard&) = delete;

    Garbage& mGarbage;
    const uint64_t mRead;
};


/** class PendingHead : a branch's head that a new label is taking, kept
 *  from collection until the label has it
 */
class PendingHead
{
public:
    PendingHead(Garbage& garbage, const Version& head);
    ~PendingHead();

private:
    PendingHead(const PendingHead&) = delete;
    PendingHead& operator=(const PendingHead&) = delete;

    Garbage& mGarbage;
    const uint64_t mPending;
};

bool operator>(const Garbage::Entry& e1, const Garbage::Entry& e2);
bool operator>=(const Garbage::Entry& e1, const Garbage::Entry& e2);
bool operator<(const Garbage::Entry& e1, const Garbage::Entry& e2);
bool operator<=(const Garbage::Entry& e1, const Garbage::Entry& e2);
bool operator==(const Garbage::Entry& e1, const Garbage::Entry& e2);
bool operator!=(const Garbage::Entry& e1, const Garbage::Entry& e2);
std::ostream& operator<<(std::ostream& os, const Garbage::Entry& e);

} // end namespace
