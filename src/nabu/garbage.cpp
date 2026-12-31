//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//
#include <unistd.h>

#include <map>

#include <mcor/mfile.h>
#include <mcor/muuid.h>

#include "context.h"
#include "crash_point.h"
#include "database_imp.h"
#include "filenamer.h"
#include "garbage.h"
#include "garbage_intent.h"
#include "trace.h"

// number of recently deleted files to be kept in a history,
// for debugging use only
static size_t deletedHistorySize = 100;

#define DEBUG 0
#define DEBUG_LOCAL(fmt, ...) \
            do { if (DEBUG) fprintf(stderr, fmt, __VA_ARGS__); } while (0)

namespace nabu {

// Only GarbageIntent queues entries, having already counted them as
// outstanding.
//
// A root goes to the front. Its walk (deleteRoot()) is the only way to
// reach the nodes under it that were never queued themselves: once
// queued, any of its own nodes deleted ahead of it -- the root itself
// above all -- cut those off for good. Files copied in by a sync are
// queued that way, root and all, as they arrive (see
// DatabaseImp::writeFile()), and the copied tree can be in use, and then
// passed over by a later sync, before the collector gets to them.
void Garbage::insert(const Entry &entry, const GarbageIntentPtr &intent) {
    DEBUG_LOCAL("Garbage::insert %s\n", entry.print().c_str());
    cor::ObjectLocker ol(mMutex, "insert");
    if (entry.mType == FileType::eRoot)
        mCurrent.push_front(Item{entry, intent});
    else
        mCurrent.push_back(Item{entry, intent});
    mCondition.signal();
}


GarbageIntentPtr Garbage::newIntent() {
    return std::make_shared<GarbageIntent>(*this,
                                           mDataBase.getFileNamer().intentDirectory() + "/" +
                                           muuid::uuid::random().string() + ".intent");
}


// Only one process ever uses a database, so every intent file found at
// startup belongs to a process that died, or that exited before the
// collector had dealt with everything queued. Every entry is queued again,
// new files and old alike, since which of them the operation's commit
// made unused depends on whether it got that far: the collector's own
// check decides. An address recorded both as a root and as a single
// file is queued as a root, which covers both. (Roots go to the front of
// the queue regardless of the order they are queued in -- see insert().)
void Garbage::recover() {
    std::vector<std::string> fileNames;
    cor::filesystem::findFilenames(mDataBase.getFileNamer().intentDirectory() + "/*.intent", fileNames);

    for (const std::string &fileName : fileNames) {
        std::vector<Entry> entries;
        GarbageIntent::load(fileName, entries);

        std::map<NodeAddress, Entry> unique;
        for (const Entry &entry : entries) {
            auto [i, isNew] = unique.emplace(entry.mNodeAddress, entry);
            if (!isNew && (entry.mType == FileType::eRoot))
                i->second = entry;
        }
        std::set<Entry> all;
        for (auto &kv : unique)
            all.insert(kv.second);

        // owns the file from here; removes it once everything is dealt with
        GarbageIntentPtr intent = std::make_shared<GarbageIntent>(*this, fileName);
        intent->mWritten = true;
        intent->hand(all);
    }
}


size_t Garbage::size() const {
    size_t total = 0;
    cor::ObjectLocker ol(mMutex, "Size");
    return mCurrent.size();
}


// Files retired and not yet removed count as garbage still to deal with.
bool Garbage::isEmpty() const {
    {
        cor::ObjectLocker rl(mReadMutex, "IsEmpty");
        if (!mRetired.empty())
            return false;
    }
    cor::ObjectLocker ol(mMutex, "IsEmpty");
    return mCurrent.empty();
}


void Garbage::waitUntilEmpty() {
    if (!isRunning())
        throw cor::Exception("Garbage::WaitUntilEmpty() -- thread is not running");

    while (!isEmpty())
        usleep(10000);
}


size_t Garbage::emptyAll() {
    size_t n = deleteEntries(0); // delete everything
    return n + removeRetired();
}


void Garbage::emptyAllInteractive() {
    size_t total = size();
    fprintf(stderr, "Emptying %zu files...\n", total);
    if (!isRunning())
        start();
    while (!isEmpty()) {
        size_t n = size();
        fprintf(stderr, "\r%zu of %zu...", total - n, total);
        usleep(250000);
    }
    fprintf(stderr, "\r%zu of %zu...", total, total);
    printf("\n");

    stop();
}


void Garbage::print(std::ostream &os) {
    cor::ObjectLocker ol(mMutex, "Print");
    EntryList::const_iterator ci = mCurrent.begin();
    for (; ci != mCurrent.end(); ci++) {
        os << ci->mEntry << std::endl;
    }
}


void Garbage::printHistory() const {
    cor::ObjectLocker ol(mMutex, "PrintHistory");
    HistoryList::const_iterator i = mHistory.begin();
    for (; i != mHistory.end(); i++) {
        printf("   %s\n", i->c_str());
    }
}


// A file an operation writes is named by its content, so it can have
// the name of an old file that nothing uses, which the collector may be
// deleting at that very moment. The collector would then delete the new
// file. To prevent that, the operation claims the name before the file
// appears under it (GarbageIntent::recordNew()), and releases the claim
// once its commit is published, when a label's head references the file.
//
// The collector's check of a file is in two parts: whether any label's
// head uses it (DatabaseImp::versionInUse(), under no lock of this
// class), and then, under mClaimMutex, whether it is claimed, and if not,
// its removal (removeUnclaimed()). Claiming also takes mClaimMutex, so
// either the claim comes first, and the collector keeps the file, or the
// removal does, and the operation's rename then puts an identical file
// back.
//
// A claim released during a check is still seen by that check: the
// head that now uses the file may have been published after the check
// read it. A claim released before a check began is not, since the head
// was published before the check read it. Checks are numbered as they
// begin, and a claim records the last number given out when it is
// released; it counts for checks with that number or less, and is
// dropped once none of them is still under way.
//
// A label can also come to use a file without writing it, by taking a
// branch's head (see addPendingHead()).
void Garbage::claim(const std::string &fileName) {
    cor::ObjectLocker ol(mClaimMutex, "claim");
    mClaims[fileName].mCount++;
}


void Garbage::release(const std::string &fileName) {
    cor::ObjectLocker ol(mClaimMutex, "release");
    std::map<std::string, Claim>::iterator i = mClaims.find(fileName);
    // DEFENSIVE
    if ((i == mClaims.end()) || (i->second.mCount == 0))
        throw cor::Exception("Garbage::release() -- '%s' was not claimed", fileName.c_str());
    i->second.mCount--;
    i->second.mReleased = mLastCheck;
    if ((i->second.mCount == 0) && mChecks.empty())
        mClaims.erase(i);
}


// A check reads label heads one at a time, so a label created (or a tag
// made) from a branch's head while the check runs can be missed: the
// check may read the new label before it has the head, or not at all,
// and the branch after it has moved on and stopped using a file the new
// label now uses. So the head is added here first, by the operation
// taking it, while it holds the branch's mutex (the branch can't move
// on meanwhile), and the collector looks the file up in each pending
// head along with the claims. Like a claim, a pending head is released
// once the new label is in the label table with it, and still counts for
// the checks that were under way then.
//
// A tag's version needs none of this, as a tag never moves on; nor does
// a version given by number, which only a sync may adopt, with the
// collector locked out.
uint64_t Garbage::addPendingHead(const Version &head) {
    cor::ObjectLocker ol(mClaimMutex, "addPendingHead");
    uint64_t pending = ++mLastPendingHead;
    mPendingHeads[pending].mHead = head;
    return pending;
}


void Garbage::releasePendingHead(uint64_t pending) {
    cor::ObjectLocker ol(mClaimMutex, "releasePendingHead");
    std::map<uint64_t, Pending>::iterator i = mPendingHeads.find(pending);
    // DEFENSIVE
    if ((i == mPendingHeads.end()) || !i->second.mActive)
        throw cor::Exception("Garbage::releasePendingHead() -- %llu is not pending", (unsigned long long) pending);
    if (mChecks.empty()) {
        mPendingHeads.erase(i);
        return;
    }
    i->second.mActive = false;
    i->second.mReleased = mLastCheck;
}


uint64_t Garbage::beginCheck() {
    cor::ObjectLocker ol(mClaimMutex, "beginCheck");
    uint64_t check = ++mLastCheck;
    mChecks.insert(check);
    return check;
}


void Garbage::endCheck(uint64_t check) {
    {
        cor::ObjectLocker ol(mClaimMutex, "endCheck");
        mChecks.erase(mChecks.find(check));
        dropReleased();
    }
    cor::ObjectLocker el(mCheckEndedMutex, "endCheck");
    mCheckEnded.broadcast();
}


// mClaimMutex is held
void Garbage::dropReleased() {
    std::map<std::string, Claim>::iterator i = mClaims.begin();
    while (i != mClaims.end()) {
        if ((i->second.mCount == 0) && (mChecks.empty() || (*mChecks.begin() > i->second.mReleased)))
            i = mClaims.erase(i);
        else
            i++;
    }
    std::map<uint64_t, Pending>::iterator j = mPendingHeads.begin();
    while (j != mPendingHeads.end()) {
        if (!j->second.mActive && (mChecks.empty() || (*mChecks.begin() > j->second.mReleased)))
            j = mPendingHeads.erase(j);
        else
            j++;
    }
}


// A pending head's lookup reads metadata (through the cache), under
// mClaimMutex; nothing that holds the cache's mutex, or a label's, takes
// mClaimMutex, so this can't deadlock. There is seldom any head pending.
//
// A released pending head is kept while any check begun before its
// release is open, and a check stays open while a file it retired waits
// for reads (see removeUnclaimed()) -- long enough for the label that
// took the head to move on, and a later check to delete parts of it. A
// part of it can be gone only if no label uses it and no active pending
// head does, so a released head missing a part is taken to use nothing;
// whatever its label uses now, its current head shows, and every
// removal looks at the current heads first.
bool Garbage::isClaimed(const std::string &fileName, const NodeAddress &ta, uint64_t check) {
    std::map<std::string, Claim>::const_iterator i = mClaims.find(fileName);
    if ((i != mClaims.end()) && ((i->second.mCount != 0) || (i->second.mReleased >= check)))
        return true;
    for (const auto &kv : mPendingHeads) {
        const Pending &pending = kv.second;
        if (pending.mActive) {
            if (mDataBase.headUses(pending.mHead, ta))
                return true;
        } else if (pending.mReleased >= check) {
            try {
                if (mDataBase.headUses(pending.mHead, ta))
                    return true;
            } catch (const cor::Exception &) {
                // part of the head is gone -- see above
            }
        }
    }
    return false;
}


// A file no head uses may still be in use by a read: one that took an
// older head, which the collector no longer sees. So a file is removed
// at once only when every read under way began after the check did; a
// read that began before it may hold any older head, and the file is
// retired instead, and removed once every such read has ended (see
// removeRetired()). A read that begins after the check takes a head
// that is current after it, and a head that new can use the file only
// through a claim or a pending head, which removeRetired() looks at
// again, for the same check.
//
// A retired file keeps its check open (see CheckHold), so that the
// claims and pending heads released after the check began still count
// for it; and its intent, so that the intent's file outlives it.
bool Garbage::removeUnclaimed(const NodeAddress &ta, FileType type, const CheckHoldPtr &hold,
                              const GarbageIntentPtr &intent) {
    const std::string fileName = mDataBase.getFileNamer().nameOf(ta, type);
    cor::ObjectLocker ol(mClaimMutex, "removeUnclaimed");
    if (isClaimed(fileName, ta, hold->mCheck))
        return false;
    {
        cor::ObjectLocker rl(mReadMutex, "removeUnclaimed");
        if (!mReads.empty() && (*mReads.begin() < hold->mCheck)) {
            mRetired.push_back(Retired{ta, type, hold, intent});
            return true;
        }
    }
    bool removed = cor::filesystem::remove(fileName);
    if (removed)
        crashPoint();
    return removed;
}


// Reads and checks are numbered by the one counter, so a read numbered
// below a check began before it. A read takes its number before it takes
// a head, so its head is at least as new as its number.
uint64_t Garbage::beginRead() {
    cor::ObjectLocker rl(mReadMutex, "beginRead");
    uint64_t read = ++mLastCheck;
    mReads.insert(read);
    return read;
}


// Wakes the collector when retired files wait, as this read may have
// been the last one they waited for.
void Garbage::endRead(uint64_t read) {
    bool waiting = false;
    {
        cor::ObjectLocker rl(mReadMutex, "endRead");
        mReads.erase(mReads.find(read));
        waiting = !mRetired.empty();
    }
    if (waiting) {
        cor::ObjectLocker ol(mMutex, "endRead");
        mCondition.signal();
    }
}


// The ready files are taken out under mReadMutex, and dealt with outside
// it: their claims are looked at under mClaimMutex, which is never taken
// inside mReadMutex, and letting a file go can end its check or release
// its intent. A file that can't be removed leaves its intent's file for
// the next startup, as an entry that can't be dealt with does.
size_t Garbage::removeRetired() {
    std::list<Retired> ready;
    {
        cor::ObjectLocker rl(mReadMutex, "removeRetired");
        const uint64_t oldest = mReads.empty() ? UINT64_MAX : *mReads.begin();
        std::list<Retired>::iterator i = mRetired.begin();
        while (i != mRetired.end()) {
            std::list<Retired>::iterator next = std::next(i);
            if (i->mHold->mCheck < oldest)
                ready.splice(ready.end(), mRetired, i);
            i = next;
        }
    }

    size_t removed = 0;
    for (Retired &retired : ready) {
        const std::string fileName = mDataBase.getFileNamer().nameOf(retired.mNodeAddress, retired.mType);
        try {
            // a label that took a pending head since may use the file
            // now; its current head shows it (see isClaimed())
            if (mDataBase.versionInUse(retired.mNodeAddress))
                continue;
            cor::ObjectLocker ol(mClaimMutex, "removeRetired");
            if (!isClaimed(fileName, retired.mNodeAddress, retired.mHold->mCheck) &&
                cor::filesystem::remove(fileName)) {
                removed++;
                crashPoint();
            }
        } catch (const std::exception &err) {
            printf("Garbage -- %s is left for the next startup: %s\n", fileName.c_str(), err.what());
            if (retired.mIntent) {
                cor::ObjectLocker il(retired.mIntent->mMutex, "removeRetired");
                retired.mIntent->mAbandoned = true;
            }
        }
    }
    return removed;
}


Garbage::CheckHold::CheckHold(Garbage &garbage) :
    mGarbage(garbage),
    mCheck(garbage.beginCheck()) {
}


Garbage::CheckHold::~CheckHold() {
    mGarbage.endCheck(mCheck);
}


GarbageCheck::GarbageCheck(Garbage &garbage) :
    mGarbage(garbage),
    mHold(std::make_shared<Garbage::CheckHold>(garbage)) {
}


// The check itself ends once no file it retired is still waiting.
GarbageCheck::~GarbageCheck() {
}


bool GarbageCheck::remove(const NodeAddress &ta, FileType type) {
    return mGarbage.removeUnclaimed(ta, type, mHold, mIntent);
}


ReadGuard::ReadGuard(Garbage &garbage) :
    mGarbage(garbage),
    mRead(garbage.beginRead()) {
}


ReadGuard::~ReadGuard() {
    mGarbage.endRead(mRead);
}


PendingHead::PendingHead(Garbage &garbage, const Version &head) :
    mGarbage(garbage),
    mPending(garbage.addPendingHead(head)) {
}


PendingHead::~PendingHead() {
    try {
        mGarbage.releasePendingHead(mPending);
    } catch (const std::exception &err) {
        printf("PendingHead -- %s\n", err.what());
    }
}


// A sync relies on the lockout to keep every file it finds in use on
// the destination, and so does not copy, from being deleted before the
// sync puts a label on it: a local commit can stop using such a file
// meanwhile. Taking the lockout alone is not enough, as the collector
// looks at it only before each queued entry, and one entry -- a root's
// walk -- goes on checking and deleting files for some time; so does
// cleanOrphans()'s walk. Every deletion is made within a check, and
// every check is begun before the lockout is looked at, so once the
// lockout is taken and no check is under way, none will delete
// anything until it is released. A check begun after the lockout was
// taken sees it, and ends at once.
//
// A check also stays open while a file it retired waits for reads to
// end (see removeUnclaimed()), so the wait lasts until they have.
//
// The wait must not be made by a thread holding a check or a read, or
// anything a check's walk takes (a label's mutex, the cache's).
void Garbage::lock(const std::string &key) {
    cor::lockout<std::string>::lock(key);

    while (true) {
        // a check stays open while a file it retired waits for reads to
        // end, and the collector may not be running to remove it
        removeRetired();

        cor::ObjectLocker el(mCheckEndedMutex, "lock");
        {
            cor::ObjectLocker ol(mClaimMutex, "lock");
            if (mChecks.empty())
                return;
        }
        mCheckEnded.wait(100);
    }
}


void Garbage::onLock() {
    //printf("Garbage collection disabled\n");
}


// Every sync that copied files in is done, so the intent they shared
// can go once the collector has dealt with them.
void Garbage::onUnlock() {
    mDataBase.releaseCopyIntent();
}


Garbage::Garbage(DatabaseImp &database) : cor::Thread("Garbage"),
                                          cor::lockout<std::string>("Garbage"),
                                          mDataBase(database),
                                          mMutex("Garbage", false),
                                          mCondition("Garbage", mMutex),
                                          mClaimMutex("GarbageClaims"),
                                          mLastPendingHead(0),
                                          mLastCheck(0),
                                          mCheckEndedMutex("GarbageCheckEnded", false),
                                          mCheckEnded("GarbageCheckEnded", mCheckEndedMutex),
                                          mReadMutex("GarbageReads", false) {
}


// Entries still queued, and files still retired, are left in their
// intents' files, for the next startup to queue again.
Garbage::~Garbage() {
    if (isRunning())
        stop();

    for (Item &item : mCurrent) {
        cor::ObjectLocker il(item.mIntent->mMutex, "Garbage destructor");
        item.mIntent->mAbandoned = true;
    }
    for (Retired &retired : mRetired) {
        if (!retired.mIntent)
            continue;
        cor::ObjectLocker il(retired.mIntent->mMutex, "Garbage destructor");
        retired.mIntent->mAbandoned = true;
    }
    mRetired.clear();
}


std::string Garbage::Entry::print() const {
    std::string s = mNodeAddress.getLiteral();
    s += "(" + FileNamer::extension(mType) + ")";
    return s;
}


void Garbage::threadFunction() {
    while (!stopNow()) {
        try {
            removeRetired();
            if (isLocked()) {
                sleep(1);
            } else {
                deleteEntries(10);
            }
        } catch (const cor::Exception &err) {
            printf("Error in garbage thread: %s\n", err.what());
            sleep(1);
        }
        //sleep(1);
    }
}


// Files copied in by a sync are queued as they arrive, and are only in
// use once the sync references them; the sync holds this lockout
// throughout, so the lockout is checked before each entry rather than
// only before each pass. Each entry's intent is released outside
// mMutex: the last release can remove its file, or queue entries again.
// An entry that can't be dealt with is dropped rather than tried again
// and again, and its intent's file is kept, for the next startup.
size_t Garbage::deleteEntries(size_t maxDelete) {
    size_t count = 0; // number of files deleted

    cor::ObjectLocker ol(mMutex, "Delete");

    if (!mCurrent.empty() || mCondition.wait(1000)) {
        // Don't hold mutex while calling out (back into mRoot) to avoid deadlock;
        // lists will not invalidate iterators during push_back, etc., so
        // the mutex can be released safely to allow incoming insert()s which
        // will append to the back of the list as it is erased from the front
        // below
        EntryList::iterator fsi = mCurrent.begin();
        EntryList::iterator stop = mCurrent.end();
        ol.unlock();

        while (fsi != stop) {
            // begun before the lockout is looked at: a sync that takes it
            // after that waits for this check to end (see lock()), and
            // claims each file it copies in, which the check sees even
            // once released
            GarbageCheck check(*this);
            if (isLocked())
                break;

            const Entry &entry = fsi->mEntry;
            check.setIntent(fsi->mIntent);
            bool failed = false;
            try {

                // top-down delete of roots
                if (entry.mType == FileType::eRoot) {
                    Trace::printf("Deleting root (%s)\n", entry.mNodeAddress.getLiteral().c_str());
                    mHistory.push_back(entry.print());
                    size_t n = mDataBase.deleteRoot(entry.mNodeAddress, check);
                    Trace::printf("Deleted %ld files from root '%s'\n", n, entry.mNodeAddress.getLiteral().c_str());
                    count += n;
                }

                // delete this file
                if (deleteSingleEntry(entry, check))
                    count++;
            } catch (const std::exception &err) {
                printf("Garbage -- %s is left for the next startup: %s\n", entry.print().c_str(), err.what());
                failed = true;
            }

            GarbageIntentPtr intent;
            {
                cor::ObjectLocker ol2(mMutex, "Delete2");
                intent = std::move(fsi->mIntent);
                fsi = mCurrent.erase(fsi);
            }
            intent->processed(failed);
            intent.reset();

            if ((maxDelete != 0) && (count >= maxDelete)) {
                return count; // enough for now
            }
        }
    }
    return count;
}


bool Garbage::deleteSingleEntry(const Entry &entry, GarbageCheck &check) {
    // delete this file
    Trace::printf("Checking %s (%s)\n", entry.mNodeAddress.getLiteral().c_str(),
                  FileNamer::extension(entry.mType).c_str());
    bool inUse = mDataBase.versionInUse(entry.mNodeAddress);

    Trace::printf("%s is %s\n", entry.mNodeAddress.getLiteral().c_str(), inUse ? "in use" : "not in use");
    bool r = false;
    if (!inUse) {
        std::string s = mDataBase.getFileNamer().nameOf(entry.mNodeAddress, entry.mType);
        Trace::printf("Garbage : deleting file '%s'\n", s.c_str());
        if (check.remove(entry.mNodeAddress, entry.mType)) {
            r = true;
            mHistory.push_back(s);
            if (mHistory.size() > deletedHistorySize)
                mHistory.pop_front();
        }
    }

    return r;
}


bool operator>(const Garbage::Entry &e1, const Garbage::Entry &e2) {
    return e1.mNodeAddress > e2.mNodeAddress;
}


bool operator>=(const Garbage::Entry &e1, const Garbage::Entry &e2) {
    return e1.mNodeAddress >= e2.mNodeAddress;
}


bool operator<(const Garbage::Entry &e1, const Garbage::Entry &e2) {
    return e1.mNodeAddress < e2.mNodeAddress;
}


bool operator<=(const Garbage::Entry &e1, const Garbage::Entry &e2) {
    return e1.mNodeAddress <= e2.mNodeAddress;
}


bool operator==(const Garbage::Entry &e1, const Garbage::Entry &e2) {
    return e1.mNodeAddress == e2.mNodeAddress;
}


bool operator!=(const Garbage::Entry &e1, const Garbage::Entry &e2) {
    return !(e1 == e2);
}


std::ostream& operator<<(std::ostream &os, const Garbage::Entry &e) {
    return os << e.mNodeAddress << " (" << FileNamer::extension(e.mType) << ")";
}


} //  end namespace
