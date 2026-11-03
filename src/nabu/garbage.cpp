//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//
#include <unistd.h>

#include <mcor/mfile.h>

#include "context.h"
#include "database_imp.h"
#include "filenamer.h"
#include "garbage.h"
#include "trace.h"

// number of recently deleted files to be kept in a history,
// for debugging use only
static size_t deletedHistorySize = 100;

#define DEBUG 0
#define DEBUG_LOCAL(fmt, ...) \
            do { if (DEBUG) fprintf(stderr, fmt, __VA_ARGS__); } while (0)

// uncomment to delete garbage in the context of the insert
//#define DELETE_IMMEDIATELY

namespace nabu {

void Garbage::insert(const Entry &entry) {
    DEBUG_LOCAL("Garbage::insert %s\n", entry.print().c_str());
#ifdef DELETE_IMMEDIATELY
    bool b = deleteSingleEntry(entry);
    DEBUG_LOCAL("   %s\n", b ? "deleted" : "file not found");
#else
    cor::ObjectLocker ol(mMutex, "insert");
    mCurrent.push_back(entry);
#endif
}


void Garbage::insert(const std::set<Entry> &entries) {
    DEBUG_LOCAL("Garbage::insert (set)%s\n", "");
#ifdef DELETE_IMMEDIATELY
    std::set<Entry>::const_iterator i = entries.begin();
    for (; i != entries.end(); i++) {
        deleteSingleEntry(*i);
    }
    DEBUG_LOCAL("Files deleted%s\n", "");
#else
    cor::ObjectLocker ol(mMutex, "insertSet");
    std::set<Entry>::const_iterator i = entries.begin();
    for (; i != entries.end(); i++) {
        mCurrent.push_back(*i);
    }
    mCondition.signal();
#endif
}


size_t Garbage::size() const {
    size_t total = 0;
    cor::ObjectLocker ol(mMutex, "Size");
    return mCurrent.size();
}


bool Garbage::isEmpty() const {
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
    return deleteEntries(0); // delete everything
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
        os << *ci << std::endl;
    }
}


void Garbage::printHistory() const {
    cor::ObjectLocker ol(mMutex, "PrintHistory");
    HistoryList::const_iterator i = mHistory.begin();
    for (; i != mHistory.end(); i++) {
        printf("   %s\n", i->c_str());
    }
}


void Garbage::onLock() {
    //printf("Garbage collection disabled\n");
}


void Garbage::onUnlock() {
    //printf("Garbage collection enabled\n");
}


Garbage::Garbage(DatabaseImp &database) : cor::Thread("Garbage"),
                                          cor::lockout<std::string>("Garbage"),
                                          mDataBase(database),
                                          mMutex("Garbage", false),
                                          mCondition("Garbage", mMutex) {
}


Garbage::~Garbage() {
    if (isRunning())
        stop();
}


std::string Garbage::Entry::print() const {
    std::string s = mTableAddress.getLiteral();
    s += "(" + FileNamer::extension(mType) + ")";
    return s;
}


void Garbage::threadFunction() {
    while (!stopNow()) {
        try {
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
            // top-down delete of roots
            if (fsi->mType == FileType::eRoot) {
                Trace::printf("Deleting root (%s)\n", fsi->mTableAddress.getLiteral().c_str());
                mHistory.push_back(fsi->print());
                size_t n = mDataBase.deleteRoot(fsi->mTableAddress);
                Trace::printf("Deleted %ld files from root '%s'\n", n, fsi->mTableAddress.getLiteral().c_str());
                count += n;
            }

            // delete this file
            if (deleteSingleEntry(*fsi))
                count++;

            {
                cor::ObjectLocker ol2(mMutex, "Delete2");
                fsi = mCurrent.erase(fsi);
            }

            if ((maxDelete != 0) && (count >= maxDelete)) {
                return count; // enough for now
            }
        }
    }
    return count;
}


bool Garbage::deleteSingleEntry(const Entry &entry) {
    // delete this file
    Trace::printf("Checking %s (%s)\n", entry.mTableAddress.getLiteral().c_str(),
                  FileNamer::extension(entry.mType).c_str());
    bool inUse = mDataBase.versionInUse(entry.mTableAddress);

    Trace::printf("%s is %s\n", entry.mTableAddress.getLiteral().c_str(), inUse ? "in use" : "not in use");
    bool r = false;
    if (!inUse) {
        std::string s = mDataBase.getFileNamer().nameOf(entry.mTableAddress, entry.mType);
        Trace::printf("Garbage : deleting file '%s'\n", s.c_str());
        if (cor::filesystem::remove(s)) {
            r = true;
            mHistory.push_back(s);
            if (mHistory.size() > deletedHistorySize)
                mHistory.pop_front();
        }
    }

    return r;
}


bool operator>(const Garbage::Entry &e1, const Garbage::Entry &e2) {
    return e1.mTableAddress > e2.mTableAddress;
}


bool operator>=(const Garbage::Entry &e1, const Garbage::Entry &e2) {
    return e1.mTableAddress >= e2.mTableAddress;
}


bool operator<(const Garbage::Entry &e1, const Garbage::Entry &e2) {
    return e1.mTableAddress < e2.mTableAddress;
}


bool operator<=(const Garbage::Entry &e1, const Garbage::Entry &e2) {
    return e1.mTableAddress <= e2.mTableAddress;
}


bool operator==(const Garbage::Entry &e1, const Garbage::Entry &e2) {
    return e1.mTableAddress == e2.mTableAddress;
}


bool operator!=(const Garbage::Entry &e1, const Garbage::Entry &e2) {
    return !(e1 == e2);
}


std::ostream& operator<<(std::ostream &os, const Garbage::Entry &e) {
    return os << e.mTableAddress << " (" << FileNamer::extension(e.mType) << ")";
}


} //  end namespace
