//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//

#pragma once

#include <list>
#include <string>


#include <mcor/lockout.h>
#include <mcor/mcondition.h>
#include <mcor/mmutex.h>
#include <mcor/mthread.h>

#include "private_types.h"
#include "node_address.h"

namespace nabu
{

class DatabaseImp;

/** class Garbage : Singleton threadsafe set of files to be deleted
 *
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

    void insert(const Entry& entry);
    void insert(const std::set<Entry>& entries);

    // protects 'ta' from reclamation regardless of tree-reachability, for
    // as long as any pin on it remains outstanding (refcounted -- see
    // the comment above pin()'s definition for why). Used by an in-flight
    // write to hold a newly-written, content-addressed file open against
    // concurrent collection before its metadata commit has published a
    // tree reference to it.
    void pin(const NodeAddress& ta);
    void unpin(const NodeAddress& ta);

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

    // cor::Lockout
    void onLock();
    void onUnlock();

private:
    Garbage(const Garbage& other);

    DatabaseImp& mDataBase;

    typedef std::list<Entry> EntryList;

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
    bool deleteSingleEntry(const Entry& entry);

    bool isPinned(const NodeAddress& ta) const;

    // list of some recently deleted files, for debugging use only
    typedef std::list<std::string> HistoryList;
    HistoryList mHistory;

    // refcount per pinned address -- see pin()'s comment
    std::map<NodeAddress, size_t> mPinned;
};

bool operator>(const Garbage::Entry& e1, const Garbage::Entry& e2);
bool operator>=(const Garbage::Entry& e1, const Garbage::Entry& e2);
bool operator<(const Garbage::Entry& e1, const Garbage::Entry& e2);
bool operator<=(const Garbage::Entry& e1, const Garbage::Entry& e2);
bool operator==(const Garbage::Entry& e1, const Garbage::Entry& e2);
bool operator!=(const Garbage::Entry& e1, const Garbage::Entry& e2);
std::ostream& operator<<(std::ostream& os, const Garbage::Entry& e);

} // end namespace
