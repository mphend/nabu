//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//

#pragma once

#include <set>

#include "mmutex.h"

/* template class Lockout
 *
 * maintains a set of unique keys, with callbacks to:
 *    OnLock on the transition from empty to non-empty
 *    OnUnlock() on the transition from non-empty to empty
 *
 * Named after the idea of each worker having their own lock to make sure a piece
 * of machinery does not start without their permission (because, for instance, they
 * are crawling around inside it).
 */

namespace cor {
template<class KeyType>
class lockout {
public:
    lockout(const std::string &name);

    virtual ~lockout();

    void lock(const KeyType &key);

    void unlock(const KeyType &key);

    bool isLocked() const;

protected:
    typedef std::set<KeyType> KeySet;
    mutable MMutex mMutex;
    KeySet mKeySet;

    // called on transition from empty to non-empty
    virtual void onLock() {
    }


    // called on transition from non-empty to empty
    virtual void onUnlock() {
    }
};


template<class KeyType>
lockout<KeyType>::lockout(const std::string &name) : mMutex(name + "_lockout_mutex") {
}


template<class KeyType>
lockout<KeyType>::~lockout() {
}


template<class KeyType>
void
lockout<KeyType>::lock(const KeyType &key) {
    cor::ObjectLocker locker(mMutex);

    bool empty = mKeySet.empty();
    mKeySet.insert(key);
    if (empty)
        onLock();
}


template<class KeyType>
void
lockout<KeyType>::unlock(const KeyType &key) {
    cor::ObjectLocker locker(mMutex);

    bool notEmpty = !mKeySet.empty();
    mKeySet.erase(key);
    if (notEmpty && mKeySet.empty())
        onUnlock();
}


template<class KeyType>
bool
lockout<KeyType>::isLocked() const {
    cor::ObjectLocker locker(mMutex);
    return !mKeySet.empty();
}
}
