//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//

#pragma once

#include <list>
#include <map>
#include <memory>
#include <string>
#include <set>

#include <mcor/mcondition.h>
#include <mcor/timerange.h>

#include "database.h"
#include "exception.h"
#include "node_address.h"
#include "metadata_table.h"

namespace nabu
{

class MetaDataTableImp;

/** class Cache : keeps a cache of most-recently used MetaData tables
 *
 *  This has nothing to do with Data. The reason this exists is to limit
 *  the number of metadata tables in memory, which would otherwise grow
 *  unbounded with operation time.
 *
 */

class Cache
{
public:
    static Cache& get(); // get the one-and-only instance

    // sets the size of the cache -- the number of metadata tables allowed
    // to exist at one time.
    // Not threadsafe, set before using this object.
    void setLimit(size_t limit);
    size_t getLimit() const;

    // find the MetaDataTable at the given address; if it does not exist, the
    // shared pointer will be NULL
    std::shared_ptr<MetaDataTableImp> at(const DatabaseImp& database, const NodeAddress& ga);

    // find the MetaDataTable at the given address. A table is returned for:
    //   * a nil version -- a brand-new, empty table is born;
    //   * a version already in the Cache -- read from disk earlier, or
    //     created in memory and not yet persisted;
    //   * a version with a file on disk in 'database'.
    // Anything else -- a real version with no file and not in the Cache --
    // returns a NULL shared pointer; no empty table is made for it.
    std::shared_ptr<MetaDataTableImp> find(const Database& database, const NodeAddress& ga);

    // find(), for callers to which a missing table is damage: throws a
    // FatalException rather than returning NULL. Only a garbage collector
    // walk, to which a missing table means one already collected, uses
    // find() directly.
    std::shared_ptr<MetaDataTableImp> findAndAssert(const Database& database, const NodeAddress& ga)
    {
        std::shared_ptr<MetaDataTableImp> table = find(database, ga);
        if (!table)
            throw FatalException(database.getUrl(), "Cache::findAndAssert() -- no table at '%s'",
                                 ga.getLiteral().c_str());
        return table;
    }

    // update the given table to be most recently used
    void put(std::shared_ptr<MetaDataTableImp> table);

    // remove the table from the cache
    // this does nothing to persistence of the table, it just flushes it from here
    void remove(std::shared_ptr<MetaDataTableImp> table);

    // sets the table at global address as locked
    void lock(const NodeAddress& NodeAddress);
    void unlock(const NodeAddress& NodeAddress);

    // disable the culling of the oldest entries from the cache
    void disable();
    void enable();
    bool isEnabled() const;

    // print the cache contents
    void print() const;

    // return the cache size
    size_t size() const;

    // print just the locked addresses
    void printLock() const;

private:
    Cache();
    ~Cache();

    void cullOldest();

    std::shared_ptr<MetaDataTableImp> FindImp(const Database& database, const NodeAddress& ga, bool enableCreate);
    
    size_t mLimit;

    mutable cor::MMutex mMutex;
    unsigned int mDisable;

    typedef std::list<std::shared_ptr<MetaDataTableImp>> List;
    List mList;
    typedef std::map<NodeAddress, List::iterator > Map;
    Map mMap;

    std::set<NodeAddress> mLocked;
};


/** class CacheLocker
 *
 */

class CacheLocker
{
public:
    CacheLocker(const MetaDataTableImp* who) : mWho(who)
    {
        Cache::get().lock(mWho->getNodeAddress());
    }

    virtual ~CacheLocker()
    {
        Cache::get().unlock(mWho->getNodeAddress());
    }
private:
    const MetaDataTableImp* mWho;
};


/** class CacheDisabler
 *
 */

class CacheDisabler
{
public:
    CacheDisabler()
    {
        Cache::get().disable();
    }

    virtual ~CacheDisabler()
    {
        Cache::get().enable();
    }
private:
    MetaDataTableImp* mWho;
};

}

