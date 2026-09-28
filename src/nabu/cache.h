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

#include "table_address.h"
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
    // to exist at one time (normally).
    // Not threadsafe, set before using this object.
    void setLimit(size_t limit);
    size_t getLimit() const;

    // 'addressResolver' is used only on a cache miss, to construct a fresh
    // MetaDataTableImp -- callers navigating a resolved column's own tree
    // should pass that column's own AddressResolver (e.g. via
    // MetaDataTableImp::getTable(), which already does this); any resolver
    // is fine for a column-hash-chain node (root, Chunk layer(s), .clm
    // leaf), since those only use AddressResolver's static methods

    // find the MetaDataTable at the given address; if it does not exist, the
    // shared pointer will be NULL
    std::shared_ptr<MetaDataTableImp> at(const DatabaseImp& database, const TableAddress& ga,
                                        const AddressResolver& addressResolver);
    // find the MetaDataTable at the given address; if it does not exist, a
    // new empty table will be returned
    std::shared_ptr<MetaDataTableImp> find(const Database& database, const TableAddress& ga,
                                           const AddressResolver& addressResolver);

    // update the given table to be most recently used
    void put(std::shared_ptr<MetaDataTableImp> table);

    // remove the table from the cache
    // this does nothing to persistence of the table, it just flushes it from here
    void remove(std::shared_ptr<MetaDataTableImp> table);

    // sets the table at global address as locked
    void lock(const TableAddress& TableAddress);
    void unlock(const TableAddress& TableAddress);

    // disable the culling of the oldest entries from the cache
    void disable();
    void enable();
    bool enabled() const;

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

    std::shared_ptr<MetaDataTableImp> FindImp(const Database& database, const TableAddress& ga,
                                              const AddressResolver& addressResolver, bool enableCreate);
    
    size_t mLimit;

    mutable cor::MMutex mMutex;
    unsigned int mDisable;

    typedef std::list<std::shared_ptr<MetaDataTableImp>> List;
    List mList;
    typedef std::map<TableAddress, List::iterator > Map;
    Map mMap;

    std::set<TableAddress> mLocked;
};


/** class CacheLocker
 *
 */

class CacheLocker
{
public:
    CacheLocker(const MetaDataTableImp* who) : mWho(who)
    {
        Cache::get().lock(mWho->getTableAddress());
    }

    virtual ~CacheLocker()
    {
        Cache::get().unlock(mWho->getTableAddress());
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

