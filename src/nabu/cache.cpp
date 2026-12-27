//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//

#include "cache.h"
#include "database_imp.h"
#include "exception.h"
#include "metadata_table.h"
#include "profiler.h"

#define DEBUG 0
#define DEBUG_LOCAL(fmt, ...) \
            do { if (DEBUG) fprintf(stderr, fmt, __VA_ARGS__); } while (0)

namespace nabu {
Cache::Cache() : mLimit(1000),
                 mMutex("Cache"),
                 mDisable(0) {
}


Cache::~Cache() {
}


Cache &Cache::get() {
    static Cache *instance = 0;
    if (instance == 0) {
        instance = new Cache;
    }
    return *instance;
}


void Cache::setLimit(size_t limit) {
    mLimit = limit;
}


size_t Cache::getLimit() const {
    return mLimit;
}


void Cache::lock(const NodeAddress &NodeAddress) {
    cor::ObjectLocker ol(mMutex, "Cache::Lock");
    //printf("Locking %s\n", NodeAddress.getLiteral().c_str());
    mLocked.insert(NodeAddress);
}


void Cache::unlock(const NodeAddress &NodeAddress) {
    cor::ObjectLocker ol(mMutex, "Cache::Unlock");
    //printf("Unlocking %s\n", NodeAddress.getLiteral().c_str());
    mLocked.erase(NodeAddress);
}


void Cache::disable() {
    cor::ObjectLocker ol(mMutex, "Cache::Disable");
    mDisable++;
}


void Cache::enable() {
    cor::ObjectLocker ol(mMutex, "Cache::Enable");
    if (mDisable == 0) // DEFENSIVE
        throw cor::Exception("Cache::Enable() -- Disable count is 0 already\n");
    mDisable--;

    // if transitioning to enabled, go ahead and cull the cache
    if (mDisable == 0)
        cullOldest();
}


bool Cache::isEnabled() const {
    cor::ObjectLocker ol(mMutex, "Cache::Enabled");
    return mDisable == 0;
}


MetaDataTable Cache::find(const Database &database, const NodeAddress &ta) {
    return FindImp(database, ta, true);
}


MetaDataTable Cache::at(const DatabaseImp &database, const NodeAddress &ta) {
    return FindImp(database, ta, false);
}


void Cache::print() const {
    cor::ObjectLocker ol(mMutex, "Cache::Print");

    printf("Table (size %zu):\n", mMap.size());
    Map::const_iterator i = mMap.begin();
    for (; i != mMap.end(); i++) {
        printf("%s\n", i->first.getLiteral().c_str());
        List::iterator li = i->second;
        printf("   %s\n", (*li)->getLiteral().c_str());
    }
    printf("List (size %zu):\n", mList.size());
    List::const_iterator li = mList.begin();
    for (; li != mList.end(); li++) {
        printf("%s\n", (*li)->getLiteral().c_str());
    }
}


size_t Cache::size() const {
    cor::ObjectLocker ol(mMutex, "Cache::Size");

    if (mMap.size() != mList.size())
        throw FatalException(cor::Url(), // no specific database
                             "Cache::Size() -- sanity check failed, mMap.size = %ld, mList.size == %ld\n", mMap.size(),
                             mList.size());

    return mMap.size();
}


void Cache::printLock() const {
    cor::ObjectLocker ol(mMutex, "Cache::PrintLock");

    std::cout << "Locked tables:" << std::endl;
    std::set<NodeAddress>::const_iterator i = mLocked.begin();
    for (; i != mLocked.end(); i++) {
        std::cout << i->getLiteral() << std::endl;
    }
}


void Cache::put(MetaDataTable table) {
    DEBUG_LOCAL("Cache::Put (%s)\n", table->getNodeAddress().getLiteral().c_str());
    cor::ObjectLocker ol(mMutex, "Cache::Put");

    Map::iterator mi = mMap.find(table->getNodeAddress());
    if (mi == mMap.end()) {
        cullOldest();
    } else {
        // already in table; reorder to most recent
        List::iterator li = mMap[table->getNodeAddress()];
        mList.erase(li);
    }

    mList.push_back(table);
    List::iterator i = mList.end();
    mMap[table->getNodeAddress()] = --i;

    // SANITY
    if ((*mMap[table->getNodeAddress()])->getNodeAddress() != table->getNodeAddress())
        throw FatalException(cor::Url(), // no specific database
                             "Sanity failure in cache Put()");
}


void Cache::remove(std::shared_ptr<MetaDataTableImp> table) {
    DEBUG_LOCAL("Cache::Remove (%s)\n", table->getNodeAddress().getLiteral().c_str());
    cor::ObjectLocker ol(mMutex, "Cache::Remove");

    Map::iterator mi = mMap.find(table->getNodeAddress());
    if (mi == mMap.end()) {
        // miss
        return;
    } else {
        List::iterator li = mi->second;
        mMap.erase(mi);
        mList.erase(li);
    }
}


void Cache::cullOldest() {
    while (isEnabled() && mMap.size() >= mLimit) {
        // find oldest from List
        List::iterator oI = mList.begin();
        NodeAddress ta = (*oI)->getNodeAddress();
        while (mLocked.find(ta) != mLocked.end()) {
            oI++; // item is locked, skip it

            // DEFENSIVE
            if (oI == mList.end())
                throw FatalException(cor::Url(), // no specific database
                                     "All items locked in cache but limit is exceeded (need a bigger cache)");

            ta = (*oI)->getNodeAddress();
        }

        MetaDataTable oldest = *oI;
        // SANITY -- exception will be thrown below, but print() would fault, so do it here
        if (mMap.find(oldest->getNodeAddress()) == mMap.end()) {
            printf("\n##### Cache error ####\n\n");
            printf("oldest in list not found in map\n");
            printf("Cache dump:\n");
            print();
        }
        mList.erase(oI);

        getProfiler().count("Unload Table");
        DEBUG_LOCAL("Unloaded %s\n", oldest->getNodeAddress().getLiteral().c_str());

        // DEFENSIVE
        if (mMap.erase(oldest->getNodeAddress()) != 1) {
            printf("\n##### Cache error ####\n\n");
            printf("erase failed\n");
            throw FatalException(cor::Url(), // no specific database
                                 "Cache::Put() -- erase of oldest element '%s' from List not found in Map",
                                 oldest->getNodeAddress().getLiteral().c_str());
        }
    }
}


MetaDataTable Cache::FindImp(const Database &database, const NodeAddress &ta, bool enableCreate) {
    DEBUG_LOCAL("Cache::Find (%s)\n", ta.getLiteral().c_str());
    cor::ObjectLocker ol(mMutex, "Cache::FindImp");

    // a brand-new bucket has no file to load, and is neither looked up nor
    // cached: its (path, nil version) identity is the same for every new
    // bucket of that path in every column and database, and its owner
    // replaces it at once with a table under a fresh version
    if (ta.getVersion().invalid()) {
        if (!enableCreate)
            return MetaDataTable();
        if (ta.getLayer() == NodeAddress::kInvalidLayer) // DEFENSIVE
            throw cor::Exception("Cache::FindImp() -- table address '%s' has no layer set", ta.getLiteral().c_str());
        return MetaDataTable(new MetaDataTableImp(ta));
    }

    Map::iterator oi = mMap.find(ta);
    if (oi == mMap.end()) {
        DEBUG_LOCAL("Cache miss%s\n", "");

        //return MetaDataTable(NULL);
        // DEFENSIVE
        if (ta.getLayer() == NodeAddress::kInvalidLayer)
            throw cor::Exception("Cache::FindImp() -- table address '%s' has no layer set", ta.getLiteral().c_str());
        MetaDataTable table = MetaDataTable(new MetaDataTableImp(ta));

        // a real version that has no file is never stood in for by an empty
        // table: the Cache is shared by every database in the process and
        // keyed without the database, so an empty table cached here would be
        // handed to any other database holding the same, intact node
        if (!table->load(database))
            return MetaDataTable();
        //printf("Loaded %s\n", sub->getLiteral().c_str());
        //sub->PrintAll(std::cout);
        put(table);
        return table;
    } else {
        DEBUG_LOCAL("Cache hit for %s: %s\n",
                    ta.getLiteral().c_str(),
                    oi->first.getLiteral().c_str());
    }

    return *(oi->second);
}
} // end namespace
