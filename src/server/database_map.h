//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//
#pragma once

#include <mcor/mmutex.h>
#include <nabu/database_imp.h>


namespace nabu {

enum DatabaseState { eOnline, eOffline };


/** Class DatabaseMap : a threadsafe collection of Nabu database implementations
 *  (that is, actual local databases).
 */
class DatabaseMap
{
public:
    DatabaseMap(const std::string& rootDirectory, int selectTimeoutSec);
    ~DatabaseMap();

    // load map file
    void load();

    // find all databases under 'rootDirectory' and name them based on their subdirectory
    void deduce();

    // return the database at the given name, and its state; throws
    // an exception if not found
    DatabaseState get(const std::string& name, DatabaseImpPtr& database);

    // returns true if database of the given name exists
    bool has(const std::string& name) const;

    // return the names and states of the databases
    void getDatabases(std::map<std::string, DatabaseState>& databases);

    // reverse lookup; sets key to first entry value of 'url'; returns
    // if any key exists
    bool findByUrl(const cor::Url& url, std::string& key);

    // take the database online; ignored if it does not exist
    void goOnline(const std::string& name);
    // take the database offline; ignored if it does not exist
    void goOffline(const std::string& name);

    // add a database; throws if one already exists with that name
    void add(const std::string& name, DatabaseImpPtr newDatabase);

    // remove a database; throws if not found
    void remove(const std::string& name);

    std::string print() const;

    struct Entry
    {
        std::string mName; // name in URL; not the directory
        DatabaseImpPtr mDatabase;
        DatabaseState mState;
    };
    typedef std::map<std::string, Entry> Imp;
    typedef Imp::const_iterator ConstIterator;
    typedef Imp::iterator Iterator;

    Iterator begin(cor::ObjectLocker& ol);
    Iterator end();
    ConstIterator begin(cor::ObjectLocker& ol) const;
    ConstIterator end() const;

private:
    const int mSelectTimeoutSec;
    mutable cor::MMutex mMutex;
    Imp mImp;

    const std::string mRootDirectory;

    // save the map of databases (not the databases themselves)
    void save();

};


}
