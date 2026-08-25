//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//

#include <mcor/json_safe_file.h>
#include <mcor/strutil.h>
#include <mcor/url.h>
#include <json/value.h>

#include "database.h"
#include "database_map.h"

namespace nabu {


DatabaseMap::DatabaseMap(const std::string &rootDirectory, int selectTimeoutSec) : mSelectTimeoutSec(selectTimeoutSec),
    mMutex("DatabaseMap"),
    mRootDirectory(rootDirectory) {
}


DatabaseMap::~DatabaseMap() {
}


void DatabaseMap::load() {
    cor::ObjectLocker ol(mMutex, "DatabaseMap::Load");

    Json::SafeJsonFile file(mRootDirectory + "/publish.*.json");

    if (!file.load())
        throw cor::Exception("DatabaseMap::Load() -- no publish file loadable at %s\n", mRootDirectory.c_str());

    Json::ValueIterator i = file.mRoot.begin();
    for (; i != file.mRoot.end(); i++) {
        std::string key = i.key().asString();
        std::string path = (*i).asString();

        DatabaseImpPtr db(new nabu::server::Database(path, mSelectTimeoutSec));
        add(key, db);
    }
}


void DatabaseMap::deduce() {
    // find all nabu directories under rootDirectory
    std::vector<std::string> v;
    cor::filesystem::findFilenames(mRootDirectory + "/*/.nabu/instance.cfg", v);
    if (v.empty())
        cor::filesystem::findFilenames(mRootDirectory + "/.nabu/instance.cfg", v);

    for (size_t i = 0; i < v.size(); i++) {
        std::vector<std::string> path;
        cor::filesystem::canonicalPath(v[i], path);
        path.pop_back(); // remove ".instance.cfg"
        path.pop_back(); // remove ".nabu"
        std::string rootPath = "/" + cor::join(path, '/');
        // SANITY
        if (path.size() < 2)
            throw cor::Exception("DatabaseMap::Discover() -- path '%s' too short", v[0].c_str());

        try {
            Json::Reader reader;
            std::ifstream ifs(v[i]);
            Json::Value root;
            if (!reader.parse(ifs, root)) {
                printf("Skipping %s due to bad 'instance.cfg': %s\n",
                       rootPath.c_str(),
                       reader.getFormattedErrorMessages().c_str());
                continue;
            }

            // default key is last part of path name, unless specified otherwise
            std::string key = path[path.size() - 1];
            DatabaseImpPtr db(new nabu::server::Database(rootPath, mSelectTimeoutSec));
            add(key, db);
        } catch (const cor::Exception &err) {
            printf("Error adding discovered database at '%s': %s\n", rootPath.c_str(), err.what());
        }
    }
}


void DatabaseMap::save() {
    cor::ObjectLocker ol(mMutex, "DatabaseMap::Save");

    Json::SafeJsonFile file(mRootDirectory + "/publish.*.json");
    file.load(); // discard contents; just needs to find next version to write

    Imp::const_iterator i = mImp.begin();
    for (; i != mImp.end(); i++) {
        cor::Url url(i->second.mDatabase->getUrl());
        file.mRoot[i->first] = "/" + url.getResource();
    }

    file.save();
}


DatabaseState DatabaseMap::get(const std::string &name, DatabaseImpPtr &database) {
    cor::ObjectLocker ol(mMutex, "DatabaseMap::get");
    Imp::iterator i = mImp.find(name);
    if (i == mImp.end())
        throw cor::Exception("No such database '%s'", name.c_str());

    database = i->second.mDatabase;
    return i->second.mState;
}


bool DatabaseMap::has(const std::string &name) const {
    cor::ObjectLocker ol(mMutex, "DatabaseMap::get");
    return mImp.find(name) != mImp.end();
}


void DatabaseMap::getDatabases(std::map<std::string, DatabaseState> &databases) {
    cor::ObjectLocker ol(mMutex, "DatabaseMap::getDatabases");

    Imp::iterator i = mImp.begin();
    for (; i != mImp.end(); i++) {
        databases[i->first] = i->second.mState;
    }
}


bool DatabaseMap::findByUrl(const cor::Url &url, std::string &key) {
    cor::ObjectLocker ol(mMutex, "DatabaseMap::FindByUrl");

    Imp::iterator i = mImp.begin();
    for (; i != mImp.end(); i++) {
        if (i->second.mDatabase->getUrl() == url) {
            key = i->first;
            return true;
        }
    }
    return false;
}


void DatabaseMap::goOnline(const std::string &name) {
    cor::ObjectLocker ol(mMutex, "DatabaseMap::GoOnline");
    Imp::iterator i = mImp.find(name);
    if (i != mImp.end())
        i->second.mState = eOnline;
}


void DatabaseMap::goOffline(const std::string &name) {
    cor::ObjectLocker ol(mMutex, "DatabaseMap::GoOffline");
    Imp::iterator i = mImp.find(name);
    if (i != mImp.end())
        i->second.mState = eOffline;
}


void DatabaseMap::add(const std::string &name, DatabaseImpPtr newDatabase) {
    cor::ObjectLocker ol(mMutex, "DatabaseMap::Add");

    Entry e;
    e.mState = eOnline;
    e.mDatabase = newDatabase;
    mImp[name] = e;

    save();
}


void DatabaseMap::remove(const std::string &name) {
    cor::ObjectLocker ol(mMutex, "DatabaseMap::Delete");

    Imp::iterator i = mImp.find(name);
    if (i == mImp.end())
        throw cor::Exception("No such database '%s'", name.c_str());
    mImp.erase(i);

    save();
}


std::string DatabaseMap::print() const {
    cor::ObjectLocker ol(mMutex, "DatabaseMap::Print");

    std::string r;

    Imp::const_iterator i = mImp.begin();
    for (; i != mImp.end(); i++) {
        r += i->first + " : " + std::string(i->second.mState == eOnline ? "(online)\n" : "OFFLINE\n");
    }

    return r;
}


DatabaseMap::Iterator DatabaseMap::begin(cor::ObjectLocker &ol) {
    ol.subsume(mMutex);
    return mImp.begin();
}


DatabaseMap::Iterator DatabaseMap::end() {
    return mImp.end();
}


DatabaseMap::ConstIterator DatabaseMap::begin(cor::ObjectLocker &ol) const {
    ol.subsume(mMutex);
    return mImp.begin();
}


DatabaseMap::ConstIterator DatabaseMap::end() const {
    return mImp.end();
}


}
