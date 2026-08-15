//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//
#ifndef GICM_NABU_SERVER_URI_DATABASE_H
#define GICM_NABU_SERVER_URI_DATABASE_H


#include <mfcgi/handler.h>
#include <nabu/database.h>
#include <nabu/filenamer.h>

#include "database_map.h"
#include "database_handler.h"

namespace nabu {


/* ListDatabasesHandler
 *
 */
class ListDatabasesHandler : public fcgi::Handler
{
public:
    ListDatabasesHandler(nabu::DatabaseMap& databaseMap) :
            fcgi::Handler("GetDatabases"),
            mDatabaseMap(databaseMap)
    {}
    virtual ~ListDatabasesHandler() {}

    void Process(fcgi::Request& request,
                 const fcgi::KeyedFieldMap& keyedFields,
                 const fcgi::ParameterMap& parameters);

protected:
    nabu::DatabaseMap& mDatabaseMap;
};


/* TimeoutHandler : returns activity timeout in use by the server
 *
 */
class TimeoutHandler : public fcgi::Handler
{
public:
    TimeoutHandler(int timeoutSeconds) :
        fcgi::Handler("GetTimeout"), mTimeoutSeconds(timeoutSeconds) {}

    void Process(fcgi::Request& request,
                 const fcgi::KeyedFieldMap& keyedFields,
                 const fcgi::ParameterMap& parameters);

protected:
    int mTimeoutSeconds;
};

// ==== Database virtual methods, in order of declaration

class DatabaseGetTags : public fcgi::DatabaseHandler
{
public:
    DatabaseGetTags(DatabaseMap& databases) :
        DatabaseHandler(databases,"DatabaseGetTags") {}

    void Process(fcgi::Request& request,
                 const fcgi::KeyedFieldMap& keyedFields,
                 const fcgi::ParameterMap& parameters);
};

class DatabaseCreateTagAtVersion : public fcgi::DatabaseHandler
{
public:
    DatabaseCreateTagAtVersion(DatabaseMap& databases) :
        DatabaseHandler(databases,"DatabaseCreateTagAtVersion") {}

    void Process(fcgi::Request& request,
                 const fcgi::KeyedFieldMap& keyedFields,
                 const fcgi::ParameterMap& parameters);
};

class DatabaseCreateTagFromTag : public fcgi::DatabaseHandler
{
public:
    DatabaseCreateTagFromTag(DatabaseMap& databases) :
        DatabaseHandler(databases,"DatabaseCreateTagFromTag") {}

    void Process(fcgi::Request& request,
                 const fcgi::KeyedFieldMap& keyedFields,
                 const fcgi::ParameterMap& parameters);
};

class DatabaseCreateTagOfBranchHead : public fcgi::DatabaseHandler
{
public:
    DatabaseCreateTagOfBranchHead(DatabaseMap& databases) :
        DatabaseHandler(databases,"DatabaseCreateTagOfBranchHead") {}

    void Process(fcgi::Request& request,
                 const fcgi::KeyedFieldMap& keyedFields,
                 const fcgi::ParameterMap& parameters);
};

class DatabaseGetTag : public fcgi::DatabaseHandler
{
public:
    DatabaseGetTag(DatabaseMap& databases) :
        DatabaseHandler(databases,"DatabaseGetTag") {}

    void Process(fcgi::Request& request,
                 const fcgi::KeyedFieldMap& keyedFields,
                 const fcgi::ParameterMap& parameters);
};


class DatabaseDeleteTag : public fcgi::DatabaseHandler
{
public:
    DatabaseDeleteTag(DatabaseMap& databases) :
        DatabaseHandler(databases,"DatabaseDeleteTag") {}

    void Process(fcgi::Request& request,
                 const fcgi::KeyedFieldMap& keyedFields,
                 const fcgi::ParameterMap& parameters);
};


class DatabaseTrimTags : public fcgi::DatabaseHandler
{
public:
    DatabaseTrimTags(DatabaseMap& databases) :
        DatabaseHandler(databases,"DatabaseTrimTags") {}

    void Process(fcgi::Request& request,
                 const fcgi::KeyedFieldMap& keyedFields,
                 const fcgi::ParameterMap& parameters);
};


class DatabaseGetBranch : public fcgi::DatabaseHandler
{
public:
    DatabaseGetBranch(DatabaseMap& databases) :
        DatabaseHandler(databases,"DatabaseGetBranch") {}

    void Process(fcgi::Request& request,
                 const fcgi::KeyedFieldMap& keyedFields,
                 const fcgi::ParameterMap& parameters);
};


class DatabaseGetMain : public fcgi::DatabaseHandler
{
public:
    DatabaseGetMain(DatabaseMap& databases) :
        DatabaseHandler(databases,"DatabaseGetMain") {}

    void Process(fcgi::Request& request,
                 const fcgi::KeyedFieldMap& keyedFields,
                 const fcgi::ParameterMap& parameters);
};


class DatabaseGetBranches : public fcgi::DatabaseHandler
{
public:
    DatabaseGetBranches(DatabaseMap& databases) :
        DatabaseHandler(databases,"DatabaseGetBranches") {}

    void Process(fcgi::Request& request,
                 const fcgi::KeyedFieldMap& keyedFields,
                 const fcgi::ParameterMap& parameters);
};


class DatabaseCreateBranch : public fcgi::DatabaseHandler
{
public:
    DatabaseCreateBranch(DatabaseMap& databases) :
        DatabaseHandler(databases,"DatabaseCreateBranch") {}

    void Process(fcgi::Request& request,
                 const fcgi::KeyedFieldMap& keyedFields,
                 const fcgi::ParameterMap& parameters);
};


class DatabaseCreateBranchFromTag : public fcgi::DatabaseHandler
{
public:
    DatabaseCreateBranchFromTag(DatabaseMap& databases) :
        DatabaseHandler(databases,"DatabaseCreateBranchFromTag") {}

    void Process(fcgi::Request& request,
                 const fcgi::KeyedFieldMap& keyedFields,
                 const fcgi::ParameterMap& parameters);
};


class DatabaseDeleteBranch : public fcgi::DatabaseHandler
{
public:
    DatabaseDeleteBranch(DatabaseMap& databases) :
        DatabaseHandler(databases,"DatabaseDeleteBranch") {}

    void Process(fcgi::Request& request,
                 const fcgi::KeyedFieldMap& keyedFields,
                 const fcgi::ParameterMap& parameters);
};


class DatabaseTrimBranches : public fcgi::DatabaseHandler
{
public:
    DatabaseTrimBranches(DatabaseMap& databases) :
        DatabaseHandler(databases,"DatabaseTrimBranches") {}

    void Process(fcgi::Request& request,
                 const fcgi::KeyedFieldMap& keyedFields,
                 const fcgi::ParameterMap& parameters);
};


class DatabaseVersionInUse : public fcgi::DatabaseHandler
{
public:
    DatabaseVersionInUse(DatabaseMap& databases) :
        DatabaseHandler(databases,"DatabaseVersionInUse") {}

    void Process(fcgi::Request& request,
                 const fcgi::KeyedFieldMap& keyedFields,
                 const fcgi::ParameterMap& parameters);
};


class DatabaseGetUnusedVersions : public fcgi::DatabaseHandler
{
public:
    DatabaseGetUnusedVersions(DatabaseMap& databases) :
        DatabaseHandler(databases,"DatabaseGetUnusedVersions") {}

    void Process(fcgi::Request& request,
                 const fcgi::KeyedFieldMap& keyedFields,
                 const fcgi::ParameterMap& parameters);
};


class DatabaseWriteFile : public fcgi::DatabaseHandler
{
public:
    DatabaseWriteFile(DatabaseMap& databases) :
        DatabaseHandler(databases,"DatabaseWriteFile") {}

    void Process(fcgi::Request& request,
                 const fcgi::KeyedFieldMap& keyedFields,
                 const fcgi::ParameterMap& parameters);
};


class DatabaseReadFile : public fcgi::DatabaseHandler
{
public:
    DatabaseReadFile(DatabaseMap& databases) :
        DatabaseHandler(databases,"DatabaseReadFile") {}

    void Process(fcgi::Request& request,
                 const fcgi::KeyedFieldMap& keyedFields,
                 const fcgi::ParameterMap& parameters);
};


class DatabaseGetMetadata : public fcgi::DatabaseHandler
{
public:
    DatabaseGetMetadata(DatabaseMap& databases) :
        DatabaseHandler(databases,"DatabaseGetMetadata") {}

    void Process(fcgi::Request& request,
                 const fcgi::KeyedFieldMap& keyedFields,
                 const fcgi::ParameterMap& parameters);
};


class DatabasePersistMetadata : public fcgi::DatabaseHandler
{
public:
    DatabasePersistMetadata(DatabaseMap& databases) :
        DatabaseHandler(databases,"DatabasePersistMetadata") {}

    void Process(fcgi::Request& request,
                 const fcgi::KeyedFieldMap& keyedFields,
                 const fcgi::ParameterMap& parameters);
};


class DatabaseGetPeriods : public fcgi::DatabaseHandler
{
public:
    DatabaseGetPeriods(DatabaseMap& databases) :
        DatabaseHandler(databases,"DatabaseGetPeriods") {}

    void Process(fcgi::Request& request,
                 const fcgi::KeyedFieldMap& keyedFields,
                 const fcgi::ParameterMap& parameters);
};


class DatabaseGetFingerprint : public fcgi::DatabaseHandler
{
public:
    DatabaseGetFingerprint(DatabaseMap& databases) :
        DatabaseHandler(databases,"DatabaseGetFingerprint") {}

    void Process(fcgi::Request& request,
                 const fcgi::KeyedFieldMap& keyedFields,
                 const fcgi::ParameterMap& parameters);
};


class DatabaseCreateAccess : public fcgi::DatabaseHandler
{
public:
    DatabaseCreateAccess(DatabaseMap& databases, AccessCache& accessCache, IOPCache& iopCache) :
        DatabaseHandler(databases,"DatabaseCreateAccess"),
        mAccessCache(accessCache),
        mIopCache(iopCache)
    {}

    void Process(fcgi::Request& request,
                 const fcgi::KeyedFieldMap& keyedFields,
                 const fcgi::ParameterMap& parameters);
protected:
    AccessCache& mAccessCache;
    IOPCache& mIopCache;
};


class DatabaseCreateTagAccess : public fcgi::DatabaseHandler
{
public:
    DatabaseCreateTagAccess(DatabaseMap& databases, AccessCache& accessCache, IOPCache& iopCache) :
        DatabaseHandler(databases,"DatabaseCreateTagAccess"),
        mAccessCache(accessCache),
        mIopCache(iopCache)
    {}

    void Process(fcgi::Request& request,
                 const fcgi::KeyedFieldMap& keyedFields,
                 const fcgi::ParameterMap& parameters);

protected:
    AccessCache& mAccessCache;
    IOPCache& mIopCache;
};


class DatabaseWaitForGarbageEmpty : public fcgi::DatabaseHandler
{
public:
    DatabaseWaitForGarbageEmpty(DatabaseMap& databases) :
        DatabaseHandler(databases,"DatabaseWaitForGarbageEmpty") {}

    void Process(fcgi::Request& request,
                 const fcgi::KeyedFieldMap& keyedFields,
                 const fcgi::ParameterMap& parameters);
};

}

#endif
