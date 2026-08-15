//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//

#include "nabu_server.h"

#include <nabu/exception.h>

// handlers
#include "uri_access.h"
#include "uri_branch.h"
#include "uri_database.h"
#include "uri_iop.h"
#include "uri_simple.h"
#include "uri_tag.h"



#include "options.h"

namespace nabu {

Server::Server(DatabaseMap& databases,
    const std::string& prefix,
    const std::string& simplifiedPrefix,
    unsigned int port) :
    fcgi::Server(port),
    mDatabases(databases),
    mPrefix(prefix),
    mSimplePrefix(simplifiedPrefix),
    mIOPCache("IOP", Options().IOAccessTimeoutSeconds()),
    // add a few seconds to try to let IO accesses time out first;
    // if not, this is handled by the server, but it is less expected
    mAccessCache("Access", Options().IOAccessTimeoutSeconds() + 5)
{
    CreateHandlers();
}


Server::~Server()
{
}

void
Server::Start()
{
    fcgi::Server::Start();
    mIOPCache.Start();
    mAccessCache.Start();
}

void
Server::Stop()
{
    fcgi::Server::Stop();
    mAccessCache.Stop();
    mIOPCache.Stop();
}

void
Server::ExecuteHandler(fcgi::Handler* handler,
                    fcgi::Request& request,
                    fcgi::KeyedFieldMap& keyed,
                    fcgi::ParameterMap& parameters)
{
    try {
        handler->Process(request, keyed, parameters);
    } catch (nabu::FatalException& err)
    {
        // if the database URL is empty, then it is the cache or another
        // non-database-specific fatal exception, and the entire server
        // should stop
        if (!err.mDatabaseUrl.Valid())
        {
            printf("\n**** Fatal exception");
            fcgi::Server::StopNow();
            throw;
        }

        printf("\n**** Fatal exception in database at %s:\n", err.mDatabaseUrl.GetLiteral().c_str());
        // for fatal exceptions, take the database offline
        std::string key;
        if (mDatabases.FindByUrl(err.mDatabaseUrl, key))
        {
            printf("taking database %s offline\n", key.c_str());
            mDatabases.GoOffline(key);
        }
        printf("%s\n", err.what());
    }
}

void
Server::CreateHandlers()
{
    printf("Creating handlers at prefix %s\n", mPrefix.c_str());

    // ---- callback handlers for the server itself
    RegisterHandler(*(new ListDatabasesHandler(mDatabases)), mPrefix +
        "databases", "GET");
    RegisterHandler(*(new TimeoutHandler(Options().IOAccessTimeoutSeconds())), mPrefix +
       "policy/timeout", "GET");

    // ---- class Access handlers
    RegisterHandler(*(new AccessCreateIop(mIOPCache, mAccessCache)), mPrefix +
        "access/<access_handle>/iop", "POST");
    RegisterHandler(*(new AccessQuery(mAccessCache, 30)), mPrefix +
        "access/<access_handle>", "POST");
    RegisterHandler(*(new AccessSelect(mAccessCache, 30)), mPrefix +
        "access/<access_handle>/select", "POST");
    RegisterHandler(*(new AccessAbortSelect(mAccessCache)), mPrefix +
        "access/<access_handle>/select_abort", "POST");
    RegisterHandler(*(new AccessGetColumns(mAccessCache)), mPrefix +
        "access/<access_handle>/columns", "GET");
    RegisterHandler(*(new AccessHasColumn(mAccessCache)), mPrefix +
        "access/<access_handle>/has_column/<column_name>", "GET");
    RegisterHandler(*(new AccessExtents(mAccessCache)), mPrefix +
        "access/<access_handle>/extents", "POST");
    RegisterHandler(*(new AccessTick(mAccessCache)), mPrefix +
        "access/<access_handle>/tick", "PUT");
    RegisterHandler(*(new AccessEnableGC(mAccessCache)), mPrefix +
        "access/<access_handle>/garbage", "PUT");
    RegisterHandler(*(new AccessClose(mAccessCache)), mPrefix +
        "access/<access_handle>", "DELETE");

    // ---- class Branch handlers
    RegisterHandler(*(new BranchExtents(mDatabases)), mPrefix +
        "database/<database>/branch/<branch_name>/extents/<column>", "GET");
    RegisterHandler(*(new BranchAppend(mDatabases)), mPrefix +
        "database/<database>/branch/<branch_name>/append/<column>", "POST");
    RegisterHandler(*(new BranchMoveHead(mDatabases)), mPrefix +
        "database/<database>/branch/<branch_name>/move_head", "POST");
    RegisterHandler(*(new BranchPersist(mDatabases)), mPrefix +
        "database/<database>/branch/<branch_name>/persist", "POST");
    RegisterHandler(*(new BranchGetColumns(mDatabases)), mPrefix +
        "database/<database>/branch/<branch_name>/columns", "GET");
    RegisterHandler(*(new BranchDeleteColumn(mDatabases)), mPrefix +
        "database/<database>/branch/<branch_name>/column/<column_name>", "DELETE");
    RegisterHandler(*(new BranchTotalSize(mDatabases)), mPrefix +
        "database/<database>/branch/<branch_name>/total_size", "GET");

    // ---- class Database handlers
    RegisterHandler(*(new DatabaseGetTags(mDatabases)), mPrefix +
            "database/<database>/tags", "GET");
    RegisterHandler(*(new DatabaseCreateTagAtVersion(mDatabases)), mPrefix +
        "database/<database>/create_tag_at_version/<tag_name>", "PUT");
    RegisterHandler(*(new DatabaseCreateTagFromTag(mDatabases)), mPrefix +
        "database/<database>/create_tag_from_tag/<tag_name>", "PUT");
    RegisterHandler(*(new DatabaseCreateTagOfBranchHead(mDatabases)), mPrefix +
        "database/<database>/create_tag_of_branch_head/<tag_name>", "PUT");
    RegisterHandler(*(new DatabaseGetTag(mDatabases)), mPrefix +
        "database/<database>/tag/<tag_name>", "GET");
    RegisterHandler(*(new DatabaseDeleteTag(mDatabases)), mPrefix +
        "database/<database>/tag/<tag_name>", "DELETE");
    RegisterHandler(*(new DatabaseTrimTags(mDatabases)), mPrefix +
        "database/<database>/trim_tags", "POST");
    RegisterHandler(*(new DatabaseGetBranch(mDatabases)), mPrefix +
        "database/<database>/branch/<branch_name>", "GET");
    RegisterHandler(*(new DatabaseGetMain(mDatabases)), mPrefix +
        "database/<database>/branch/main", "GET");
    RegisterHandler(*(new DatabaseGetBranches(mDatabases)), mPrefix +
        "database/<database>/branches", "GET");
    RegisterHandler(*(new DatabaseCreateBranch(mDatabases)), mPrefix +
        "database/<database>/branch/<branch_name>", "POST");
    RegisterHandler(*(new DatabaseCreateBranchFromTag(mDatabases)), mPrefix +
        "database/<database>/branch_from_tag/<branch_name>", "POST");
    RegisterHandler(*(new DatabaseDeleteBranch(mDatabases)), mPrefix +
        "database/<database>/branch/<branch_name>", "DELETE");
    RegisterHandler(*(new DatabaseTrimBranches(mDatabases)), mPrefix +
        "database/<database>/trim_branches", "POST");
    RegisterHandler(*(new DatabaseVersionInUse(mDatabases)), mPrefix +
        "database/<database>/version_in_use", "GET");
    RegisterHandler(*(new DatabaseGetUnusedVersions(mDatabases)), mPrefix +
        "database/<database>/unused_versions", "POST");
    RegisterHandler(*(new DatabaseWriteFile(mDatabases)), mPrefix +
        "database/<database>/file", "POST");
    RegisterHandler(*(new DatabaseReadFile(mDatabases)), mPrefix +
        "database/<database>/file", "GET");
    RegisterHandler(*(new DatabaseGetPeriods(mDatabases)), mPrefix +
        "database/<database>/periods", "GET");
    RegisterHandler(*(new DatabaseGetFingerprint(mDatabases)), mPrefix +
        "database/<database>/fingerprint", "GET");
    RegisterHandler(*(new DatabaseCreateAccess(mDatabases, mAccessCache, mIOPCache)), mPrefix +
        "database/<database>/branch/<branch_name>/access", "POST");
    RegisterHandler(*(new DatabaseCreateTagAccess(mDatabases, mAccessCache, mIOPCache)), mPrefix +
        "database/<database>/tag/<tag_name>/access", "POST");
    RegisterHandler(*new DatabaseWaitForGarbageEmpty(mDatabases), mPrefix +
        "database/<database>/wait_for_garbage_empty", "POST");

    // ---- class Iop handlers
    RegisterHandler(*(new IopClose(mIOPCache)), mPrefix +
        "iop/<iop_handle>", "DELETE");
    RegisterHandler(*(new IopRead(mIOPCache)), mPrefix +
        "iop/<iop_handle>/read/<column>", "POST");
    RegisterHandler(*(new IopSeek(mIOPCache)), mPrefix +
       "iop/<iop_handle>/seek/<column>", "POST");
    RegisterHandler(*(new IopWrite(mIOPCache)), mPrefix +
       "iop/<iop_handle>/write/<column>", "POST");
    RegisterHandler(*(new IopCommit(mIOPCache)), mPrefix +
       "iop/<iop_handle>/commit", "POST");

    // ---- class Tag handlers
    RegisterHandler(*(new TagGetHead(mDatabases)), mPrefix +
            "database/<database>/tag/<tag_name>/head", "GET");
    RegisterHandler(*(new TagPersist(mDatabases)), mPrefix +
        "database/<database>/tag/<tag_name>/persist", "POST");

    // ---- simplified API handlers
    RegisterHandler(*(new SimpleAPIExtents(mDatabases)), mSimplePrefix +
            "database/<database>/branch/<branch_name>/extents", "GET");
    RegisterHandler(*(new SimpleAPIRead(mDatabases)), mSimplePrefix +
            "database/<database>/branch/<branch_name>/read/<column>", "GET");
    ///// Unidentified issue with doing both of these; under investigation; trying to resolve; commented-out version below this pair cannibalizes original endpoint to get the 10s delay for 26-08-14 MagStar front end demo (fallback option)!
    RegisterHandler(*(new SimpleAPIReadLatest(mDatabases)), mSimplePrefix +
            "database/<database>/branch/<branch_name>/read_latest/<column>", "GET");

    // Dump the handlers
    printf("Handlers:\n%s\n", PrintEndpoints().c_str());
}

}
