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
#include "uri_label.h"
#include "uri_simple.h"
#include "uri_tag.h"

#include "options.h"

namespace nabu {


// mLabelCache is the parent of mAccessCache, as mAccessCache is of
// mIOPCache: using an Access refreshes its open label's age too (see
// cor::ResourceCache::get()), so a label's own timeout only matters while
// it has no Accesses in use -- it just needs to be at least
// mAccessCache's. It is declared last so it is destroyed first, while
// the cache it cascades into still exists.
Server::Server(DatabaseMap &databases,
               const std::string &prefix,
               const std::string &simplifiedPrefix,
               unsigned int port) : fcgi::Server(port),
                                    mDatabases(databases),
                                    mPrefix(prefix),
                                    mSimplePrefix(simplifiedPrefix),
                                    // add a few seconds to try to let IO accesses time out first;
                                    // if not, this is handled by the server, but it is less expected
                                    mAccessCache("Access", Options().IOAccessTimeoutSeconds() + 5),
                                    mIOPCache("IOP", Options().IOAccessTimeoutSeconds()),
                                    mLabelCache("Label", Options().IOAccessTimeoutSeconds() + 5)
                                    {
    createHandlers();
}


Server::~Server() {
}


void Server::start() {
    fcgi::Server::start();
    mIOPCache.start();
    mAccessCache.start();
    mLabelCache.start();
}


void Server::stop() {
    fcgi::Server::stop();
    mLabelCache.stop();
    mAccessCache.stop();
    mIOPCache.stop();
}


void Server::executeHandler(fcgi::Handler *handler,
                       fcgi::Request &request,
                       fcgi::KeyedFieldMap &keyed,
                       fcgi::ParameterMap &parameters) {
    try {
        handler->process(request, keyed, parameters);
    } catch (nabu::FatalException &err) {
        // if the database URL is empty, then it is the cache or another
        // non-database-specific fatal exception, and the entire server
        // should stop
        if (!err.mDatabaseUrl.valid()) {
            printf("\n**** Fatal exception");
            fcgi::Server::stopNow();
            throw;
        }

        printf("\n**** Fatal exception in database at %s:\n", err.mDatabaseUrl.getLiteral().c_str());
        // for fatal exceptions, take the database offline
        std::string key;
        if (mDatabases.findByUrl(err.mDatabaseUrl, key)) {
            printf("taking database %s offline\n", key.c_str());
            mDatabases.goOffline(key);
        }
        printf("%s\n", err.what());
    }
}


void Server::createHandlers() {
    printf("Creating handlers at prefix %s\n", mPrefix.c_str());

    // ---- callback handlers for the server itself
    registerHandler(*(new ListDatabasesHandler(mDatabases)), mPrefix +
                                                             "databases", "GET");
    registerHandler(*(new TimeoutHandler(Options().IOAccessTimeoutSeconds())), mPrefix +
                                                                               "policy/timeout", "GET");

    // ---- class Access handlers
    registerHandler(*(new AccessCreateIop(mIOPCache, mAccessCache)), mPrefix +
                                                                     "access/<access_handle>/iop", "POST");
    registerHandler(*(new AccessQuery(mAccessCache, 30)), mPrefix +
                                                          "access/<access_handle>", "POST");
    registerHandler(*(new AccessSelect(mAccessCache, 30)), mPrefix +
                                                           "access/<access_handle>/select", "POST");
    registerHandler(*(new AccessAbortSelect(mAccessCache)), mPrefix +
                                                            "access/<access_handle>/select_abort", "POST");
    registerHandler(*(new AccessgetColumns(mAccessCache)), mPrefix +
                                                           "access/<access_handle>/columns", "GET");
    registerHandler(*(new AccessHasColumn(mAccessCache)), mPrefix +
                                                          "access/<access_handle>/has_column/<column_name>", "GET");
    registerHandler(*(new AccessExtents(mAccessCache)), mPrefix +
                                                        "access/<access_handle>/extents", "POST");
    registerHandler(*(new AccessTick(mAccessCache)), mPrefix +
                                                     "access/<access_handle>/tick", "PUT");
    registerHandler(*(new AccessEnableGC(mAccessCache)), mPrefix +
                                                         "access/<access_handle>/garbage", "PUT");
    registerHandler(*(new AccessClose(mAccessCache)), mPrefix +
                                                      "access/<access_handle>", "DELETE");

    // ---- class Branch handlers
    registerHandler(*(new BranchExtents(mDatabases)), mPrefix +
                                                      "database/<database>/branch/<branch_name>/extents/<column>",
                    "GET");
    registerHandler(*(new BranchAppend(mDatabases)), mPrefix +
                                                     "database/<database>/branch/<branch_name>/append/<column>",
                    "POST");
    registerHandler(*(new BranchMoveHead(mDatabases)), mPrefix +
                                                       "database/<database>/branch/<branch_name>/move_head", "POST");
    registerHandler(*(new BranchPersist(mDatabases)), mPrefix +
                                                      "database/<database>/branch/<branch_name>/persist", "POST");
    registerHandler(*(new BranchgetColumns(mDatabases)), mPrefix +
                                                         "database/<database>/branch/<branch_name>/columns", "GET");
    registerHandler(*(new BranchDeleteColumn(mDatabases)), mPrefix +
                                                           "database/<database>/branch/<branch_name>/column/<column_name>",
                    "DELETE");
    registerHandler(*(new BranchTotalSize(mDatabases)), mPrefix +
                                                        "database/<database>/branch/<branch_name>/total_size", "GET");

    // ---- class Database handlers
    registerHandler(*(new DatabaseGetTags(mDatabases)), mPrefix +
                                                        "database/<database>/tags", "GET");
    registerHandler(*(new DatabaseCreateTagAtVersion(mDatabases)), mPrefix +
                                                                   "database/<database>/create_tag_at_version/<tag_name>",
                    "PUT");
    registerHandler(*(new DatabaseCreateTagFromTag(mDatabases)), mPrefix +
                                                                 "database/<database>/create_tag_from_tag/<tag_name>",
                    "PUT");
    registerHandler(*(new DatabaseCreateTagOfBranchHead(mDatabases)), mPrefix +
                                                                      "database/<database>/create_tag_of_branch_head/<tag_name>",
                    "PUT");
    registerHandler(*(new DatabaseGetTag(mDatabases)), mPrefix +
                                                       "database/<database>/tag/<tag_name>", "GET");
    registerHandler(*(new DatabaseDeleteTag(mDatabases)), mPrefix +
                                                          "database/<database>/tag/<tag_name>", "DELETE");
    registerHandler(*(new DatabaseTrimTags(mDatabases)), mPrefix +
                                                         "database/<database>/trim_tags", "POST");
    registerHandler(*(new DatabaseGetBranch(mDatabases)), mPrefix +
                                                          "database/<database>/branch/<branch_name>", "GET");
    registerHandler(*(new DatabaseGetMain(mDatabases)), mPrefix +
                                                        "database/<database>/branch/main", "GET");
    registerHandler(*(new DatabaseGetBranches(mDatabases)), mPrefix +
                                                            "database/<database>/branches", "GET");
    registerHandler(*(new DatabaseCreateBranch(mDatabases)), mPrefix +
                                                             "database/<database>/branch/<branch_name>", "POST");
    registerHandler(*(new DatabaseCreateBranchFromTag(mDatabases)), mPrefix +
                                                                    "database/<database>/branch_from_tag/<branch_name>",
                    "POST");
    registerHandler(*(new DatabaseDeleteBranch(mDatabases)), mPrefix +
                                                             "database/<database>/branch/<branch_name>", "DELETE");
    registerHandler(*(new DatabaseTrimBranches(mDatabases)), mPrefix +
                                                             "database/<database>/trim_branches", "POST");
    registerHandler(*(new DatabaseVersionInUse(mDatabases)), mPrefix +
                                                             "database/<database>/version_in_use", "GET");
    registerHandler(*(new DatabaseGetUnusedVersions(mDatabases)), mPrefix +
                                                                  "database/<database>/unused_versions", "POST");
    registerHandler(*(new DatabaseWriteFile(mDatabases)), mPrefix +
                                                          "database/<database>/file", "POST");
    registerHandler(*(new DatabaseReadFile(mDatabases)), mPrefix +
                                                         "database/<database>/file", "GET");
    registerHandler(*(new DatabaseGetPeriods(mDatabases)), mPrefix +
                                                           "database/<database>/periods", "GET");
    registerHandler(*(new DatabaseGetFingerprint(mDatabases)), mPrefix +
                                                               "database/<database>/fingerprint", "GET");
    registerHandler(*(new DatabaseOpenLabel(mDatabases, mLabelCache, mAccessCache)), mPrefix +
                        "database/<database>/label/<label_name>/open", "POST");
    registerHandler(*new DatabaseWaitForGarbageEmpty(mDatabases), mPrefix +
                                                                  "database/<database>/wait_for_garbage_empty", "POST");

    // ---- class Label handlers
    registerHandler(*(new LabelClose(mLabelCache)), mPrefix +
                                                    "label/<label_handle>", "DELETE");
    registerHandler(*(new LabelTick(mLabelCache)), mPrefix +
                                                   "label/<label_handle>/tick", "PUT");
    registerHandler(*(new LabelRemove(mLabelCache)), mPrefix +
                                                     "label/<label_handle>/remove", "PUT");
    registerHandler(*(new LabelDeleteColumn(mLabelCache)), mPrefix +
                                                           "label/<label_handle>/column/<column_name>", "DELETE");
    registerHandler(*(new LabelCreateAccess(mLabelCache, mAccessCache, mIOPCache)), mPrefix +
                                                                                    "label/<label_handle>/access", "POST");

    // ---- class Iop handlers
    registerHandler(*(new IopClose(mIOPCache)), mPrefix +
                                                "iop/<iop_handle>", "DELETE");
    registerHandler(*(new IopRead(mIOPCache)), mPrefix +
                                               "iop/<iop_handle>/read/<column>", "POST");
    registerHandler(*(new IopSeek(mIOPCache)), mPrefix +
                                               "iop/<iop_handle>/seek/<column>", "POST");
    registerHandler(*(new IopWrite(mIOPCache)), mPrefix +
                                                "iop/<iop_handle>/write/<column>", "POST");
    registerHandler(*(new IopCommit(mIOPCache)), mPrefix +
                                                 "iop/<iop_handle>/commit", "POST");

    // ---- class Tag handlers
    registerHandler(*(new TagGetHead(mDatabases)), mPrefix +
                                                   "database/<database>/tag/<tag_name>/head", "GET");
    registerHandler(*(new TagPersist(mDatabases)), mPrefix +
                                                   "database/<database>/tag/<tag_name>/persist", "POST");

    // ---- simplified API handlers
    registerHandler(*(new SimpleAPIExtents(mDatabases)), mSimplePrefix +
                                                         "database/<database>/branch/<branch_name>/extents", "GET");
    registerHandler(*(new SimpleAPIRead(mDatabases)), mSimplePrefix +
                                                      "database/<database>/branch/<branch_name>/read/<column>", "GET");
    ///// Unidentified issue with doing both of these; under investigation; trying to resolve; commented-out version below this pair cannibalizes original endpoint to get the 10s delay for 26-08-14 MagStar front end demo (fallback option)!
    registerHandler(*(new SimpleAPIReadLatest(mDatabases)), mSimplePrefix +
                                                            "database/<database>/branch/<branch_name>/read_latest/<column>",
                    "GET");

    // Dump the handlers
    printf("Handlers:\n%s\n", printEndpoints().c_str());
}
}
