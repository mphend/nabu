//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//

#include "access.h"
#include "database.h"
#include "options.h"

#define DEBUG 0
#define DEBUG_LOCAL(fmt, ...) \
            do { if (DEBUG) fprintf(stderr, fmt, __VA_ARGS__); } while (0)

namespace nabu {
namespace server {


Database::Database(const std::string &rootDirectory, int selectTimeoutSec) : DatabaseImp(rootDirectory),
                                                                             mAccessTimeoutSeconds(selectTimeoutSec) {
}


Database::~Database() {
}


AccessPtr Database::createAccess(const std::string &branchName,
                       const cor::BigNumberRange &timeRange,
                       AccessType type) {
    // XXX this is mostly a copy of pkg/nabu/database_imp.cpp; not sure if
    // there is a way to factor this out

    DEBUG_LOCAL("Database(server)::CreateAccess %s\n", timeRange.print().c_str());

    // DEFENSIVE
    verifyInitialized();

    AccessPtr newAccess;

    BranchImpPtr branch = getBranchImp(branchName);
    if (branch) {
        newAccess.reset(new nabu::server::Access(branch, // XXX this is the only change
                                                 muuid::uuid::random(),
                                                 type,
                                                 timeRange,
                                                 mAccessTimeoutSeconds));
    } else {
        printf("Could not create access at branch '%s': branch not found\n", branchName.c_str());
    }

    return newAccess;
}

} // end namespace
} // end namespace
