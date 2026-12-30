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


// see DatabaseImp::shutdown()
Database::~Database() {
    shutdown();
}


// uses the server's own AccessImp subclass, which can proxy a remote
// client's blocking Select
AccessPtr Database::makeAccess(std::shared_ptr<LabelImp> label,
                               const muuid::uuid &handle,
                               AccessType type,
                               const cor::BigNumberRange &timeRange) {
    return AccessPtr(new nabu::server::Access(label, handle, type, timeRange, mAccessTimeoutSeconds));
}

} // end namespace
} // end namespace
