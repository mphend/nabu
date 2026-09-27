//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//

#include "branch.h"
#include "database.h"

#define DEBUG 0
#define DEBUG_LOCAL(fmt, ...) \
            do { if (DEBUG) fprintf(stderr, fmt, __VA_ARGS__); } while (0)

namespace nabu {
Branch::Branch(Database &database, const std::string &branchName) : mDatabase(database),
                                                                    mBranchName(branchName) {
}


Branch::~Branch() {
}


bool Branch::hasColumn(const ColumnName &column) const {
    std::set<ColumnName> columns;
    getColumns(columns);
    return columns.find(column) != columns.end();
}
}
