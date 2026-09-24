//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//
#pragma once


#include <nabu/database_imp.h>

namespace nabu {
namespace server {


/** class Database
 *
 */
class Database : public DatabaseImp
{
public:
    Database(const std::string& rootDirectory, int accessTimeoutSeconds);

    ~Database();

    AccessPtr createAccess(const std::string& branchName,
                                   const cor::BigNumberRange& timeRange,
                                   AccessType type);
protected:
    int mAccessTimeoutSeconds;
};

}
}
