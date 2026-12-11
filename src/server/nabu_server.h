//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//
#pragma once

#include <mfcgi/server.h>
#include <nabu/database_imp.h>
#include <nabu/io_op.h>

#include <mcor/resource_cache.h>

#include "database_map.h"

namespace nabu {

typedef cor::ResourceCache<IOOperationPtr> IOPCache;
typedef cor::ResourceAccessor<IOOperationPtr> IOP;

typedef cor::ResourceCache<AccessPtr> AccessCache;
typedef cor::ResourceAccessor<AccessPtr> IOAccess;

typedef cor::ResourceCache<LabelPtr> LabelCache;
typedef cor::ResourceAccessor<LabelPtr> LabelAccessor;

/** class Server : Wraps the library and listening socket
 *
 *  This is NOT a web server. Register everything
 *  before starting it for thread safety. One request is handled at a time.
 *
 */
class Server : public fcgi::Server
{
public:
    // 'port' is the port number with which the web server will talk to this
    Server(DatabaseMap& databases,
        const std::string& prefix,
        const std::string& simplePrefix,
        unsigned int port);
    ~Server();

    void start();
    void stop();

    void executeHandler(fcgi::Handler* handler,
                        fcgi::Request& request,
                        fcgi::KeyedFieldMap& keyed,
                        fcgi::ParameterMap& parameters);

protected:
    DatabaseMap mDatabases;
    const std::string mPrefix;
    const std::string mSimplePrefix;

    AccessCache mAccessCache;

    IOPCache mIOPCache;

    // remotely opened labels; parent of mAccessCache (see the .cpp)
    LabelCache mLabelCache;

    // instantiate and attach handlers
    void createHandlers();
};

}
