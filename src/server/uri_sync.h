//
// uri_sync.h :
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//
//
#pragma once

#include <mfcgi/handler.h>

#include "database_map.h"
#include "database_handler.h"

namespace nabu {


/* SyncHandler : syncs database to a directory on the same machine
 *
 */
class SyncHandler : public fcgi::DatabaseHandler
{
public:
    SyncHandler(nabu::DatabaseMap& databases) :
            fcgi::DatabaseHandler(databases, "SyncDatabaseLocal")
    {}
    virtual ~SyncHandler() {}

    void process(fcgi::Request& request,
                 const fcgi::KeyedFieldMap& keyedFields,
                 const fcgi::ParameterMap& parameters);
};


}
