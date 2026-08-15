//
// uri_simple.h  : simplified API to nabu
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//

#pragma once


#include <string>

#include <mfcgi/handler.h>
#include <nabu/database.h>

#include "database_handler.h"
#include "nabu_server.h"



using namespace fcgi;
using namespace nabu;



/* SimpleAPIExtents : returns data extents
 *
 */
class SimpleAPIExtents : public DatabaseHandler
{
public:
    SimpleAPIExtents(DatabaseMap& databases) :
            DatabaseHandler( databases, "simple - Extents")
    {}
    virtual ~SimpleAPIExtents() {}

    void Process(Request& request,
                 const KeyedFieldMap& keyedFields,
                 const ParameterMap& parameters) override;
};


/* SimpleAPIRead : returns data
 *
 */
class SimpleAPIRead : public DatabaseHandler
{
public:
    SimpleAPIRead(DatabaseMap& databases) :
            DatabaseHandler( databases, "simple - Read")
    {}
    virtual ~SimpleAPIRead() {}

    void Process(Request& request,
                 const KeyedFieldMap& keyedFields,
                 const ParameterMap& parameters) override;
};


/* SimpleAPIReadLatest : returns data
 *
 */
class SimpleAPIReadLatest : public DatabaseHandler
{
public:
    SimpleAPIReadLatest(DatabaseMap& databases) :
            DatabaseHandler(databases, "simple - ReadLatest")
    {}
    virtual ~SimpleAPIReadLatest() {}

    void Process(Request& request,
                 const KeyedFieldMap& keyedFields,
                 const ParameterMap& parameters) override;
};
