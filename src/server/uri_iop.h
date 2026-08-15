//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//
#ifndef GICM_NABU_SERVER_URI_IOP_H
#define GICM_NABU_SERVER_URI_IOP_H


#include <mfcgi/handler.h>
#include <nabu/database.h>

#include "database_map.h"
#include "database_handler.h"
#include "nabu_server.h"

namespace nabu {





/* IopClose : deletes IO Operation
 *
 */
class IopClose : public fcgi::Handler
{
public:
    IopClose(IOPCache& iopCache) :
            fcgi::Handler( "IopClose"),
            mIOPCache(iopCache)
    {}
    virtual ~IopClose() {}

    void Process(fcgi::Request& request,
                 const fcgi::KeyedFieldMap& keyedFields,
                 const fcgi::ParameterMap& parameters);


    IOPCache& mIOPCache;
};


/* IopRead : performs a record read
*
*/
class IopRead : public fcgi::Handler
{
public:
    IopRead(IOPCache& iopCache) :
            fcgi::Handler( "IopRead"),
            mIOPCache(iopCache)
    {}
    virtual ~IopRead() {}

    void Process(fcgi::Request& request,
                 const fcgi::KeyedFieldMap& keyedFields,
                 const fcgi::ParameterMap& parameters);


    IOPCache& mIOPCache;
};


/* IopSeek : Read seek operation
 *
 */
class IopSeek : public fcgi::Handler
{
public:
    IopSeek(IOPCache& iopCache) :
            fcgi::Handler( "IopSeek"),
            mIOPCache(iopCache)
    {}
    virtual ~IopSeek() {}

    void Process(fcgi::Request& request,
                 const fcgi::KeyedFieldMap& keyedFields,
                 const fcgi::ParameterMap& parameters);


    IOPCache& mIOPCache;
};


/* IopWrite : performs a record write
*
*/
class IopWrite : public fcgi::Handler
{
public:
    IopWrite(IOPCache& iopCache) :
            fcgi::Handler( "IopWrite"),
            mIOPCache(iopCache)
    {}
    virtual ~IopWrite() {}

    void Process(fcgi::Request& request,
                 const fcgi::KeyedFieldMap& keyedFields,
                 const fcgi::ParameterMap& parameters);


    IOPCache& mIOPCache;
};


/* IopCommit : commits a Write operation
 *
 */
class IopCommit : public fcgi::Handler
{
public:
    IopCommit(IOPCache& iopCache) :
            fcgi::Handler( "IopCommit"),
            mIOPCache(iopCache)
    {}
    virtual ~IopCommit() {}

    void Process(fcgi::Request& request,
                 const fcgi::KeyedFieldMap& keyedFields,
                 const fcgi::ParameterMap& parameters);


    IOPCache& mIOPCache;
};


}

#endif
