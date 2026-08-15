//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//
#ifndef GICM_NABU_SERVER_URI_ACCESS_H
#define GICM_NABU_SERVER_URI_ACCESS_H


#include <mfcgi/handler.h>
#include <nabu/database.h>

#include "database_map.h"
#include "database_handler.h"
#include "nabu_server.h"

namespace nabu {


/* AccessCreateIop : returns new IO Operation handle
 *
 */
class AccessCreateIop : public fcgi::Handler
{
public:
    AccessCreateIop(IOPCache& iopCache, AccessCache& accessCache) :
        fcgi::Handler("AccessCreateIop"),
        mIOPCache(iopCache),
        mAccessCache(accessCache)
    {}
    virtual ~AccessCreateIop() {}

    void Process(fcgi::Request& request,
                 const fcgi::KeyedFieldMap& keyedFields,
                 const fcgi::ParameterMap& parameters);


    IOPCache& mIOPCache;
    AccessCache& mAccessCache;
};


/* AccessQuery : returns if Access handle is Open (has access to its timerange)
 *
 */
class AccessQuery : public fcgi::Handler
{
public:
    // maxTimeoutSeconds is the amount of time that the Open will
    // block locally to implement a timeout. It should be short enough
    // to avoid web-server imposed keep-alive times, which are probably close
    // to 60 seconds.
    //
    // One thing to keep in mind is that unless the access is blocked in the
    // Open() call, it will not be considered to get access. You've got to wait
    // in line to get your turn, not step out of line and check back later.
    // So timeouts cannot be implemented on the client end, they must block
    // here. Also, a short timeout means that there is a greater density of
    // these short, but non-zero, periods of time in which the access might
    // become available but the caller is not in Open at that moment. So the
    // longer the client can tolerate the block, the better for fairness.
    //
    // Any length timeout, including infinite, can be implemented, but this is
    // the maximum period between polls during such a wait.
    AccessQuery(       AccessCache& accessCache,
                       int maxTimeoutSeconds) :
            Handler("AccessQuery"),
            mAccessCache(accessCache),
            mMaxTimeoutSeconds(maxTimeoutSeconds)
    {}
    virtual ~AccessQuery() {}

    void Process(fcgi::Request& request,
                 const fcgi::KeyedFieldMap& keyedFields,
                 const fcgi::ParameterMap& parameters);

protected:
    AccessCache& mAccessCache;
    int mMaxTimeoutSeconds;
};


/* AccessSelect : performs Select on an Access
 *
 */
class AccessSelect : public fcgi::Handler
{
public:
    // maxTimeoutSeconds is the amount of time that the Select will
    // block locally to implement a timeout; it should be at least less (perhaps
    // half) of the Access aging timeout, so that the access does not get
    // stale enough to be removed as inactive. But it must be also short enough
    // to avoid web-server imposed keep-alive times, which are probably closer
    // to 60 seconds.
    // Any length timeout, including infinite, can be implemented, but this is
    // the maximum period between polls during such a wait. So if in doubt, make
    // it shorter and live with a little chatty overhead.
    AccessSelect(       AccessCache& accessCache,
                        int maxTimeoutSeconds) :
            fcgi::Handler("AccessSelect"),
            mAccessCache(accessCache),
            mMaxTimeoutSeconds(maxTimeoutSeconds)
    {}
    virtual ~AccessSelect() {}

    void Process(fcgi::Request& request,
                 const fcgi::KeyedFieldMap& keyedFields,
                 const fcgi::ParameterMap& parameters);

protected:
    AccessCache& mAccessCache;
    int mMaxTimeoutSeconds;
};


/* AccessAbortSelect : aborts a Select on an Access
 *
 */
class AccessAbortSelect : public fcgi::Handler
{
public:

    AccessAbortSelect(AccessCache& accessCache) :
            fcgi::Handler("AccessAbortSelect"),
            mAccessCache(accessCache)
    {}
    virtual ~AccessAbortSelect() {}

    void Process(fcgi::Request& request,
                 const fcgi::KeyedFieldMap& keyedFields,
                 const fcgi::ParameterMap& parameters);

protected:
    AccessCache& mAccessCache;
};


class AccessGetColumns : public fcgi::Handler
{
public:
    AccessGetColumns(AccessCache& accessCache) :
        Handler("AccessGetColumns"),
        mAccessCache(accessCache)
    {}

    void Process(fcgi::Request& request,
                 const fcgi::KeyedFieldMap& keyedFields,
                 const fcgi::ParameterMap& parameters);

protected:
    AccessCache& mAccessCache;
};


class AccessHasColumn : public fcgi::Handler
{
public:
    AccessHasColumn(AccessCache& accessCache) :
        Handler("AccessHasColumn"),
        mAccessCache(accessCache)
    {}

    void Process(fcgi::Request& request,
                 const fcgi::KeyedFieldMap& keyedFields,
                 const fcgi::ParameterMap& parameters);

protected:
    AccessCache& mAccessCache;
};


/* AccessExtents : performs Extents on an Access
 *
 */
class AccessExtents : public fcgi::Handler
{
public:
    AccessExtents(AccessCache& accessCache) :
            fcgi::Handler("AccessExtents"),
            mAccessCache(accessCache)
    {}
    virtual ~AccessExtents() {}

    void Process(fcgi::Request& request,
                 const fcgi::KeyedFieldMap& keyedFields,
                 const fcgi::ParameterMap& parameters);

protected:
    AccessCache& mAccessCache;
};

/* AccessTick : keeps access open
 *
 */
class AccessTick : public fcgi::Handler
{
public:
    AccessTick(AccessCache& accessCache) :
            fcgi::Handler("AccessTick"),
            mAccessCache(accessCache)
    {}
    virtual ~AccessTick() {}

    void Process(fcgi::Request& request,
                 const fcgi::KeyedFieldMap& keyedFields,
                 const fcgi::ParameterMap& parameters);

protected:
    AccessCache& mAccessCache;
};


/* AccessEnableGC : enables or disables garbage collection
 *
 */
class AccessEnableGC : public fcgi::Handler
{
public:
    AccessEnableGC(AccessCache& accessCache) :
            fcgi::Handler("AccessEnableGC"),
            mAccessCache(accessCache)
    {}
    virtual ~AccessEnableGC() {}

    void Process(fcgi::Request& request,
                 const fcgi::KeyedFieldMap& keyedFields,
                 const fcgi::ParameterMap& parameters);

protected:
    AccessCache& mAccessCache;
};


/* AccessClose : deletes Access
 *
 */
class AccessClose : public fcgi::Handler
{
public:
    AccessClose(AccessCache& accessCache) :
            fcgi::Handler("AccessClose"),
            mAccessCache(accessCache)
    {}
    virtual ~AccessClose() {}

    void Process(fcgi::Request& request,
                 const fcgi::KeyedFieldMap& keyedFields,
                 const fcgi::ParameterMap& parameters);

protected:
    AccessCache& mAccessCache;
};


}

#endif
