//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//
#pragma once

#include <mfcgi/handler.h>

#include "database_handler.h"
#include "database_map.h"
#include "nabu_server.h"

namespace nabu {


/* DatabaseOpenLabel : opens a branch or tag by name, in "read" or "write"
 * mode, returning a handle for the new open
 */
class DatabaseOpenLabel : public fcgi::DatabaseHandler
{
public:
    DatabaseOpenLabel(DatabaseMap& databases, LabelCache& labelCache, AccessCache& accessCache) :
        DatabaseHandler(databases, "DatabaseOpenLabel"),
        mLabelCache(labelCache),
        mAccessCache(accessCache)
    {}

    void process(fcgi::Request& request,
                 const fcgi::KeyedFieldMap& keyedFields,
                 const fcgi::ParameterMap& parameters);
protected:
    LabelCache& mLabelCache;
    AccessCache& mAccessCache;
};


/* LabelClose : closes an open label, and any Accesses created from it
 */
class LabelClose : public fcgi::Handler
{
public:
    LabelClose(LabelCache& labelCache) :
        fcgi::Handler("LabelClose"),
        mLabelCache(labelCache)
    {}

    void process(fcgi::Request& request,
                 const fcgi::KeyedFieldMap& keyedFields,
                 const fcgi::ParameterMap& parameters);
protected:
    LabelCache& mLabelCache;
};


/* LabelTick : keeps an open label from aging out
 */
class LabelTick : public fcgi::Handler
{
public:
    LabelTick(LabelCache& labelCache) :
        fcgi::Handler("LabelTick"),
        mLabelCache(labelCache)
    {}

    void process(fcgi::Request& request,
                 const fcgi::KeyedFieldMap& keyedFields,
                 const fcgi::ParameterMap& parameters);
protected:
    LabelCache& mLabelCache;
};


/* LabelRemove : marks a write-opened label for deletion when it is closed
 */
class LabelRemove : public fcgi::Handler
{
public:
    LabelRemove(LabelCache& labelCache) :
        fcgi::Handler("LabelRemove"),
        mLabelCache(labelCache)
    {}

    void process(fcgi::Request& request,
                 const fcgi::KeyedFieldMap& keyedFields,
                 const fcgi::ParameterMap& parameters);
protected:
    LabelCache& mLabelCache;
};


/* LabelDeleteColumn : deletes a column of a write-opened branch
 */
class LabelDeleteColumn : public fcgi::Handler
{
public:
    LabelDeleteColumn(LabelCache& labelCache) :
        fcgi::Handler("LabelDeleteColumn"),
        mLabelCache(labelCache)
    {}

    void process(fcgi::Request& request,
                 const fcgi::KeyedFieldMap& keyedFields,
                 const fcgi::ParameterMap& parameters);
protected:
    LabelCache& mLabelCache;
};


/* LabelCreateAccess : creates an Access of an open label
 */
class LabelCreateAccess : public fcgi::Handler
{
public:
    LabelCreateAccess(LabelCache& labelCache, AccessCache& accessCache, IOPCache& iopCache) :
        fcgi::Handler("LabelCreateAccess"),
        mLabelCache(labelCache),
        mAccessCache(accessCache),
        mIopCache(iopCache)
    {}

    void process(fcgi::Request& request,
                 const fcgi::KeyedFieldMap& keyedFields,
                 const fcgi::ParameterMap& parameters);
protected:
    LabelCache& mLabelCache;
    AccessCache& mAccessCache;
    IOPCache& mIopCache;
};

}
