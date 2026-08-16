//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//

#include <mfcgi/exception.h>
#include <mfcgi/header.h>
#include <mcor/strutil.h>
#include <mcor/json_time.h>

#include <nabu/filenamer.h>

#include "uri_access.h"


namespace nabu {

void
AccessCreateIop::Process(fcgi::Request& request,
                        const fcgi::KeyedFieldMap& keyedFields,
                        const fcgi::ParameterMap& parameters)
{
    cor::TimeRange tr = parameters.GetTimeRange("timerange");
    IterationDirection direction = parameters.GetBool("backwards_iteration") ? eIterateBackwards : eIterateForwards;

    std::string accessUuid;
    try {
        accessUuid = keyedFields.at("access_handle");
    } catch (const cor::Exception&)
    {
        throw fcgi::Exception(400, "missing operation ID");
    }

    IOAccess ac;
    try {
        ac = mAccessCache.Get(accessUuid);
    } catch (...)
    {
        throw fcgi::Exception(404, "unknown or expired access '%s'", accessUuid.c_str());
    }

    IOOperationPtr iop = (*ac).CreateIOOperation(tr, direction);
    mIOPCache.Put(iop->GetHandle().string(), iop, ac->GetHandle().string(), &mAccessCache);

    Json::Value newUuid = iop->GetHandle().string();

    fcgi::Header responseHeader;
    request.Reply(200, responseHeader, newUuid);
}

void
AccessQuery::Process(fcgi::Request& request,
                         const fcgi::KeyedFieldMap& keyedFields,
                         const fcgi::ParameterMap& parameters)
{
    std::string accessHandle;

    try {
        accessHandle = keyedFields.at("access_handle");
    } catch (const cor::Exception&)
    {
        throw fcgi::Exception(400, "missing access ID");
    }

    int timeoutRequested = parameters.GetInteger("timeout", -1);
    int timeout = timeoutRequested;
    if ((timeout > mMaxTimeoutSeconds) || (timeout < 0))
        timeout = mMaxTimeoutSeconds;

    IOAccess ac;
    try {
        ac = mAccessCache.Get(accessHandle);
    } catch (const cor::Exception&)
    {
        throw fcgi::Exception(404, "unknown or expired access ID");
    }
    bool ready = (*ac)->Open(timeout);

    Json::Value v;
    if (timeoutRequested < 0) // infinite
        v = 0;
    else
        v = timeout;

    fcgi::Header responseHeader;
    request.Reply(ready ? 200 : 202, responseHeader, v);
}

void
AccessSelect::Process(fcgi::Request& request,
                            const fcgi::KeyedFieldMap& keyedFields,
                            const fcgi::ParameterMap& parameters)
{
    std::string iopUuid;
    try {
        iopUuid = keyedFields.at("access_handle");
    } catch (const cor::Exception&)
    {
        throw fcgi::Exception(400, "missing access ID");
    }

    IOAccess ac;
    try {
        ac = mAccessCache.Get(iopUuid);
    } catch (const cor::Exception&)
    {
        throw fcgi::Exception(404, "unknown or expired access ID");
    }

    nabu::WrittenColumnsMap wcm;
    std::set<MetaKey> columns;

    Json::Value root = parameters.GetJson("columns");

    // parse JSON into selected column set
    std::set<MetaKey> selectColumns;
    if (!root.isArray())
        throw fcgi::Exception(400, "bad JSON document: should be an Array");
    Json::ValueIterator i = root.begin();
    for (size_t j = 0; i != root.end(); i++, j++)
    {
        // DEFENSIVE; expect sequential index
        if (i.key().asInt() != j)
            throw fcgi::Exception(400, "bad JSON document: expected sequential index %ld, got %d", j, i.key().asInt());
        std::string s = (*i).asString();
        selectColumns.insert(s);
    }

    int timeoutRequested = parameters.GetInteger("timeout", -1);

    SelectResult r = (*ac)->Select(selectColumns, wcm, timeoutRequested);

    Json::Value v;
    if (r == eComplete)
    {
        wcm.ToJson(v);
    }

    fcgi::Header responseHeader;
    int code = 200; // complete
    if (r == eWaitAgain)
        code = 202;
    else if (r == eTimeout)
        code = 408;
    else if (r == eAbort)
        code = 410;
    request.Reply(code, responseHeader, v);
}

void
AccessAbortSelect::Process(fcgi::Request& request,
                             const fcgi::KeyedFieldMap& keyedFields,
                             const fcgi::ParameterMap& parameters)
{
    std::string iopUuid;
    try {
        iopUuid = keyedFields.at("access_handle");
    } catch (const cor::Exception&)
    {
        throw fcgi::Exception(400, "missing access ID");
    }

    IOAccess ac;
    try {
        ac = mAccessCache.Get(iopUuid);
    } catch (const cor::Exception&)
    {
        throw fcgi::Exception(404, "unknown or expired access ID");
    }

    bool aborted = (*ac)->AbortSelect();

    Json::Value v = aborted;

    fcgi::Header responseHeader;
    request.Reply(200, responseHeader, v);
}

void
AccessGetColumns::Process(fcgi::Request& request,
                 const fcgi::KeyedFieldMap& keyedFields,
                 const fcgi::ParameterMap& parameters)
{
    std::string iopUuid;
    try {
        iopUuid = keyedFields.at("access_handle");
    } catch (const cor::Exception&)
    {
        throw fcgi::Exception(400, "missing access ID");
    }

    IOAccess ac;
    try {
        ac = mAccessCache.Get(iopUuid);
    } catch (const cor::Exception&)
    {
        throw fcgi::Exception(404, "unknown or expired access ID");
    }
    
    std::vector<nabu::MetaKey> columns;
    ac->GetColumns(nabu::MetaKey(), columns);

    Json::Value v;
    v[(int)0]; // force to empty array type
    for (int i = 0; i < columns.size(); i++)
    {
        v[i] = columns[i].GetLiteral();
    }

    fcgi::Header responseHeader;
    request.Reply(200, responseHeader, v);
}

void
AccessHasColumn::Process(fcgi::Request& request,
                 const fcgi::KeyedFieldMap& keyedFields,
                 const fcgi::ParameterMap& parameters)
{
    std::string iopUuid;
    try {
        iopUuid = keyedFields.at("access_handle");
    } catch (const cor::Exception&)
    {
        throw fcgi::Exception(400, "missing access ID");
    }

    IOAccess ac;
    try {
        ac = mAccessCache.Get(iopUuid);
    } catch (const cor::Exception&)
    {
        throw fcgi::Exception(404, "unknown or expired access ID");
    }

    std::string columnString;

    try {
        columnString = keyedFields.at("column");
    } catch (const cor::Exception&)
    {
        throw fcgi::Exception(400, "missing column name");
    }

    bool r;
    {
        r = ac->HasColumn(columnString);
    }

    fcgi::Header responseHeader;
    request.Reply(200, responseHeader, r);
}

void
AccessExtents::Process(fcgi::Request& request,
                          const fcgi::KeyedFieldMap& keyedFields,
                          const fcgi::ParameterMap& parameters)
{
    std::string iopUuid;
    try {
        iopUuid = keyedFields.at("access_handle");
    } catch (const cor::Exception&)
    {
        throw fcgi::Exception(400, "missing access ID");
    }

    IOAccess ac;
    try {
        ac = mAccessCache.Get(iopUuid);
    } catch (const cor::Exception&)
    {
        throw fcgi::Exception(404, "unknown or expired access ID");
    }

    nabu::WrittenColumnsMap wcm;
    std::set<MetaKey> columns;

    Json::Value root = parameters.GetJson("columns");

    // parse JSON into selected column set
    std::set<MetaKey> selectColumns;
    if (!root.isArray())
        throw fcgi::Exception(400, "bad JSON document: should be an Array");
    Json::ValueIterator i = root.begin();
    for (size_t j = 0; i != root.end(); i++, j++)
    {
        // DEFENSIVE; expect sequential index
        if (i.key().asInt() != j)
            throw fcgi::Exception(400, "bad JSON document: expected sequential index %ld, got %d", j, i.key().asInt());
        std::string s = (*i).asString();
        selectColumns.insert(s);
    }

    std::set<MetaKey>::const_iterator j = selectColumns.begin();
    (*ac)->Extents(selectColumns, wcm);

    Json::Value v;
    wcm.ToJson(v);

    fcgi::Header responseHeader;
    request.Reply(200, responseHeader, v);
}


void
AccessTick::Process(fcgi::Request& request,
                             const fcgi::KeyedFieldMap& keyedFields,
                             const fcgi::ParameterMap& parameters)
{
    std::string accessUuid;
    try {
        accessUuid = keyedFields.at("access_handle");
    } catch (const cor::Exception&)
    {
        throw fcgi::Exception(400, "missing access ID");
    }

    IOAccess ac;
    try {
        // fetching from the cache itself refreshes the timeout
        ac = mAccessCache.Get(accessUuid);
    } catch (const cor::Exception&)
    {
        throw fcgi::Exception(404, "unknown or expired access ID");
    }

    fcgi::Header responseHeader;
    request.Reply(200, responseHeader);
}

void
AccessEnableGC::Process(fcgi::Request& request,
                             const fcgi::KeyedFieldMap& keyedFields,
                             const fcgi::ParameterMap& parameters)
{
    std::string accessUuid;
    try {
        accessUuid = keyedFields.at("access_handle");
    } catch (const cor::Exception&)
    {
        throw fcgi::Exception(400, "missing access ID");
    }

    IOAccess ac;
    try {
        ac = mAccessCache.Get(accessUuid);
    } catch (const cor::Exception&)
    {
        throw fcgi::Exception(404, "unknown or expired access ID");
    }
    bool disable = parameters.GetBool("disable");
    if (disable)
        ac->DisableGarbageCollection();
    else
        ac->EnableGarbageCollection();

    fcgi::Header responseHeader;
    request.Reply(200, responseHeader);
}

void
AccessClose::Process(fcgi::Request& request,
                         const fcgi::KeyedFieldMap& keyedFields,
                         const fcgi::ParameterMap& parameters)
{
    std::string iopUuid;

    try {
        iopUuid = keyedFields.at("access_handle");
    } catch (...)
    {
        throw fcgi::Exception(400, "missing access handle");
    }

    try {
        mAccessCache.Remove(iopUuid);
    } catch (...)
    {
        throw fcgi::Exception(404, "unknown or expired access handle");
    }

    fcgi::Header responseHeader;
    request.Reply(200, responseHeader);
}


} // end namespace
