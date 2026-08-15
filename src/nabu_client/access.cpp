//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//

#include <interweb/request.h>
#include <json/reader.h>
#include <mcor/json_time.h>
#include <json/writer.h>
#include <json/value.h>

#include <mcor/binary.h>

#include <nabu/io_op.h>
#include <nabu/tag_imp.h>

#include "access.h"
#include "branch.h"
#include "iop.h"

#define DEBUG 0
#define DEBUG_LOCAL(fmt, ...) \
            do { if (DEBUG) fprintf(stderr, fmt, __VA_ARGS__); } while (0)

namespace nabu {
namespace client {

/** Class TickThread
 *
 */
class TickThread : public cor::Thread
{
public:
    TickThread(nabu::Access* access) : cor::Thread("Tick"), mAccess(access)
    {}

    nabu::Access* mAccess;

    void ThreadFunction()
    {
        while (!StopNow())
        {
            try {
                mAccess->Tick();
            } catch (const cor::Exception& err)
            {
                printf("tick error: %s\n", err.what());
            }
            Wait(10);
        }
    }
};

Access::Access(nabu::BranchPtr branch,
               const muuid::uuid& handle,
               nabu::AccessType type,
               const cor::TimeRange& timeRange) :
    nabu::Access(branch, handle, type, timeRange),
    mBorrowed(false),
    mTickThread(NULL)
{
    mTimeRange = timeRange;

    mTickThread = new TickThread(this);
    mTickThread->Start();
}

Access::Access(nabu::TagPtr tag,
               const muuid::uuid& handle,
               const cor::TimeRange& timeRange) :
    nabu::Access(tag, handle, timeRange),
    mBorrowed(false),
    mTickThread(NULL)
{
    mTimeRange = timeRange;

    mTickThread = new TickThread(this);
    mTickThread->Start();
}

Access::~Access()
{
    //printf("~Access() %s %s\n", IsRead() ? "(read)" : "(write)", mTimeRange.Print().c_str());
    if (mTickThread)
    {
        mTickThread->Stop();
        delete mTickThread;
        mTickThread = NULL;
    }

    if (mBorrowed)
        return;

    // must eat exceptions that Close() could throw
    try {
        Close();
    } catch (...)
    {}
}

nabu::IOOperationPtr
Access::CreateIOOperation(const cor::TimeRange& timeRange, IterationDirection direction)
{
    DEBUG_LOCAL("Access(client)::CreateIOOperation %s%s\n",
                timeRange.Print().c_str(),
                direction == eIterateForwards ? "" : " (backwards)");

    // Create the new IO operation
    try {
        http::Request rq;
        http::ParameterMap p;

        p.SetTimeRange("timerange", timeRange);
        p.SetBool("backwards_iteration", direction == eIterateBackwards);

        http::RequestPtr response = rq.Post(mBranch->GetDatabase().GetUrl() + "/access/" + GetHandle().string() + "/iop", p);

        response->AssertNonErrorCode();
        muuid::uuid handle;
        handle.set(response->GetJson().asString());

        IOOperationPtr r(new IOOperation(mBranch->GetDatabase().GetUrl(), this, timeRange, direction, handle));
        return r;

    }
    catch (cor::Exception& err)
    {
        err.SetWhat("Access::CreateIOOperation() -- %s", err.what());
        throw err;
    }
}

bool
Access::Open(int secWait)
{
    DEBUG_LOCAL("Access(client)::Open%s\n", "");
    try
    {
        // SANITY
        if (mHandle.is_nil())
            throw cor::Exception("Access has not yet been created");

        // don't make call if already open
        if (IsOpen())
            return true;

        // this keeps track of the total time waited, since the server may
        // choose to wait less in order to keep the socket happy
        int timeoutSecIn = secWait;
        if (secWait < 0)
            timeoutSecIn = -1; // all negative numbers are mapped to this
        int timeoutSec = timeoutSecIn;

        bool open = false;
        while (!open)
        {

            http::Request rq;
            http::ParameterMap p;
            p.SetInteger("timeout", timeoutSec);

            http::RequestPtr response = rq.Post(mBranch->GetDatabase().GetUrl() + "/access/" + mHandle.string(), p, 35);

            if (response->Code() == 200)
            {
                open = true;
            }
            else if (response->Code() == 202)
            {
                // if this is not an infinite timeout, decrement the total time
                // waited
                if (timeoutSecIn >= 0)
                {
                    timeoutSec -= response->GetJson().asInt();

                    // DEFENSIVE
                    if (timeoutSec < 0) // went negative, should not happen
                    {
                        printf("Warning: finite timeout count went negative\n");
                        timeoutSec = 0;
                    }
                }
            }
            else
            {
                // any other code, throw; it can't be 200
                response->AssertNonErrorCode();
            }

            if (timeoutSec == 0)
                break; // timed out (outer loop)
        }
        if (open) {
            cor::ObjectLocker lock(mMutex);
            mIsOpen = true;
        }
        return open;
    }
    catch (cor::Exception& err)
    {

        err.SetWhat("Access::Open() -- %s", err.what());
        throw err;
    }
}

SelectResult
Access::Select(const std::set<nabu::MetaKey>& columns,
               nabu::WrittenColumnsMap& wcm,
               int timeoutSecIn)
{
    DEBUG_LOCAL("Access(client)::Select() -- timeout = %d\n", timeoutSecIn);
    if (!IsOpen())
        throw cor::Exception("Cannot Select() when Access is not yet Open");

    try {

        while (true)
        {
            http::Request rq;
            http::ParameterMap p;

            // encode column set into JSON
            Json::Value v;
            std::set<nabu::MetaKey>::const_iterator j = columns.begin();
            for (int i = 0; i < columns.size(); i++, j++)
            {
                v[i] = j->GetLiteral();
            }
            p.SetJson("columns", v);

            // be willing to wait whatever is our timeout, plus 60 seconds; the far
            // end may not block that long
            int callTimeoutSeconds = 60;
            {
                if (timeoutSecIn > 0)
                    callTimeoutSeconds += timeoutSecIn;
                p.SetInteger("timeout", timeoutSecIn);
            }

            http::RequestPtr response = rq.Post(mBranch->GetDatabase().GetUrl() + "/access/" + mHandle.string() + "/select",
                                                p,
                                                callTimeoutSeconds);

            if (response->Code() == 202) // wait again
            {
                continue; // wait again
            }
            else if (response->Code() == 408) // request timeout
            {
                return eTimeout;
            }
            else if (response->Code() == 410) // gone
            {
                return eAbort;
            }
            else
            {
                response->AssertNonErrorCode();
                // parse WCM
                wcm.FromJson(response->GetJson());
                return eComplete;
            }

        } // end while
    }
    catch (cor::Exception& err)
    {
        err.SetWhat("Access::Select() -- %s", err.what());
        throw err;
    }
}

bool
Access::AbortSelect()
{
    DEBUG_LOCAL("Access(client)::AbortSelect%s\n", "");
    if (!IsOpen())
        throw cor::Exception("Cannot call AbortSelect() when Access is not yet Open");

    try {
        http::ParameterMap p;
        http::Request rq;

        http::RequestPtr response = rq.Post(mBranch->GetDatabase().GetUrl() + "/access/" + mHandle.string() + "/abortselect", p);
        response->AssertNonErrorCode();

        return response->GetJson().asBool();
    }
    catch (cor::Exception& err)
    {
        err.SetWhat("Access::AbortSelect() -- %s", err.what());
        throw err;
    }
}

void
Access::GetColumns(const MetaKey& column, std::vector<MetaKey>& columns)
{
    DEBUG_LOCAL("Access(client)::GetColumns%s\n", "");
    try {
        http::Request rq;

        http::ParameterMap p;
        http::RequestPtr response = rq.Get(mDatabase.GetUrl() +
                                              "/database/" + mDatabase.GetInstanceName() +
                                              "/access/" + GetHandle().string() +
                                              "/columns", p);
        response->AssertNonErrorCode();

        // convert JSON into Metakeys
        http::JsonPtr v = response->GetJsonPtr();
        // DEFENSIVE!
        if (!v->isArray())
            throw cor::Exception("expected Array response");
        Json::ValueIterator i = v->begin();
        for (; i != v->end(); i++)
        {
            std::string s = (*i).asString();
            columns.push_back(nabu::MetaKey(s)); // constructor parses slash-delimited string
        }
    }
    catch (const std::exception& err)
    {
        throw cor::Exception("Access::GetColumns() -- %s", err.what());
    }
}

bool
Access::HasColumn(const nabu::MetaKey &column)
{
    DEBUG_LOCAL("Access(client)::HasColumn %s\n", column.GetLiteral().c_str());
    try {
        http::Request rq;

        http::ParameterMap p;
        http::RequestPtr response = rq.Get(mDatabase.GetUrl() +
                                           "/database/" + mDatabase.GetInstanceName() +
                                           "/access/" + GetHandle().string() +
                                           "/column/" + column.GetLiteral(':'), p);
        response->AssertNonErrorCode();

        return response->GetJson().asBool();
    }
    catch (const std::exception& err)
    {
        throw cor::Exception("Access::HasColumn() -- %s", err.what());
    }
}

void
Access::Extents(const std::set<MetaKey>& columns, WrittenColumnsMap& wcm)
{
    DEBUG_LOCAL("Access(client)::Extents%s\n", "");
    if (!IsOpen())
        throw cor::Exception("Cannot call Extents() when Access is not yet Open");

    try {
        http::ParameterMap p;
        http::Request rq;

        // encode column set into JSON
        Json::Value v;
        std::set<nabu::MetaKey>::const_iterator j = columns.begin();
        for (int i = 0; i < columns.size(); i++, j++)
        {
            v[i] = j->GetLiteral();
        }
        p.SetJson("columns", v);

        http::RequestPtr response = rq.Post(mBranch->GetDatabase().GetUrl() + "/access/" + mHandle.string() + "/extents", p);
        response->AssertNonErrorCode();

        wcm.FromJson(response->GetJson());
    }
    catch (cor::Exception& err)
    {
        err.SetWhat("Access::Extents() -- %s", err.what());
        throw err;
    }
}

void
Access::Tick()
{
    try {
        http::ParameterMap p;
        http::Request rq;

        http::RequestPtr response = rq.Put(mBranch->GetDatabase().GetUrl() + "/access/" + mHandle.string() + "/tick", p);
        response->AssertNonErrorCode();
    }
    catch (cor::Exception& err)
    {
        err.SetWhat("Access::Tick() -- %s", err.what());
        throw err;
    }
}

void
Access::DisableGarbageCollection()
{
    try {
        http::ParameterMap p;
        http::Request rq;

        p.SetBool("disable", true);

        http::RequestPtr response = rq.Put(mBranch->GetDatabase().GetUrl() + "/access/" + mHandle.string() + "/garbage", p);
        response->AssertNonErrorCode();
    }
    catch (cor::Exception& err)
    {
        err.SetWhat("Access::DisableGarbageCollection() -- %s", err.what());
        throw err;
    }
}

void
Access::EnableGarbageCollection()
{
    try {
        http::ParameterMap p;
        http::Request rq;

        p.SetBool("disable", false);

        http::RequestPtr response = rq.Put(mBranch->GetDatabase().GetUrl() + "/access/" + mHandle.string() + "/garbage", p);
        response->AssertNonErrorCode();
    }
    catch (cor::Exception& err)
    {
        err.SetWhat("Access::EnableGarbageCollection() -- %s", err.what());
        throw err;
    }
}

const muuid::uuid&
Access::GetHandle() const
{
    // Don't allow stringification of an invalid handle
    if (mHandle.is_nil())
    {
        throw cor::Exception("Access::GetHandle() -- access is not yet opened\n");
    }

    return mHandle;
}

void
Access::ToJson(Json::Value& v) const
{
    v["url"] = mBranch->GetDatabase().GetUrl().GetLiteral();
    v["uuid"] = mHandle.string();
    v["type"] = mType == eRead ? "read" : "write";
    Json::TimeRangeToJson(mTimeRange, v["timerange"]);
}

void Access::Borrow() {
    cor::ObjectLocker lock(mMutex);
    mBorrowed = true;
    mIsOpen = true;
}

void
Access::Close()
{
    DEBUG_LOCAL("Access(client)::Close%s\n", "");
    // SANITY
    if (mHandle.is_nil())
        return;

    try {
        http::ParameterMap p;
        http::Request rq;

        http::RequestPtr response = rq.Delete(mBranch->GetDatabase().GetUrl() + "/access/" + mHandle.string(), p);
        response->AssertNonErrorCode();

        mHandle.string() = "";
        cor::ObjectLocker lock(mMutex);
        mIsOpen = false;
    }
    catch (cor::Exception& err)
    {
        err.SetWhat("Access::Close() -- %s", err.what());
        throw err;
    }
}


} // end namespace
}
