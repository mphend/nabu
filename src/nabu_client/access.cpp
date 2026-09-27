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
class TickThread : public cor::Thread {
public:
    TickThread(nabu::Access *access) : cor::Thread("Tick"), mAccess(access) {
    }


    nabu::Access *mAccess;


    void threadFunction() {
        while (!stopNow()) {
            try {
                mAccess->tick();
            } catch (const cor::Exception &err) {
                printf("tick error: %s\n", err.what());
            }
            wait(10);
        }
    }
};


Access::Access(nabu::BranchPtr branch,
               const muuid::uuid &handle,
               nabu::AccessType type,
               const cor::BigNumberRange &timeRange) : nabu::Access(branch, handle, type, timeRange),
                                                  mBorrowed(false),
                                                  mTickThread(NULL) {
    mTimeRange = timeRange;

    mTickThread = new TickThread(this);
    mTickThread->start();
}


Access::Access(nabu::TagPtr tag,
               const muuid::uuid &handle,
               const cor::BigNumberRange &timeRange) : nabu::Access(tag, handle, timeRange),
                                                  mBorrowed(false),
                                                  mTickThread(NULL) {
    mTimeRange = timeRange;

    mTickThread = new TickThread(this);
    mTickThread->start();
}


Access::~Access() {
    //printf("~Access() %s %s\n", IsRead() ? "(read)" : "(write)", mTimeRange.print().c_str());
    if (mTickThread) {
        mTickThread->stop();
        delete mTickThread;
        mTickThread = NULL;
    }

    if (mBorrowed)
        return;

    // must eat exceptions that Close() could throw
    try {
        close();
    } catch (...) {
    }
}


nabu::IOOperationPtr Access::createIOOperation(const cor::BigNumberRange &timeRange, IterationDirection direction) {
    DEBUG_LOCAL("Access(client)::CreateIOOperation %s%s\n",
                timeRange.print().c_str(),
                direction == eIterateForwards ? "" : " (backwards)");

    // Create the new IO operation
    try {
        http::Request rq;
        http::ParameterMap p;

        p.setTimeRange("timerange", timeRange);
        p.setBool("backwards_iteration", direction == eIterateBackwards);

        http::RequestPtr response = rq.post(
            mBranch->getDatabase().getUrl() + "/access/" + getHandle().string() + "/iop", p);

        response->assertNonErrorCode();
        muuid::uuid handle;
        handle.set(response->getJson().asString());

        IOOperationPtr r(new IOOperation(mBranch->getDatabase().getUrl(), this, timeRange, direction, handle));
        return r;
    } catch (cor::Exception &err) {
        err.setWhat("Access::CreateIOOperation() -- %s", err.what());
        throw err;
    }
}


bool Access::open(int secWait) {
    DEBUG_LOCAL("Access(client)::Open%s\n", "");
    try {
        // SANITY
        if (mHandle.is_nil())
            throw cor::Exception("Access has not yet been created");

        // don't make call if already open
        if (isOpen())
            return true;

        // this keeps track of the total time waited, since the server may
        // choose to wait less in order to keep the socket happy
        int timeoutSecIn = secWait;
        if (secWait < 0)
            timeoutSecIn = -1; // all negative numbers are mapped to this
        int timeoutSec = timeoutSecIn;

        bool open = false;
        while (!open) {
            http::Request rq;
            http::ParameterMap p;
            p.setInteger("timeout", timeoutSec);

            http::RequestPtr response = rq.post(mBranch->getDatabase().getUrl() + "/access/" + mHandle.string(), p, 35);

            if (response->code() == 200) {
                open = true;
            } else if (response->code() == 202) {
                // if this is not an infinite timeout, decrement the total time
                // waited
                if (timeoutSecIn >= 0) {
                    timeoutSec -= response->getJson().asInt();

                    // DEFENSIVE
                    if (timeoutSec < 0) // went negative, should not happen
                    {
                        printf("Warning: finite timeout count went negative\n");
                        timeoutSec = 0;
                    }
                }
            } else {
                // any other code, throw; it can't be 200
                response->assertNonErrorCode();
            }

            if (timeoutSec == 0)
                break; // timed out (outer loop)
        }
        if (open) {
            cor::ObjectLocker lock(mMutex);
            mIsOpen = true;
        }
        return open;
    } catch (cor::Exception &err) {
        err.setWhat("Access::Open() -- %s", err.what());
        throw err;
    }
}


SelectResult Access::select(const std::set<nabu::ColumnName> &columns,
               nabu::WrittenColumnsMap &wcm,
               int timeoutSecIn) {
    DEBUG_LOCAL("Access(client)::Select() -- timeout = %d\n", timeoutSecIn);
    if (!isOpen())
        throw cor::Exception("Cannot Select() when Access is not yet Open");

    try {
        while (true) {
            http::Request rq;
            http::ParameterMap p;

            // encode column set into JSON
            Json::Value v;
            std::set<nabu::ColumnName>::const_iterator j = columns.begin();
            for (int i = 0; i < columns.size(); i++, j++) {
                v[i] = j->getLiteral();
            }
            p.setJson("columns", v);

            // be willing to wait whatever is our timeout, plus 60 seconds; the far
            // end may not block that long
            int callTimeoutSeconds = 60;
            {
                if (timeoutSecIn > 0)
                    callTimeoutSeconds += timeoutSecIn;
                p.setInteger("timeout", timeoutSecIn);
            }

            http::RequestPtr response = rq.post(
                mBranch->getDatabase().getUrl() + "/access/" + mHandle.string() + "/select",
                p,
                callTimeoutSeconds);

            if (response->code() == 202) // wait again
            {
                continue; // wait again
            } else if (response->code() == 408) // request timeout
            {
                return eTimeout;
            } else if (response->code() == 410) // gone
            {
                return eAbort;
            } else {
                response->assertNonErrorCode();
                // parse WCM
                wcm.fromJson(response->getJson());
                return eComplete;
            }
        } // end while
    } catch (cor::Exception &err) {
        err.setWhat("Access::Select() -- %s", err.what());
        throw err;
    }
}


bool Access::abortSelect() {
    DEBUG_LOCAL("Access(client)::AbortSelect%s\n", "");
    if (!isOpen())
        throw cor::Exception("Cannot call AbortSelect() when Access is not yet Open");

    try {
        http::ParameterMap p;
        http::Request rq;

        http::RequestPtr response = rq.post(
            mBranch->getDatabase().getUrl() + "/access/" + mHandle.string() + "/abortselect", p);
        response->assertNonErrorCode();

        return response->getJson().asBool();
    } catch (cor::Exception &err) {
        err.setWhat("Access::AbortSelect() -- %s", err.what());
        throw err;
    }
}


void Access::getColumns(const ColumnName &column, std::vector<ColumnName> &columns) {
    DEBUG_LOCAL("Access(client)::getColumns%s\n", "");
    try {
        http::Request rq;

        http::ParameterMap p;
        http::RequestPtr response = rq.get(mDatabase.getUrl() +
                                           "/database/" + mDatabase.getInstanceName() +
                                           "/access/" + getHandle().string() +
                                           "/columns", p);
        response->assertNonErrorCode();

        // convert JSON into Metakeys
        http::JsonPtr v = response->getJsonPtr();
        // DEFENSIVE!
        if (!v->isArray())
            throw cor::Exception("expected Array response");
        Json::ValueIterator i = v->begin();
        for (; i != v->end(); i++) {
            std::string s = (*i).asString();
            columns.push_back(nabu::ColumnName(s)); // constructor parses slash-delimited string
        }
    } catch (const std::exception &err) {
        throw cor::Exception("Access::getColumns() -- %s", err.what());
    }
}


bool Access::hasColumn(const nabu::ColumnName &column) {
    DEBUG_LOCAL("Access(client)::HasColumn %s\n", column.getLiteral().c_str());
    try {
        http::Request rq;

        http::ParameterMap p;
        http::RequestPtr response = rq.get(mDatabase.getUrl() +
                                           "/database/" + mDatabase.getInstanceName() +
                                           "/access/" + getHandle().string() +
                                           "/column/" + column.getLiteral(':'), p);
        response->assertNonErrorCode();

        return response->getJson().asBool();
    } catch (const std::exception &err) {
        throw cor::Exception("Access::HasColumn() -- %s", err.what());
    }
}


void Access::extents(const std::set<ColumnName> &columns, WrittenColumnsMap &wcm) {
    DEBUG_LOCAL("Access(client)::Extents%s\n", "");
    if (!isOpen())
        throw cor::Exception("Cannot call Extents() when Access is not yet Open");

    try {
        http::ParameterMap p;
        http::Request rq;

        // encode column set into JSON
        Json::Value v;
        std::set<nabu::ColumnName>::const_iterator j = columns.begin();
        for (int i = 0; i < columns.size(); i++, j++) {
            v[i] = j->getLiteral();
        }
        p.setJson("columns", v);

        http::RequestPtr response = rq.post(
            mBranch->getDatabase().getUrl() + "/access/" + mHandle.string() + "/extents", p);
        response->assertNonErrorCode();

        wcm.fromJson(response->getJson());
    } catch (cor::Exception &err) {
        err.setWhat("Access::Extents() -- %s", err.what());
        throw err;
    }
}


void Access::tick() {
    try {
        http::ParameterMap p;
        http::Request rq;

        http::RequestPtr response = rq.put(mBranch->getDatabase().getUrl() + "/access/" + mHandle.string() + "/tick",
                                           p);
        response->assertNonErrorCode();
    } catch (cor::Exception &err) {
        err.setWhat("Access::Tick() -- %s", err.what());
        throw err;
    }
}


void Access::disableGarbageCollection() {
    try {
        http::ParameterMap p;
        http::Request rq;

        p.setBool("disable", true);

        http::RequestPtr response = rq.put(mBranch->getDatabase().getUrl() + "/access/" + mHandle.string() + "/garbage",
                                           p);
        response->assertNonErrorCode();
    } catch (cor::Exception &err) {
        err.setWhat("Access::DisableGarbageCollection() -- %s", err.what());
        throw err;
    }
}


void Access::enableGarbageCollection() {
    try {
        http::ParameterMap p;
        http::Request rq;

        p.setBool("disable", false);

        http::RequestPtr response = rq.put(mBranch->getDatabase().getUrl() + "/access/" + mHandle.string() + "/garbage",
                                           p);
        response->assertNonErrorCode();
    } catch (cor::Exception &err) {
        err.setWhat("Access::EnableGarbageCollection() -- %s", err.what());
        throw err;
    }
}


const muuid::uuid& Access::getHandle() const {
    // Don't allow stringification of an invalid handle
    if (mHandle.is_nil()) {
        throw cor::Exception("Access::GetHandle() -- access is not yet opened\n");
    }

    return mHandle;
}


void Access::toJson(Json::Value &v) const {
    v["url"] = mBranch->getDatabase().getUrl().getLiteral();
    v["uuid"] = mHandle.string();
    v["type"] = mType == eRead ? "read" : "write";
    Json::timeRangeToJson(mTimeRange, v["timerange"]);
}


void Access::borrow() {
    cor::ObjectLocker lock(mMutex);
    mBorrowed = true;
    mIsOpen = true;
}


void Access::close() {
    DEBUG_LOCAL("Access(client)::Close%s\n", "");
    // SANITY
    if (mHandle.is_nil())
        return;

    try {
        http::ParameterMap p;
        http::Request rq;

        http::RequestPtr response = rq.Delete(mBranch->getDatabase().getUrl() + "/access/" + mHandle.string(), p);
        response->assertNonErrorCode();

        mHandle.string() = "";
        cor::ObjectLocker lock(mMutex);
        mIsOpen = false;
    } catch (cor::Exception &err) {
        err.setWhat("Access::Close() -- %s", err.what());
        throw err;
    }
}

} // end namespace
}
