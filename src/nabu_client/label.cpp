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

#include <nabu/database.h>

#include "access.h"
#include "label.h"
#include "iop.h"

#define DEBUG 0
#define DEBUG_LOCAL(fmt, ...) \
            do { if (DEBUG) fprintf(stderr, fmt, __VA_ARGS__); } while (0)

namespace nabu {
namespace client {

namespace {

/** class LabelTickThread : keeps a remote open from aging out on the
 *  far end, as client::Access's own TickThread does for an Access
 */
class LabelTickThread : public cor::Thread {
public:
    LabelTickThread(nabu::Label *label) : cor::Thread("LabelTick"), mLabel(label) {
    }

    nabu::Label *mLabel;

    void threadFunction() {
        while (!stopNow()) {
            try {
                mLabel->tick();
            } catch (const cor::Exception &err) {
                printf("label tick error: %s\n", err.what());
            }
            wait(10);
        }
    }
};

}


Label::Label(nabu::Database &database,
             const std::string &labelName,
             LabelType type,
             AccessType mode,
             const muuid::uuid &handle,
             const Version &version) : nabu::Label(database, labelName, type, mode, handle),
                                       mVersion(version),
                                       mTickThread(nullptr) {
    mTickThread = new LabelTickThread(this);
    mTickThread->start();
}


// A 404 means there is no such label, or the open timed out on the far
// end; either way this returns null rather than throwing, matching
// nabu::Database::openLabel().
nabu::LabelPtr Label::open(nabu::Database &database,
                           const std::string &labelName,
                           AccessType mode,
                           int timeout) {
    DEBUG_LOCAL("Label(client)::open %s (%s)\n", labelName.c_str(), accessTypeToString(mode).c_str());
    try {
        http::ParameterMap p;
        p.setString("mode", accessTypeToString(mode));
        p.setInteger("timeout", timeout);

        http::Request rq;
        http::RequestPtr response = rq.post(database.getUrl() +
                                            "/database/" + database.getInstanceName() +
                                            "/label/" + labelName +
                                            "/open", p);
        if (response->code() == 404)
            return nabu::LabelPtr();
        response->assertNonErrorCode();

        Json::Value v;
        response->getJson(v);
        muuid::uuid handle;
        handle.set(v["handle"].asString());
        Version version;
        version.fromJson(v["version"]);

        return nabu::LabelPtr(new Label(database, labelName, stringToLabelType(v["type"].asString()),
                                        mode, handle, version));
    } catch (const std::exception &err) {
        throw cor::Exception("Label::open() -- %s", err.what());
    }
}


// Closing the far end's open also closes every Access created from it
// there; each client::Access holds a LabelPtr to this, so none of them
// can still be in use by now.
Label::~Label() {
    if (mTickThread) {
        mTickThread->stop();
        delete mTickThread;
        mTickThread = nullptr;
    }

    // must eat exceptions; this is a destructor
    try {
        http::ParameterMap p;
        http::Request rq;
        http::RequestPtr response = rq.Delete(labelUrl(), p);
        response->assertNonErrorCode();
    } catch (const std::exception &err) {
        printf("Label(client)::~Label() -- could not close '%s': %s\n", getLiteral().c_str(), err.what());
    }
}


std::string Label::urlSegment() const {
    return isBranch() ? "branch" : "tag";
}


cor::Url Label::labelUrl() const {
    return mDatabase.getUrl() + ("/label/" + mHandle.string());
}


void Label::remove() {
    DEBUG_LOCAL("Label(client)::remove %s\n", getLiteral().c_str());
    try {
        http::ParameterMap p;
        http::Request rq;
        http::RequestPtr response = rq.put(labelUrl() + "/remove", p);
        response->assertNonErrorCode();
    } catch (const std::exception &err) {
        throw cor::Exception("Label::remove() -- %s", err.what());
    }
}


nabu::AccessPtr Label::createAccess(const cor::BigNumberRange &timeRange, AccessType type) {
    DEBUG_LOCAL("Label(client)::createAccess %s\n", getLiteral().c_str());
    try {
        http::ParameterMap p;
        p.setTimeRange("timerange", timeRange);
        p.setString("type", accessTypeToString(type));

        http::Request rq;
        http::RequestPtr response = rq.post(labelUrl() + "/access", p);
        response->assertNonErrorCode();

        muuid::uuid handle;
        handle.set(response->getJson().asString());

        return nabu::AccessPtr(new Access(shared_from_this(), handle, type, timeRange));
    } catch (const std::exception &err) {
        throw cor::Exception("Label::createAccess() -- %s", err.what());
    }
}


void Label::tick() {
    http::ParameterMap p;
    http::Request rq;
    http::RequestPtr response = rq.put(labelUrl() + "/tick", p);
    response->assertNonErrorCode();
}


cor::BigNumberRange Label::extents(const ColumnName &column, ExtentsType extentsType) {
    DEBUG_LOCAL("Label(client)::Extents%s\n", "");
    if (!isBranch())
        throw cor::Exception("Label::Extents() -- '%s' is a tag, not a branch", getLiteral().c_str());
    try {
        http::ParameterMap p;
        if (extentsType == eWriteable)
            p.setString("type", "write");
        http::Request rq;

        http::RequestPtr response = rq.get(mDatabase.getUrl() +
                                           "/database/" + mDatabase.getInstanceName() +
                                           "/branch/" + getLiteral() +
                                           "/extents/" + column.getLiteral(':'), p);
        response->assertNonErrorCode();

        return Json::timeRangeFromJson(response->getJson());
    } catch (const std::exception &err) {
        throw cor::Exception("Label::Extents() -- %s", err.what());
    }
}


size_t Label::append(const ColumnName &column, const RecordVector &data) {
    DEBUG_LOCAL("Label(client)::Append %s\n", column.getLiteral().c_str());
    if (!isBranch())
        throw cor::Exception("Label::Append() -- '%s' is a tag, not a branch", getLiteral().c_str());
    try {
        http::Request rq;

        // ---- turn data into body
        http::BinaryPtr body(new http::Binary);
        // 4 bytes for size
        // 20 bytes for record header, per record
        // data itself
        body->resize(4 + (20 * data.size()) + data.totalSize());
        unsigned char *d = body->data();

        cor::pack32(&d, data.size());
        for (size_t i = 0; i < data.size(); i++) {
            cor::pack64(&d, data[i].getTime().integerPart());
            cor::pack64(&d, data[i].getTime().fractionalPart());
            cor::pack32(&d, data[i].mData->size());
            std::vector<unsigned char> &v = *(data[i].mData);
            for (size_t j = 0; j < v.size(); j++, d++)
                *d = v[j];
        }

        http::ParameterMap p;
        rq.setBinary(body);
        http::RequestPtr response = rq.post(mDatabase.getUrl() +
                                            "/database/" + mDatabase.getInstanceName() +
                                            "/branch/" + getLiteral() +
                                            "/append/" + column.getLiteral(':'), p);
        response->assertNonErrorCode();

        return response->getJson().asUInt();
    } catch (const std::exception &err) {
        throw cor::Exception("Label::Append() -- %s", err.what());
    }
}


void Label::moveHead(const Version &newHeadVersion) {
    DEBUG_LOCAL("Label(client)::MoveHead%s\n", "");
    if (!isBranch())
        throw cor::Exception("Label::MoveHead() -- '%s' is a tag, not a branch", getLiteral().c_str());
    try {
        http::ParameterMap p;
        http::Request rq;
        p.setString("version", newHeadVersion.getLiteral());

        http::RequestPtr response = rq.post(mDatabase.getUrl() +
                                            "/database/" + mDatabase.getInstanceName() +
                                            "/branch/" + getLiteral() +
                                            "/move_head", p);
        response->assertNonErrorCode();
        mVersion = newHeadVersion;
    } catch (const std::exception &err) {
        throw cor::Exception("Label::MoveHead() -- %s", err.what());
    }
}


void Label::deleteColumn(const ColumnName &column) {
    DEBUG_LOCAL("Label(client)::DeleteColumn %s\n", column.getLiteral().c_str());
    if (!isBranch())
        throw cor::Exception("Label::DeleteColumn() -- '%s' is a tag, not a branch", getLiteral().c_str());
    try {
        http::Request rq;

        http::ParameterMap p;
        http::RequestPtr response = rq.Delete(labelUrl() + "/column/" + column.getLiteral(':'), p);
        response->assertNonErrorCode();
    } catch (const std::exception &err) {
        throw cor::Exception("Label::DeleteColumn() -- %s", err.what());
    }
}


void Label::persist() {
    DEBUG_LOCAL("Label(client)::Persist%s\n", "");
    try {
        http::ParameterMap p;
        http::Request rq;

        http::RequestPtr response = rq.post(mDatabase.getUrl() +
                                            "/database/" + mDatabase.getInstanceName() +
                                            "/" + urlSegment() + "/" + getLiteral() +
                                            "/persist", p);
        response->assertNonErrorCode();
    } catch (const std::exception &err) {
        throw cor::Exception("Label::Persist() -- %s", err.what());
    }
}


void Label::getColumns(ColumnMap &columns) {
    DEBUG_LOCAL("Label(client)::getColumns() %s=%s\n", urlSegment().c_str(), getLiteral().c_str());
    try {
        http::ParameterMap p;
        http::Request rq;

        http::RequestPtr response = rq.get(mDatabase.getUrl() +
                                           "/database/" + mDatabase.getInstanceName() +
                                           "/" + urlSegment() + "/" + getLiteral() +
                                           "/columns", p);
        response->assertNonErrorCode();

        columnMapFromJson(*(response->getJsonPtr()), columns);
    } catch (const std::exception &err) {
        throw cor::Exception("Label::getColumns() -- %s", err.what());
    }
}


MetaDataTable Label::getHead() {
    DEBUG_LOCAL("Label(client)::GetHead() %s=%s\n", urlSegment().c_str(), getLiteral().c_str());
    try {
        http::ParameterMap p;
        http::Request rq;

        http::RequestPtr response = rq.get(mDatabase.getUrl() +
                                           "/database/" + mDatabase.getInstanceName() +
                                           "/" + urlSegment() + "/" + getLiteral() +
                                           "/head", p);
        response->assertNonErrorCode();

        MetaDataTable r(new MetaDataTableImp);
        r->fromJson(*(response->getJsonPtr()));
        return r;
    } catch (const std::exception &err) {
        throw cor::Exception("Label::GetHead() -- %s", err.what());
    }
}


size_t Label::totalSize() {
    DEBUG_LOCAL("Label(client)::TotalSize%s\n", "");
    try {
        http::Request rq;

        http::ParameterMap p;
        http::RequestPtr response = rq.get(mDatabase.getUrl() +
                                           "/database/" + mDatabase.getInstanceName() +
                                           "/" + urlSegment() + "/" + getLiteral() +
                                           "/size", p);
        response->assertNonErrorCode();

        return response->getJson().asUInt();
    } catch (const std::exception &err) {
        throw cor::Exception("Label::TotalSize() -- %s", err.what());
    }
}

} // end namespace
}
