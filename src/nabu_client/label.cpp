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

#include "label.h"
#include "iop.h"

#define DEBUG 0
#define DEBUG_LOCAL(fmt, ...) \
            do { if (DEBUG) fprintf(stderr, fmt, __VA_ARGS__); } while (0)

namespace nabu {
namespace client {

Label::Label(nabu::Database &database,
             const std::string &labelName,
             LabelType type,
             const Version &version) : nabu::Label(database, labelName, type, version) {
}


Label::~Label() {
}


std::string Label::urlSegment() const {
    return isBranch() ? "branch" : "tag";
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
    } catch (const std::exception &err) {
        throw cor::Exception("Label::MoveHead() -- %s", err.what());
    }
}


// 'timeout' is accepted only to satisfy Label's interface -- not yet
// forwarded over the wire (see nabu_client::Database::deleteTag())
void Label::deleteColumn(const ColumnName &column, int /*timeout*/) {
    DEBUG_LOCAL("Label(client)::DeleteColumn %s\n", column.getLiteral().c_str());
    if (!isBranch())
        throw cor::Exception("Label::DeleteColumn() -- '%s' is a tag, not a branch", getLiteral().c_str());
    try {
        http::Request rq;

        http::ParameterMap p;
        http::RequestPtr response = rq.Delete(mDatabase.getUrl() +
                                              "/database/" + mDatabase.getInstanceName() +
                                              "/branch/" + getLiteral() +
                                              "/column/" + column.getLiteral(':'), p);
        response->assertNonErrorCode();
    } catch (const std::exception &err) {
        throw cor::Exception("Label::DeleteColumn() -- %s", err.what());
    }
}


void Label::setColumns(const ColumnTable &columns) {
    DEBUG_LOCAL("Label(client)::setColumns%s\n", "");
    try {
        http::ParameterMap p;
        http::Request rq;

        Json::Value columnTableV;
        columns.toJson(columnTableV);
        rq.setJson(columnTableV);

        http::RequestPtr response = rq.post(mDatabase.getUrl() +
                                            "/database/" + mDatabase.getInstanceName() +
                                            "/" + urlSegment() + "/" + getLiteral() +
                                            "/columns", p);
        response->assertNonErrorCode();
    } catch (const std::exception &err) {
        throw cor::Exception("Label::setColumns() -- %s", err.what());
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


void Label::getColumns(ColumnTable &columns) {
    DEBUG_LOCAL("Label(client)::getColumns() %s=%s\n", urlSegment().c_str(), getLiteral().c_str());
    try {
        http::ParameterMap p;
        http::Request rq;

        http::RequestPtr response = rq.get(mDatabase.getUrl() +
                                           "/database/" + mDatabase.getInstanceName() +
                                           "/" + urlSegment() + "/" + getLiteral() +
                                           "/columns", p);
        response->assertNonErrorCode();

        columns.fromJson(*(response->getJsonPtr()));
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
