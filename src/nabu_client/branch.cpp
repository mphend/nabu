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

#include <nabu/branch_imp.h>
#include <nabu/database.h>

#include "branch.h"
#include "iop.h"

#define DEBUG 0
#define DEBUG_LOCAL(fmt, ...) \
            do { if (DEBUG) fprintf(stderr, fmt, __VA_ARGS__); } while (0)

namespace nabu {
namespace client {
Branch::Branch(nabu::Database &database,
               const std::string &branchName) : nabu::Branch(database, branchName) {
}


Branch::~Branch() {
}


cor::BigNumberRange Branch::extents(const ColumnName &column, ExtentsType extentsType) {
    DEBUG_LOCAL("Branch(client)::Extents%s\n", "");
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
        throw cor::Exception("Branch::Extents() -- %s", err.what());
    }
}


size_t Branch::append(const ColumnName &column, const RecordVector &data) {
    DEBUG_LOCAL("Branch(client)::Append %s\n", column.getLiteral().c_str());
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
        throw cor::Exception("Branch::Append() -- %s", err.what());
    }
}


void Branch::moveHead(const Version &newHeadVersion) {
    DEBUG_LOCAL("Branch(client)::MoveHead%s\n", "");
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
        throw cor::Exception("Branch::MoveHead() -- %s", err.what());
    }
}


void Branch::setColumns(const ColumnTable &columns) {
    DEBUG_LOCAL("Branch(client)::setColumns%s\n", "");
    try {
        http::ParameterMap p;
        http::Request rq;

        Json::Value columnTableV;
        columns.toJson(columnTableV);
        rq.setJson(columnTableV);

        http::RequestPtr response = rq.post(mDatabase.getUrl() +
                                            "/database/" + mDatabase.getInstanceName() +
                                            "/branch/" + getLiteral() +
                                            "/columns", p);
        response->assertNonErrorCode();
    } catch (const std::exception &err) {
        throw cor::Exception("Branch::MoveHead() -- %s", err.what());
    }
}


void Branch::persist() {
    DEBUG_LOCAL("Branch(client)::Persist%s\n", "");
    try {
        http::ParameterMap p;
        http::Request rq;

        http::RequestPtr response = rq.post(mDatabase.getUrl() +
                                            "/database/" + mDatabase.getInstanceName() +
                                            "/branch/" + getLiteral() +
                                            "/persist", p);
        response->assertNonErrorCode();
    } catch (const std::exception &err) {
        throw cor::Exception("Branch::Persist() -- %s", err.what());
    }
}


void Branch::getColumns(std::set<ColumnName> &columns) const {
    DEBUG_LOCAL("Branch(client)::getColumns%s\n", "");
    try {
        http::Request rq;

        http::ParameterMap p;
        http::RequestPtr response = rq.get(mDatabase.getUrl() +
                                           "/database/" + mDatabase.getInstanceName() +
                                           "/branch/" + getLiteral() +
                                           "/columns", p);
        response->assertNonErrorCode();

        columns.clear();
        http::JsonPtr columnSetV = response->getJsonPtr();
        for (auto it = columnSetV->begin(); it != columnSetV->end(); it++) {
            columns.insert(it.key().asString());
        }
    } catch (const std::exception &err) {
        throw cor::Exception("Branch::getColumns() -- %s", err.what());
    }
}


void Branch::deleteColumn(const ColumnName &column) {
    DEBUG_LOCAL("Branch(client)::DeleteColumn %s\n", column.getLiteral().c_str());
    try {
        http::Request rq;

        http::ParameterMap p;
        http::RequestPtr response = rq.Delete(mDatabase.getUrl() +
                                              "/database/" + mDatabase.getInstanceName() +
                                              "/branch/" + getLiteral() +
                                              "/column/" + column.getLiteral(':'), p);
        response->assertNonErrorCode();
    } catch (const std::exception &err) {
        throw cor::Exception("Branch::DeleteColumn() -- %s", err.what());
    }
}


size_t Branch::totalSize() {
    DEBUG_LOCAL("Branch(client)::TotalSize%s\n", "");
    try {
        http::Request rq;

        http::ParameterMap p;
        http::RequestPtr response = rq.get(mDatabase.getUrl() +
                                           "/database/" + mDatabase.getInstanceName() +
                                           "/branch/" + getLiteral() +
                                           "/size", p);
        response->assertNonErrorCode();

        return response->getJson().asUInt();
    } catch (const std::exception &err) {
        throw cor::Exception("Branch::TotalSize() -- %s", err.what());
    }
}

} // end namespace
}
