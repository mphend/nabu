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
#include <mcor/strutil.h>

#include <nabu/branch_imp.h>
#include <nabu/database.h>


#include "branch.h"
#include "iop.h"
#include "tag.h"

#define DEBUG 0
#define DEBUG_LOCAL(fmt, ...) \
            do { if (DEBUG) fprintf(stderr, fmt, __VA_ARGS__); } while (0)

namespace nabu {
namespace client {
Branch::Branch(nabu::Database& database,
       const std::string& branchName) :
       nabu::Branch(database, branchName)
{
}

Branch::~Branch()
{
}

cor::TimeRange
Branch::Extents(const MetaKey& column, ExtentsType extentsType)
{
    DEBUG_LOCAL("Branch(client)::Extents%s\n", "");
    try {
        http::ParameterMap p;
        if (extentsType == eWriteable)
            p.SetString("type", "write");
        http::Request rq;

        http::RequestPtr response = rq.Get(mDatabase.GetUrl() +
                "/database/" + mDatabase.GetInstanceName() +
                "/branch/" + GetLiteral() +
                "/extents/" + column.GetLiteral(':'), p);
        response->AssertNonErrorCode();

        return Json::TimeRangeFromJson(response->GetJson());
    }
    catch (const std::exception& err)
    {
        throw cor::Exception("Branch::Extents() -- %s", err.what());
    }
}

size_t
Branch::Append(const MetaKey& column, const RecordVector& data)
{
    DEBUG_LOCAL("Branch(client)::Append %s\n", column.GetLiteral().c_str());
    try {
        http::Request rq;

        // ---- turn data into body
        http::BinaryPtr body(new http::Binary);
        // 4 bytes for size
        // 20 bytes for record header, per record
        // data itself
        body->resize(4 + (20 * data.size()) + data.TotalSize());
        unsigned char* d = body->data();

        cor::Pack32(&d, data.size());
        for (size_t i = 0; i < data.size(); i++)
        {
            cor::Pack64(&d, data[i].GetTime().SecondPortion());
            cor::Pack64(&d, data[i].GetTime().AttoSecondPortion());
            cor::Pack32(&d, data[i].mData->size());
            std::vector<unsigned char>& v = *(data[i].mData);
            for (size_t j = 0; j < v.size(); j++, d++)
                *d = v[j];
        }

        http::ParameterMap p;
        rq.SetBinary(body);
        http::RequestPtr response = rq.Post(mDatabase.GetUrl() +
                                              "/database/" + mDatabase.GetInstanceName() +
                                              "/branch/" + GetLiteral() +
                                              "/append/" + column.GetLiteral(':'), p);
        response->AssertNonErrorCode();

        return response->GetJson().asUInt();
    }
    catch (const std::exception& err)
    {
        throw cor::Exception("Branch::Append() -- %s", err.what());
    }
}

void
Branch::MoveHead(const Version& newHeadVersion)
{
    DEBUG_LOCAL("Branch(client)::MoveHead%s\n", "");
    try {
        http::ParameterMap p;
        http::Request rq;
        p.SetString("version", newHeadVersion.GetLiteral());

        http::RequestPtr response = rq.Post(mDatabase.GetUrl() +
                                           "/database/" + mDatabase.GetInstanceName() +
                                           "/branch/" + GetLiteral() +
                                           "/move_head", p);
        response->AssertNonErrorCode();
    }
    catch (const std::exception& err)
    {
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
        rq.SetJson(columnTableV);

        http::RequestPtr response = rq.Post(mDatabase.GetUrl() +
                                           "/database/" + mDatabase.GetInstanceName() +
                                           "/branch/" + GetLiteral() +
                                           "/columns", p);
        response->AssertNonErrorCode();
    }
    catch (const std::exception& err)
    {
        throw cor::Exception("Branch::MoveHead() -- %s", err.what());
    }
}

void
Branch::Persist()
{
    DEBUG_LOCAL("Branch(client)::Persist%s\n", "");
    try {
        http::ParameterMap p;
        http::Request rq;

        http::RequestPtr response = rq.Post(mDatabase.GetUrl() +
                                           "/database/" + mDatabase.GetInstanceName() +
                                           "/branch/" + GetLiteral() +
                                           "/persist", p);
        response->AssertNonErrorCode();
    }
    catch (const std::exception& err)
    {
        throw cor::Exception("Branch::Persist() -- %s", err.what());
    }
}

void Branch::getColumns(std::set<MetaKey> &columns) const {
    DEBUG_LOCAL("Branch(client)::getColumns%s\n", "");
    try {
        http::Request rq;

        http::ParameterMap p;
        http::RequestPtr response = rq.Get(mDatabase.GetUrl() +
                                              "/database/" + mDatabase.GetInstanceName() +
                                              "/branch/" + GetLiteral() +
                                              "/columns", p);
        response->AssertNonErrorCode();

        columns.clear();
        http::JsonPtr columnSetV = response->GetJsonPtr();
        for (auto it = columnSetV->begin(); it != columnSetV->end(); it++) {
            columns.insert(it.key().asString());
        }

    }
    catch (const std::exception& err)
    {
        throw cor::Exception("Branch::getColumns() -- %s", err.what());
    }
}

void
Branch::DeleteColumn(const MetaKey& column)
{
    DEBUG_LOCAL("Branch(client)::DeleteColumn %s\n", column.GetLiteral().c_str());
    try {
        http::Request rq;

        http::ParameterMap p;
        http::RequestPtr response = rq.Delete(mDatabase.GetUrl() +
                                              "/database/" + mDatabase.GetInstanceName() +
                                              "/branch/" + GetLiteral() +
                                              "/column/" + column.GetLiteral(':'), p);
        response->AssertNonErrorCode();
    }
    catch (const std::exception& err)
    {
        throw cor::Exception("Branch::DeleteColumn() -- %s", err.what());
    }
}

size_t
Branch::TotalSize()
{
    DEBUG_LOCAL("Branch(client)::TotalSize%s\n", "");
    try {
        http::Request rq;

        http::ParameterMap p;
        http::RequestPtr response = rq.Get(mDatabase.GetUrl() +
                                           "/database/" + mDatabase.GetInstanceName() +
                                           "/branch/" + GetLiteral() +
                                           "/size", p);
        response->AssertNonErrorCode();

        return response->GetJson().asUInt();
    }
    catch (const std::exception& err)
    {
        throw cor::Exception("Branch::TotalSize() -- %s", err.what());
    }
}


} // end namespace
}
