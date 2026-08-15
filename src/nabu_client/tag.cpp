//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//

#include <interweb/request.h>
#include <json/reader.h>
#include <json/writer.h>


#include <nabu/tag.h>
#include <nabu/database.h>

#include "tag.h"

#define DEBUG 0
#define DEBUG_LOCAL(fmt, ...) \
            do { if (DEBUG) fprintf(stderr, fmt, __VA_ARGS__); } while (0)

namespace nabu {
namespace client {

Tag::Tag(nabu::Database& database,
         const std::string& tagName,
         const Version& tagVersion) :
         nabu::Tag(database, tagName, tagVersion),
         mDatabase(database)
{
}

Tag::~Tag()
{
}

MetaDataTable
Tag::GetHead()
{
    DEBUG_LOCAL("Tag(client)::GetHead() tag=%s\n", GetLiteral().c_str());
    try {

        http::ParameterMap p;
        http::Request rq;

        http::RequestPtr response = rq.Get(mDatabase.GetUrl() +
                                            "/database/" + mDatabase.GetInstanceName() +
                                            "/tag/" + mTagName +
                                            "/head", p);
        response->AssertNonErrorCode();

        MetaDataTable r(new MetaDataTableImp);
        r->FromJson(*(response->GetJsonPtr()));
        return r;
    }
    catch(const std::exception& err)
    {
        throw cor::Exception("Tag::GetHead() -- %s", err.what());
        throw err;
    }
}

void
Tag::getColumns(ColumnTable& columns)
{
    DEBUG_LOCAL("Tag(client)::getColumns() tag=%s\n", GetLiteral().c_str());
    try {

        http::ParameterMap p;
        http::Request rq;

        http::RequestPtr response = rq.Get(mDatabase.GetUrl() +
                                            "/database/" + mDatabase.GetInstanceName() +
                                            "/tag/" + mTagName +
                                            "/columns", p);
        response->AssertNonErrorCode();

        columns.fromJson(*(response->GetJsonPtr()));
    }
    catch(const std::exception& err)
    {
        throw cor::Exception("Tag::getColumns() -- %s", err.what());
        throw err;
    }
}

void
Tag::Persist()
{
    DEBUG_LOCAL("Tag(client)::Persist tag=%s\n", GetLiteral().c_str());
    try {

        http::ParameterMap p;
        http::Request rq;

        http::RequestPtr response = rq.Post(mDatabase.GetUrl() +
                                            "/database/" + mDatabase.GetInstanceName() +
                                            "/tag/" + mTagName +
                                            "/persist", p);
        response->AssertNonErrorCode();
    }
    catch(const std::exception& err)
    {
        throw cor::Exception("Tag::Persist() -- %s", err.what());
        throw err;
    }
}

}
}
