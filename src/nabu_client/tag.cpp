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


Tag::Tag(nabu::Database &database,
         const std::string &tagName,
         const Version &tagVersion) : nabu::Tag(database, tagName, tagVersion),
                                      mDatabase(database) {
}


Tag::~Tag() {
}


MetaDataTable Tag::getHead() {
    DEBUG_LOCAL("Tag(client)::GetHead() tag=%s\n", getLiteral().c_str());
    try {
        http::ParameterMap p;
        http::Request rq;

        http::RequestPtr response = rq.get(mDatabase.getUrl() +
                                           "/database/" + mDatabase.getInstanceName() +
                                           "/tag/" + mTagName +
                                           "/head", p);
        response->assertNonErrorCode();

        MetaDataTable r(new MetaDataTableImp);
        r->fromJson(*(response->getJsonPtr()));
        return r;
    } catch (const std::exception &err) {
        throw cor::Exception("Tag::GetHead() -- %s", err.what());
        throw err;
    }
}


void Tag::getColumns(ColumnTable &columns) {
    DEBUG_LOCAL("Tag(client)::getColumns() tag=%s\n", getLiteral().c_str());
    try {
        http::ParameterMap p;
        http::Request rq;

        http::RequestPtr response = rq.get(mDatabase.getUrl() +
                                           "/database/" + mDatabase.getInstanceName() +
                                           "/tag/" + mTagName +
                                           "/columns", p);
        response->assertNonErrorCode();

        columns.fromJson(*(response->getJsonPtr()));
    } catch (const std::exception &err) {
        throw cor::Exception("Tag::getColumns() -- %s", err.what());
        throw err;
    }
}


void Tag::persist() {
    DEBUG_LOCAL("Tag(client)::Persist tag=%s\n", getLiteral().c_str());
    try {
        http::ParameterMap p;
        http::Request rq;

        http::RequestPtr response = rq.post(mDatabase.getUrl() +
                                            "/database/" + mDatabase.getInstanceName() +
                                            "/tag/" + mTagName +
                                            "/persist", p);
        response->assertNonErrorCode();
    } catch (const std::exception &err) {
        throw cor::Exception("Tag::Persist() -- %s", err.what());
        throw err;
    }
}


}
}
