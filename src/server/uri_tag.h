//
//  uri_tag.h
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT

#ifndef GICM_NABU_SERVER_URI_TAG_H
#define GICM_NABU_SERVER_URI_TAG_H


#include <mfcgi/handler.h>

#include "database_handler.h"
#include "database_map.h"

namespace nabu {


class TagGetHead : public fcgi::DatabaseHandler
{
public:
    TagGetHead(nabu::DatabaseMap& databases) :
        fcgi::DatabaseHandler(databases, "TagGetHead") {}

    void Process(fcgi::Request& request,
                 const fcgi::KeyedFieldMap& keyedFields,
                 const fcgi::ParameterMap& parameters);
};


class TagPersist : public fcgi::DatabaseHandler
{
public:
    TagPersist(nabu::DatabaseMap& databases) :
        fcgi::DatabaseHandler(databases, "TagPersist") {}

    void Process(fcgi::Request& request,
                 const fcgi::KeyedFieldMap& keyedFields,
                 const fcgi::ParameterMap& parameters);
};


}

#endif
