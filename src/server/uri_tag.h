//
//  uri_tag.h
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT

#pragma once


#include <mfcgi/handler.h>

#include "database_handler.h"
#include "database_map.h"

namespace nabu {


class TagGetHead : public fcgi::DatabaseHandler
{
public:
    TagGetHead(nabu::DatabaseMap& databases) :
        fcgi::DatabaseHandler(databases, "TagGetHead") {}

    void process(fcgi::Request& request,
                 const fcgi::KeyedFieldMap& keyedFields,
                 const fcgi::ParameterMap& parameters);
};


class TagPersist : public fcgi::DatabaseHandler
{
public:
    TagPersist(nabu::DatabaseMap& databases) :
        fcgi::DatabaseHandler(databases, "TagPersist") {}

    void process(fcgi::Request& request,
                 const fcgi::KeyedFieldMap& keyedFields,
                 const fcgi::ParameterMap& parameters);
};


}
