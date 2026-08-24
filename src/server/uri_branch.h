//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//
#pragma once

#include <mfcgi/handler.h>

#include "database_handler.h"
#include "database_map.h"

namespace nabu {


class BranchExtents : public fcgi::DatabaseHandler
{
public:
    BranchExtents(nabu::DatabaseMap& databases) :
        fcgi::DatabaseHandler(databases, "BranchExtents") {}

    void process(fcgi::Request& request,
                 const fcgi::KeyedFieldMap& keyedFields,
                 const fcgi::ParameterMap& parameters);
};


class BranchAppend : public fcgi::DatabaseHandler
{
public:
    BranchAppend(nabu::DatabaseMap& databases) :
        fcgi::DatabaseHandler(databases, "BranchAppend") {}

    void process(fcgi::Request& request,
                 const fcgi::KeyedFieldMap& keyedFields,
                 const fcgi::ParameterMap& parameters);
};


class BranchMoveHead : public fcgi::DatabaseHandler
{
public:
    BranchMoveHead(nabu::DatabaseMap& databases) :
        fcgi::DatabaseHandler(databases, "BranchMoveHead") {}

    void process(fcgi::Request& request,
                 const fcgi::KeyedFieldMap& keyedFields,
                 const fcgi::ParameterMap& parameters);
};


class BranchPersist : public fcgi::DatabaseHandler
{
public:
    BranchPersist(nabu::DatabaseMap& databases) :
        fcgi::DatabaseHandler(databases, "BranchPersist") {}

    void process(fcgi::Request& request,
                 const fcgi::KeyedFieldMap& keyedFields,
                 const fcgi::ParameterMap& parameters);
};


class BranchgetColumns : public fcgi::DatabaseHandler {
public:
    BranchgetColumns(nabu::DatabaseMap& databases) :
        fcgi::DatabaseHandler(databases, "BranchgetColumns") {}

    void process(fcgi::Request& request,
                 const fcgi::KeyedFieldMap& keyedFields,
                 const fcgi::ParameterMap& parameters);
};


class BranchDeleteColumn : public fcgi::DatabaseHandler
{
public:
    BranchDeleteColumn(nabu::DatabaseMap& databases) :
        fcgi::DatabaseHandler(databases, "BranchDeleteColumn") {}

    void process(fcgi::Request& request,
                 const fcgi::KeyedFieldMap& keyedFields,
                 const fcgi::ParameterMap& parameters);
};

class BranchTotalSize : public fcgi::DatabaseHandler
{
public:
    BranchTotalSize(nabu::DatabaseMap& databases) :
        fcgi::DatabaseHandler(databases, "BranchTotalSize") {}

    void process(fcgi::Request& request,
                 const fcgi::KeyedFieldMap& keyedFields,
                 const fcgi::ParameterMap& parameters);
};

}
