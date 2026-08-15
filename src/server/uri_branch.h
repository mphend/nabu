//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//
#ifndef GICM_NABU_SERVER_URI_BRANCH_H
#define GICM_NABU_SERVER_URI_BRANCH_H


#include <mfcgi/handler.h>
#include <nabu/database.h>

#include "database_handler.h"
#include "database_map.h"

namespace nabu {


class BranchExtents : public fcgi::DatabaseHandler
{
public:
    BranchExtents(nabu::DatabaseMap& databases) :
        fcgi::DatabaseHandler(databases, "BranchExtents") {}

    void Process(fcgi::Request& request,
                 const fcgi::KeyedFieldMap& keyedFields,
                 const fcgi::ParameterMap& parameters);
};


class BranchAppend : public fcgi::DatabaseHandler
{
public:
    BranchAppend(nabu::DatabaseMap& databases) :
        fcgi::DatabaseHandler(databases, "BranchAppend") {}

    void Process(fcgi::Request& request,
                 const fcgi::KeyedFieldMap& keyedFields,
                 const fcgi::ParameterMap& parameters);
};


class BranchMoveHead : public fcgi::DatabaseHandler
{
public:
    BranchMoveHead(nabu::DatabaseMap& databases) :
        fcgi::DatabaseHandler(databases, "BranchMoveHead") {}

    void Process(fcgi::Request& request,
                 const fcgi::KeyedFieldMap& keyedFields,
                 const fcgi::ParameterMap& parameters);
};


class BranchPersist : public fcgi::DatabaseHandler
{
public:
    BranchPersist(nabu::DatabaseMap& databases) :
        fcgi::DatabaseHandler(databases, "BranchPersist") {}

    void Process(fcgi::Request& request,
                 const fcgi::KeyedFieldMap& keyedFields,
                 const fcgi::ParameterMap& parameters);
};


class BranchGetColumns : public fcgi::DatabaseHandler {
public:
    BranchGetColumns(nabu::DatabaseMap& databases) :
        fcgi::DatabaseHandler(databases, "BranchGetColumns") {}

    void Process(fcgi::Request& request,
                 const fcgi::KeyedFieldMap& keyedFields,
                 const fcgi::ParameterMap& parameters);
};


class BranchDeleteColumn : public fcgi::DatabaseHandler
{
public:
    BranchDeleteColumn(nabu::DatabaseMap& databases) :
        fcgi::DatabaseHandler(databases, "BranchDeleteColumn") {}

    void Process(fcgi::Request& request,
                 const fcgi::KeyedFieldMap& keyedFields,
                 const fcgi::ParameterMap& parameters);
};

class BranchTotalSize : public fcgi::DatabaseHandler
{
public:
    BranchTotalSize(nabu::DatabaseMap& databases) :
        fcgi::DatabaseHandler(databases, "BranchTotalSize") {}

    void Process(fcgi::Request& request,
                 const fcgi::KeyedFieldMap& keyedFields,
                 const fcgi::ParameterMap& parameters);
};

}

#endif
