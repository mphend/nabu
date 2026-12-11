//
//  column.h
//
//
//
#pragma once

#include <map>

#include <json/json.h>

#include "address_resolver.h"
#include "column_name.h"

namespace nabu {

/* ColumnMap : a label's columns, each by name with the AddressResolver
 * fixed at its creation.
 *
 * Not a store of its own: a label's columns are recorded only in its
 * head's column directory, and a ColumnMap is a snapshot of that
 * directory (see LabelState::getColumns()). columnMapToJson() and
 * columnMapFromJson() are the remote API's wire format for it (see the
 * server's BranchgetColumns and nabu_client::Label::getColumns()).
 */
typedef std::map<ColumnName, AddressResolver> ColumnMap;

void columnMapToJson(const ColumnMap& columns, Json::Value& root);
void columnMapFromJson(const Json::Value& root, ColumnMap& columns);

}
