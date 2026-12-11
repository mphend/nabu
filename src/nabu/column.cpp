//
//  column.cpp
//
//
//

#include "column.h"

namespace nabu {

// {"<column name>": {"periods": <AddressResolver JSON>}, ...} -- the
// format the remote API has always used for a label's columns
void columnMapToJson(const ColumnMap &columns, Json::Value &root) {
    Json::Value r(Json::objectValue);
    for (const auto &entry : columns) {
        Json::Value column;
        entry.second.toJson(column["periods"]);
        r[entry.first.getLiteral()] = column;
    }
    root = r;
}


void columnMapFromJson(const Json::Value &root, ColumnMap &columns) {
    columns.clear();
    for (Json::Value::const_iterator it = root.begin(); it != root.end(); ++it) {
        AddressResolver resolver;
        resolver.fromJson((*it)["periods"]);
        columns[ColumnName(it.key().asString())] = resolver;
    }
}

}
