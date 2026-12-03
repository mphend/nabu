//
//  column.cpp
//
//
//

#include "address_resolver.h"
#include "label_imp.h"
#include "column.h"

#include "database_imp.h"

#define DEBUG 0
#define DEBUG_LOCAL(fmt, ...) \
do { if (DEBUG) fprintf(stderr, fmt, __VA_ARGS__); } while (0)

namespace nabu {
Column::Column(const ColumnName &name, const AddressResolver &addressResolver, LabelImp *label) :
    mName(name),
    mAddressResolver(std::make_shared<AddressResolver>(addressResolver)),
    mLabelImp(label) {
}


Column::~Column() {
    DEBUG_LOCAL("Column::~Column() %s\n", mName.getLiteral().c_str());
    if (mDelete && (mLabelImp != nullptr)) {
        mLabelImp->deleteColumnImp(*this);
    }
}


void Column::deleteOnDestruction() {
    DEBUG_LOCAL("Column::deleteOnDestruction() %s\n", mName.getLiteral().c_str());
    mDelete = true;
}


ColumnTable::ColumnTable(LabelImp *label) : mLabelImp(label) {
}


ColumnTable::~ColumnTable() {
}


void ColumnTable::fromJson(const Json::Value &root) {
    DEBUG_LOCAL("ColumnTable::fromJson()%s\n", "");

    clear();
    Json::Value::const_iterator it = root.begin();
    for (; it != root.end(); ++it) {
        ColumnName key = it.key().asString();
        AddressResolver addressResolver;
        addressResolver.fromJson((*it)["periods"]);
        ColumnPtr column(new Column(key, addressResolver, mLabelImp));
        insert(std::make_pair(key, column));
    }
}


void ColumnTable::toJson(Json::Value &root) const {
    DEBUG_LOCAL("ColumnTable::fromJson()%s\n", "");

    Json::Value r;
    for (auto it = begin(); it != end(); ++it) {
        Json::Value entry;
        it->second->getAddressResolver().toJson(entry["periods"]);
        r[it->first.getLiteral()] = entry;
    }
    root = r;
}


std::string ColumnTable::print() const {
    std::string r;
    for (auto it = begin(); it != end(); ++it) {
        r += it->first.getLiteral() + "\n";
    }
    return r;
}
}
