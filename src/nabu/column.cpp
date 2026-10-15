//
//  column.cpp
//
//
//

#include "address_resolver.h"
#include "branch_imp.h"
#include "column.h"

#include "database_imp.h"
#include "mcor/json_safe_file.h"
#include "mcor/mfile.h"

#define DEBUG 0
#define DEBUG_LOCAL(fmt, ...) \
do { if (DEBUG) fprintf(stderr, fmt, __VA_ARGS__); } while (0)

namespace nabu {
cor::HashValue ColumnId::hash() const {
    cor::Hash hasher;
    hasher.add(mId.string());
    return hasher.get();
}


Column::Column(const ColumnId &id, const AddressResolver &addressResolver, BranchImp *branch) :
    mId(id),
    mAddressResolver(std::make_shared<AddressResolver>(addressResolver)),
    mBranchImp(branch) {
}


Column::~Column() {
    DEBUG_LOCAL("Column::~Column() %s\n", mId.string().c_str());
    if (mDelete && (mBranchImp != nullptr)) {
        mBranchImp->deleteColumnImp(*this);
    }
}


void Column::deleteOnDestruction() {
    DEBUG_LOCAL("Column::deleteOnDestruction() %s\n", mId.string().c_str());
    mDelete = true;
}


ColumnTable::ColumnTable(BranchImp *branch) : mBranchImp(branch) {
}


ColumnTable::~ColumnTable() {
}


void ColumnTable::load(const std::string &fileGlob) {
    DEBUG_LOCAL("ColumnTable::load() %s\n", fileGlob.c_str());
    // DEFENSIVE
    if (!empty()) {
        throw FatalException(cor::Url(), "ColumnTable::load() called on non-empty table");
    }

    Json::SafeJsonFile file(fileGlob);
    if (!file.load()) {
        printf("No column file\n"); // expected for brand-new entity
        return;
    }

    // DEFENSIVE
    if (!file.mRoot.isObject()) {
        throw FatalException(cor::Url(), "ColumnTable::load() has non-Object JSON");
    }

    for (auto it = file.mRoot.begin(); it != file.mRoot.end(); ++it) {
        ColumnId value;
        value.set((*it)["id"].asString());
        AddressResolver addressResolver;
        addressResolver.fromJson((*it)["periods"]);
        ColumnPtr newColumn = std::make_shared<Column>(value, addressResolver, mBranchImp);
        ColumnName key = it.key().asString();
        insert(std::make_pair(key, newColumn));
    }
}


void ColumnTable::persist(const std::string &fileGlob) {
    DEBUG_LOCAL("ColumnTable::persist() %s\n", fileGlob.c_str());
    if (empty()) {
        return;
    }

    // Make sure the directory exists
    cor::filesystem::makePath(fileGlob);

    Json::SafeJsonFile file(fileGlob);
    for (auto it = begin(); it != end(); ++it) {
        Json::Value entry;
        entry["id"] = it->second->getId().string();
        it->second->getAddressResolver().toJson(entry["periods"]);
        file.mRoot[it->first.getLiteral()] = entry;
    }
    file.save();
}


void ColumnTable::fromJson(const Json::Value &root) {
    DEBUG_LOCAL("ColumnTable::fromJson()%s\n", "");

    clear();
    Json::Value::const_iterator it = root.begin();
    for (; it != root.end(); ++it) {
        ColumnName key = it.key().asString();
        ColumnId id;
        id.set((*it)["id"].asString());
        AddressResolver addressResolver;
        addressResolver.fromJson((*it)["periods"]);
        ColumnPtr column(new Column(id, addressResolver, mBranchImp));
        insert(std::make_pair(key, column));
    }
}


void ColumnTable::toJson(Json::Value &root) const {
    DEBUG_LOCAL("ColumnTable::fromJson()%s\n", "");

    Json::Value r;
    for (auto it = begin(); it != end(); ++it) {
        Json::Value entry;
        entry["id"] = it->second->getId().string();
        it->second->getAddressResolver().toJson(entry["periods"]);
        r[it->first.getLiteral()] = entry;
    }
    root = r;
}


std::string ColumnTable::print() const {
    std::string r;
    for (auto it = begin(); it != end(); ++it) {
        r += it->first.getLiteral() + " " + it->second->getId().string() + "\n";
    }
    return r;
}
}
