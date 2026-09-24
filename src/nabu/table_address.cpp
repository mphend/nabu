//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//

#include <xxhash.h>

#include "exception.h"
#include "table_address.h"

namespace nabu {


TableAddress::TableAddress() : mHash(0) {
}


TableAddress::TableAddress(const MetaKey &column, const ChunkRow &path, const Version &version) : mColumn(column),
    mTimePath(path),
    mVersion(version),
    mHash(0) {
}


TableAddress::TableAddress(const TableAddress &other) : mColumn(other.mColumn),
                                                        mTimePath(other.mTimePath),
                                                        mVersion(other.mVersion),
                                                        mHash(other.mHash) {
}


TableAddress::~TableAddress() {
}


std::string TableAddress::getLiteral() const {
    return mColumn.getLiteral() + ":" + mTimePath.getLiteral() + ", ver " + mVersion.getLiteral();
}


bool TableAddress::isRoot() const {
    if (mTimePath.valid())
        return false;

    if (mColumn.isUnknown() || (mColumn.isAddress() && mColumn.empty()))
        return true;

    return false;
}


void TableAddress::toJson(Json::Value &v) const {
    v["column"] = mColumn.getLiteral();
    mTimePath.toJson(v["timepath"]);
    mVersion.toJson(v["version"]);
}


void TableAddress::fromJson(const Json::Value &v) {
    mColumn.parse(v["column"].asString(), '/');
    mTimePath.fromJson(v["timepath"]);
    mVersion.fromJson(v["version"]);
    rehash();
}


uint64_t TableAddress::getHash() const {
    if (mHash != 0)
        return mHash;

    std::string s = mColumn.getLiteral() + mTimePath.getLiteral() + mVersion.getLiteral();
    XXH64_hash_t h = XXH64(s.data(), s.length(), 0);
    mHash = h;
    return mHash;
}


void TableAddress::setColumn(const MetaKey &m) {
    mColumn = m;
    rehash();
}


void TableAddress::setTimePath(const ChunkRow &tp) {
    mTimePath = tp;
    rehash();
}


void TableAddress::setVersion(const Version &v) {
    mVersion = v;
    rehash();
}


void TableAddress::newVersion() {
    mVersion = mVersion.newVersion();
    rehash();
}


void TableAddress::rehash() const {
    mHash = 0;
}


#define USE_HASH

#ifdef USE_HASH
bool operator >(const TableAddress &t1, const TableAddress &t2) {
    return t1.getHash() > t2.getHash();
}


bool operator >=(const TableAddress &t1, const TableAddress &t2) {
    return t1.getHash() >= t2.getHash();
}


bool operator <(const TableAddress &t1, const TableAddress &t2) {
    return t1.getHash() < t2.getHash();
}


bool operator <=(const TableAddress &t1, const TableAddress &t2) {
    return t1.getHash() <= t2.getHash();
}


bool operator ==(const TableAddress &t1, const TableAddress &t2) {
    return t1.getHash() == t2.getHash();
}
#else

bool operator >(const TableAddress &t1, const TableAddress &t2) {
    if (t1.mColumn == t2.mColumn) {
        if (t1.mTimePath == t2.mTimePath) {
            return false; // equal
        }

        return t1.mTimePath > t2.mTimePath;
    }

    return t1.mColumn > t2.mColumn;
}

bool operator >=(const TableAddress &t1, const TableAddress &t2) {
    if (t1.mColumn == t2.mColumn) {
        return t1.mTimePath >= t2.mTimePath;
    }

    return t1.mColumn >= t2.mColumn;
}

bool operator <(const TableAddress &t1, const TableAddress &t2) {
    if (t1.mColumn == t2.mColumn) {
        if (t1.mTimePath == t2.mTimePath) {
            return false; // equal
        }

        return t1.mTimePath < t2.mTimePath;
    }

    return t1.mColumn < t2.mColumn;
}

bool operator <=(const TableAddress &t1, const TableAddress &t2) {
    if (t1.mColumn == t2.mColumn) {
        return t1.mTimePath <= t2.mTimePath;
    }

    return t1.mColumn <= t2.mColumn;
}

bool operator ==(const TableAddress &t1, const TableAddress &t2) {
    return (t1.mColumn == t2.mColumn) && (t1.mTimePath == t2.mTimePath);
}
#endif
bool operator !=(const TableAddress &t1, const TableAddress &t2) {
    return !(t1 == t2);
}


std::ostream &operator<<(std::ostream &os, const TableAddress &g) {
    return os << g.getLiteral();
}

}
