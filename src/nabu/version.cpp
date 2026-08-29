//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//

#include <stdio.h>
#include <string.h>
#include <sstream>

#include <openssl/evp.h>

#include <mcor/binary.h>
#include <mcor/mexception.h>
#include <mcor/muuid.h>

#include "version.h"

namespace nabu {


Version::~Version() {
}


uint64_t Version::toNumber() const {
    // XXX uuid's are 128 bits (16 bytes), not 64
    uint64_t r = cor::unpack64(mUuid.data().data());
    return r;
}


void Version::asNumber(uint64_t n) {
    uuid_t raw;
    memset(raw, 0, 16);
    // XXX 128 bits
    cor::pack64(raw, n);

    mUuid.set(raw);
}


void Version::toJson(Json::Value &v) const {
    v = mUuid.string();
}


void Version::fromJson(const Json::Value &v) {
    mUuid.set(v.asString());
}


void Version::MD5_Update(EVP_MD_CTX* ctx) const {
    EVP_DigestUpdate(ctx, mUuid.data().data(), mUuid.data().size());
}


Version Version::nextNumber() const {
    Version v = *this;
    v.asNumber(v.toNumber() + 1);
    return v;
}


Version Version::newVersion() const {
    Version v = *this;
    v.mUuid = muuid::uuid::random();
    return v;
}


std::string Version::getLiteral() const {
    std::ostringstream oss;
    oss << mUuid.string();
    return oss.str();
}


void Version::parse(const std::string &s) {
    mUuid.set(s);
}


void Version::fromHash(const unsigned char (*hash)[EVP_MAX_MD_SIZE]) {
    mUuid.set(*hash);
}


bool Version::gt(const Version &other) const {
    return mUuid > other.mUuid;
}


bool Version::ge(const Version &other) const {
    return mUuid >= other.mUuid;
}


bool Version::lt(const Version &other) const {
    return mUuid < other.mUuid;
}


bool Version::le(const Version &other) const {
    return mUuid <= other.mUuid;
}


bool Version::eq(const Version &other) const {
    return mUuid == other.mUuid;
    return false;
}


bool Version::ne(const Version &other) const {
    return !eq(other);
}


bool operator>(const Version &v1, const Version &v2) { return v1.gt(v2); }
bool operator>=(const Version &v1, const Version &v2) { return v1.ge(v2); }
bool operator<(const Version &v1, const Version &v2) { return v1.lt(v2); }
bool operator<=(const Version &v1, const Version &v2) { return v1.le(v2); }
bool operator==(const Version &v1, const Version &v2) { return v1.eq(v2); }
bool operator!=(const Version &v1, const Version &v2) { return v1.ne(v2); }

std::ostream &operator<<(std::ostream &os, const Version &v) { return os << v.getLiteral(); }

} //  end namespace
