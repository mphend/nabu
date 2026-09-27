//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//

#pragma once

#include <openssl/evp.h>

#include <json/json.h>
#include <mcor/muuid.h>

// use for debugging to get incrementing version numbers
//#define USE_INCREMENTING_NUMBERS

class MD5state_st;

namespace nabu
{

class Version
{
public:
    Version() {}
    Version(muuid::uuid v) : mUuid(v) {}

    ~Version();

    uint64_t toNumber() const;
    void asNumber(uint64_t n);

    void toJson(Json::Value& v) const;
    void fromJson(const Json::Value& v);

    void MD5_Update(EVP_MD_CTX* ctx) const;

    bool valid() const { return !mUuid.is_nil(); }
    bool invalid() const { return !valid(); }

    // return the next version
    Version nextNumber() const;

    // create a new version with same branch
    Version newVersion() const;

    // convert to string
    std::string getLiteral() const;
    void parse(const std::string& s);

    // data hash interface
    void fromHash(const unsigned char (*hash)[EVP_MAX_MD_SIZE]);
    const unsigned char* bytes() const { return mUuid.Bytes(); }
    size_t length() const { return mUuid.size(); }

    bool gt(const Version& other) const;
    bool ge(const Version& other) const;
    bool lt(const Version& other) const;
    bool le(const Version& other) const;
    bool eq(const Version& other) const;
    bool ne(const Version& other) const;

protected:
    // this is used to store a data hash as well as a random UUID
    muuid::uuid mUuid;
};

bool operator>(const Version& v1, const Version& v2);
bool operator>=(const Version& v1, const Version& v2);
bool operator<(const Version& v1, const Version& v2);
bool operator<=(const Version& v1, const Version& v2);
bool operator==(const Version& v1, const Version& v2);
bool operator!=(const Version& v1, const Version& v2);

std::ostream& operator<<(std::ostream& os, const Version& v);

} // end namespace
