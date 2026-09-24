//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//
#include <string.h>

#include <mcor/binary.h>
#include <mcor/strutil.h>

#include "hash_md5.h"

namespace cor {
HashValue::HashValue() {
    reset();
}


HashValue::HashValue(const HashValue &other) {
    memcpy(mValue, other.mValue, sizeof(mValue));
    mSize = other.mSize;
}


std::string HashValue::print() const {
    return cor::toHex(mValue, mSize);
}


void HashValue::reset() {
    memset(mValue, 0, EVP_MAX_MD_SIZE);
    mSize = 0;
}


void HashValue::operator=(const HashValue &other) {
    memcpy(mValue, other.mValue, sizeof(mValue));
}


bool operator<(const HashValue &v1, const HashValue &v2) {
    //printf("Operator < %s to %s\n", v1.print().c_str(), v2.print().c_str());
    if (v1.size() != v2.size())
        throw cor::Exception("Cannot compare Hash values of different lengths");

    for (size_t i = 0; i < v1.size(); i++) {
        if (v1.mValue[i] > v2.mValue[i]) {
            //printf("False\n");
            return false;
        } else if (v1.mValue[i] < v2.mValue[i]) {
            //printf("True\n");
            return true;
        }
        // if equal, continue
    }
    //printf("False\n");
    return false;
}


bool operator>(const HashValue &v1, const HashValue &v2) {
    //printf("Operator > %s to %s\n", v1.print().c_str(), v2.print().c_str());
    if (v1.size() != v2.size())
        throw cor::Exception("Cannot compare Hash values of different lengths");

    for (size_t i = 0; i < v1.size(); i++) {
        if (v1.mValue[i] < v2.mValue[i]) {
            //printf("False\n");
            return false;
        } else if (v1.mValue[i] > v2.mValue[i]) {
            //printf("True\n");
            return true;
        }
        // if equal, continue
    }
    //printf("False\n");
    return false;
}


bool operator==(const HashValue &v1, const HashValue &v2) {
    //printf("Comparing %s to %s\n", v1.print().c_str(), v2.print().c_str());
    if (v1.size() != v2.size())
        throw cor::Exception("Cannot compare Hash values of different lengths");

    for (size_t i = 0; i < v1.size(); i++) {
        if (v1.mValue[i] != v2.mValue[i]) {
            //printf("octed %ld is not equal\n", i);
            return false;
        }
    }
    //printf("equal\n");
    return true;
}


Hash::Hash() : mClosed(false) {
    OpenSSL_add_all_digests();

    const char *method = "md5";
    const EVP_MD *md = EVP_get_digestbyname(method);

    if (md == NULL)
        throw cor::Exception("No such hash method '%s'", method);
    mContext = EVP_MD_CTX_new();

    EVP_DigestInit_ex(mContext, md, NULL);

    //MD5_Init(&mContext);
}


Hash::~Hash() {
    EVP_MD_CTX_destroy(mContext);
}


void Hash::add8(uint8_t v) {
    if (mClosed)
        throw cor::Exception("Cannot Add to closed Hash");
    EVP_DigestUpdate(mContext, &v, 1);
}


void Hash::add16(uint16_t v) {
    if (mClosed)
        throw cor::Exception("Cannot Add to closed Hash");
    EVP_DigestUpdate(mContext, &v, 2);
}


void Hash::add32(uint32_t v) {
    if (mClosed)
        throw cor::Exception("Cannot Add to closed Hash");
    EVP_DigestUpdate(mContext, &v, 4);
}


void Hash::add64(uint64_t v) {
    if (mClosed)
        throw cor::Exception("Cannot Add to closed Hash");
    EVP_DigestUpdate(mContext, &v, 8);
}


void Hash::add(const std::vector<unsigned char> &v) {
    if (mClosed)
        throw cor::Exception("Cannot Add to closed Hash");
    EVP_DigestUpdate(mContext, v.data(), v.size());
}


void Hash::add(const std::string &s) {
    if (mClosed)
        throw cor::Exception("Cannot Add to closed Hash");
    EVP_DigestUpdate(mContext, s.data(), s.size());
}


HashValue Hash::get() {
    // DigestFinal may only be called once, and Add may not be called afterward
    if (!mClosed) {
        unsigned int mdLen;
        EVP_DigestFinal_ex(mContext, mValue.mValue, &mdLen);
        mValue.mSize = mdLen;
        mClosed = true;
    }
    return mValue;
}


HashValue Hash::of(const std::string &s) {
    Hash hasher;
    hasher.add(s);
    return hasher.get();
}
}
