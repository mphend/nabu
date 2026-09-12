//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//

#pragma once

#include <openssl/evp.h>

#include <vector>

#include <mcor/big_number.h>
#include <mcor/mexception.h>


namespace cor
{


struct HashValue
{
    HashValue();
    HashValue(const HashValue& other);

    unsigned char mValue[EVP_MAX_MD_SIZE];

    size_t size() const { return EVP_MAX_MD_SIZE; };

    // hexdump
    std::string print() const;

    // set the value to zero
    void reset();

    void operator=(const HashValue& other);

    // top 8 bytes of mValue become the integer portion, the next 8 bytes
    // become the fractional portion
    operator BigNumber() const;
};

bool operator<(const HashValue& v1, const HashValue& v2);
bool operator>(const HashValue& v1, const HashValue& v2);
bool operator==(const HashValue& v1, const HashValue& v2);


/** class Hash: an MD5 hash
 *
 *  Be aware md5's are fast but not secure
 *
 */
class Hash
{
public:
    Hash();
    virtual ~Hash();

    // add an 8-bit value to the hash
    void add8(uint8_t v);
    // add an 16-bit value to the hash
    void add16(uint16_t v);
    // add an 32-bit value to the hash
    void add32(uint32_t v);
    // add an 64-bit value to the hash
    void add64(uint64_t v);
    // add a vector of bytes to the hash
    void add(const std::vector<unsigned char>& v);
    // add a string to the hash
    void add(const std::string& s);

    // return the hash
    HashValue get();

    // hash of a single string
    static HashValue of(const std::string& s);

protected:
    bool mClosed;
    EVP_MD_CTX* mContext;
    HashValue mValue;
};
    
}

