//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//

#pragma once

#include <new>

#include <openssl/evp.h>

namespace nabu
{

/** class DigestContext
 *
 *  Owns an OpenSSL message digest context for one scope, and frees it when
 *  the scope ends, including when an exception leaves it -- a context freed
 *  by hand at the end of a function leaks whenever a read in between throws
 *  (on a corrupt or truncated file, for instance). Converts to the raw
 *  EVP_MD_CTX* that the EVP_Digest* calls take.
 */
class DigestContext
{
public:
    DigestContext() : mCtx(EVP_MD_CTX_new())
    {
        if (mCtx == nullptr)
            throw std::bad_alloc();
    }

    ~DigestContext() { EVP_MD_CTX_free(mCtx); }

    DigestContext(const DigestContext&) = delete;
    DigestContext& operator=(const DigestContext&) = delete;

    operator EVP_MD_CTX*() const { return mCtx; }

private:
    EVP_MD_CTX* mCtx;
};

}
