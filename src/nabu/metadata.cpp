//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//

#include <fstream>
#include <openssl/evp.h>

#include <mcor/mfile.h>

#include "filenamer.h"
#include "garbage.h"
#include "metadata.h"

#define DEBUG 0
#define DEBUG_LOCAL(fmt, ...) \
            do { if (DEBUG) fprintf(stderr, fmt, __VA_ARGS__); } while (0)

namespace nabu {


MetaData::MetaData(const TimePath &path, const Version &version) : mPath(path),
                                                                   mVersion(version) {
}


MetaData::MetaData() {
}


MetaData::~MetaData() {
}


void MetaData::MD5Update(EVP_MD_CTX* ctx) const {
    for (size_t i = 0; i < mPath.size(); i++) {
        EVP_DigestUpdate(ctx, &(mPath[i]), sizeof(Chunk));
    }

    EVP_DigestUpdate(ctx, mVersion.bytes(), mVersion.length());
}


std::string MetaData::print() const {
    std::ostringstream oss;
    oss << "Path " << mPath << ", Version " << mVersion;
    return oss.str();
}


void MetaData::toJson(Json::Value &v) const {
    mPath.toJson(v["path"]);
    mVersion.toJson(v["version"]);
}


void MetaData::fromJson(const Json::Value &v) {
    mPath.fromJson(v["path"]);
    mVersion.fromJson(v["version"]);
}


bool MetaData::operator==(const MetaData &other) const {
    if (other.mPath != mPath)
        return false;
    return (other.mVersion == mVersion);
}


bool MetaData::operator!=(const MetaData &other) const {
    return !((*this) == other);
}
} //  end namespace
