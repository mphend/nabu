//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//

#include <xxhash.h>

#include "exception.h"
#include "node_address.h"

namespace nabu {

// AddressKind is a hint carried alongside a NodeAddress (see the comment
// above getKind()/setKind() in the header) telling MetaDataTableImp's
// constructor and the hash()/persist()/load() dispatch which on-disk
// format applies at this address -- eGeneric is an ordinary Chunk-bucket
// node (any root, intermediate layer, or resolved column tree node),
// eDirectory is the hash-keyed leaf where a named entity's record lives
// (see MetaDataTableImp::isDirectory()).
//
// NodeAddress itself identifies any content-hashed node in the tree, data
// or metadata alike -- renamed from TableAddress once it started being
// used to address data leaves (FileNamer::nameOf(..., FileType::eData))
// as well as MetaDataTable nodes, which "TableAddress" no longer
// described accurately.

NodeAddress::NodeAddress() : mLayer(kInvalidLayer), mKind(AddressKind::eInvalid), mHash(0) {
}


NodeAddress::NodeAddress(const ChunkRow &path, const Version &version) :
    mTimePath(path),
    mVersion(version),
    mLayer(kInvalidLayer),
    mKind(AddressKind::eInvalid),
    mHash(0) {
}


NodeAddress::NodeAddress(const NodeAddress &other) : mTimePath(other.mTimePath),
                                                        mVersion(other.mVersion),
                                                        mLayer(other.mLayer),
                                                        mKind(other.mKind),
                                                        mColumn(other.mColumn),
                                                        mHash(other.mHash) {
}


NodeAddress::~NodeAddress() {
}


std::string NodeAddress::getLiteral() const {
    return mTimePath.getLiteral() + ", ver " + mVersion.getLiteral();
}


bool NodeAddress::isRoot() const {
    return !mTimePath.valid();
}


void NodeAddress::toJson(Json::Value &v) const {
    mTimePath.toJson(v["timepath"]);
    mVersion.toJson(v["version"]);
}


void NodeAddress::fromJson(const Json::Value &v) {
    mTimePath.fromJson(v["timepath"]);
    mVersion.fromJson(v["version"]);
    rehash();
}


uint64_t NodeAddress::getHash() const {
    if (mHash != 0)
        return mHash;

    std::string s = mTimePath.getLiteral() + mVersion.getLiteral();
    XXH64_hash_t h = XXH64(s.data(), s.length(), 0);
    mHash = h;
    return mHash;
}


void NodeAddress::setTimePath(const ChunkRow &tp) {
    mTimePath = tp;
    rehash();
}


void NodeAddress::setVersion(const Version &v) {
    mVersion = v;
    rehash();
}


void NodeAddress::newVersion() {
    mVersion = mVersion.newVersion();
    rehash();
}


void NodeAddress::rehash() const {
    mHash = 0;
}


#define USE_HASH

#ifdef USE_HASH
bool operator >(const NodeAddress &t1, const NodeAddress &t2) {
    return t1.getHash() > t2.getHash();
}


bool operator >=(const NodeAddress &t1, const NodeAddress &t2) {
    return t1.getHash() >= t2.getHash();
}


bool operator <(const NodeAddress &t1, const NodeAddress &t2) {
    return t1.getHash() < t2.getHash();
}


bool operator <=(const NodeAddress &t1, const NodeAddress &t2) {
    return t1.getHash() <= t2.getHash();
}


bool operator ==(const NodeAddress &t1, const NodeAddress &t2) {
    return t1.getHash() == t2.getHash();
}
#else

bool operator >(const NodeAddress &t1, const NodeAddress &t2) {
    return t1.mTimePath > t2.mTimePath;
}

bool operator >=(const NodeAddress &t1, const NodeAddress &t2) {
    return t1.mTimePath >= t2.mTimePath;
}

bool operator <(const NodeAddress &t1, const NodeAddress &t2) {
    return t1.mTimePath < t2.mTimePath;
}

bool operator <=(const NodeAddress &t1, const NodeAddress &t2) {
    return t1.mTimePath <= t2.mTimePath;
}

bool operator ==(const NodeAddress &t1, const NodeAddress &t2) {
    return t1.mTimePath == t2.mTimePath;
}
#endif
bool operator !=(const NodeAddress &t1, const NodeAddress &t2) {
    return !(t1 == t2);
}


std::ostream &operator<<(std::ostream &os, const NodeAddress &g) {
    return os << g.getLiteral();
}

}
