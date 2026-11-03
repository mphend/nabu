//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//

#include <fstream>
#include <string.h>

#include <mcor/mfile.h>
#include <mcor/strutil.h>
#include <openssl/evp.h>

#include "filenamer.h"
#include "garbage.h"
#include "leak_detector.h"
#include "metadata_map.h"
#include "profiler.h"
#include "version.h"

#define DEBUG 0
#define DEBUG_LOCAL(fmt, ...) \
            do { if (DEBUG) fprintf(stderr, fmt, __VA_ARGS__); } while (0)

namespace nabu {


const uint16_t currentVersion = 1;

/* File format
 *
 *    MAGIC                         <string> aeieo
 *    VERSION                       <string> 1
 *    NUMBER_OF_ENTRIES             <integer>
 *
 * Record Format
 *      chunk    version (16-byte UUID)
 *
 */

MetaDataMapImp::MetaDataMapImp() {
    LeakDetector::get().increment("MetaDataMapImp");
}


MetaDataMapImp::~MetaDataMapImp() {
    LeakDetector::get().decrement("MetaDataMapImp");
}


const std::string magic = "aeieo";


void MetaDataMapImp::persistDocument(std::string &document) const {
    std::ostringstream oss(document);

    persistDocument(oss);
    document = oss.str();
}


void MetaDataMapImp::persist(const std::string &filename) const {
    // create any necessary directories
    cor::filesystem::makePath(filename);

    // create a temporary unique file
    std::string tempName = filename + "." + muuid::uuid::random().string();
    {
        std::ofstream ofs(tempName);

        if (ofs.fail() || ofs.bad())
            throw cor::Exception("Could not open file '%s'", filename.c_str());

        try {
            persistDocument(ofs);
        } catch (cor::Exception &err) {
            err.setWhat("Error with %s: %s", filename.c_str(), err.what());
            throw err;
        }
    }

    //printf("renaming %s -> %s\n", tempName.c_str(), filename.c_str());
    cor::filesystem::rename(tempName, filename);
    cor::filesystem::remove(tempName);

    // persistence of metadata to disk is ordered to avoid incoherency in the
    // event of an interruption. Do not let the file system cache this and
    // potentially delay this or allow operations to get out of order.
    cor::filesystem::sync(filename);
}


void MetaDataMapImp::persistDocument(std::ostream &os) const {
    os << magic << std::endl;
    os << currentVersion << std::endl;
    os << Base::size() << std::endl;
    if (os.fail() || os.bad())
        throw cor::Exception("Could not write file header");

    // compute md5
    EVP_MD_CTX* ctx = EVP_MD_CTX_new();
    EVP_DigestInit_ex(ctx, EVP_md5(), nullptr);
    unsigned char md[EVP_MAX_MD_SIZE] = {};

    size_t line = 3;
    Base::const_iterator i = Base::begin();
    for (; i != Base::end(); i++, line++) {
        os << i->first << " " << i->second.mVersion.getLiteral() << std::endl;
        if (os.fail() || os.bad())
            throw cor::Exception("Could not write line %ld", line);

        i->second.mVersion.MD5_Update(ctx);
        EVP_DigestUpdate(ctx, &(i->first), sizeof(i->first));
    }

    unsigned int md5Len = 0;
    EVP_DigestFinal_ex(ctx, md, &md5Len);
    EVP_MD_CTX_free(ctx);
    char md5AsciiBuffer[EVP_MAX_MD_SIZE * 2]; // x2 to handle ASCII representation of each byte
    char *md5ptr = md5AsciiBuffer;
    for (size_t i = 0; i < md5Len; i++) {
        snprintf(md5ptr, 3, "%02x", md[i]);
        md5ptr += 2;
    }
    os << std::string(md5AsciiBuffer) << std::endl;

    if (os.fail() || os.bad())
        throw cor::Exception("Could not write file  line %ld (md5)", line);
}


void MetaDataMapImp::loadDocument(const std::string &document) {
    std::istringstream iss(document);
    loadDocument(iss, false);
}


void MetaDataMapImp::hash(unsigned char (*hash)[EVP_MAX_MD_SIZE]) const {
    EVP_MD_CTX* ctx = EVP_MD_CTX_new();
    EVP_DigestInit_ex(ctx, EVP_md5(), nullptr);

    const_iterator i = begin();
    for (; i != end(); i++) {
        EVP_DigestUpdate(ctx, &(i->first), sizeof(i->first));
        i->second.MD5Update(ctx);
    }

    unsigned char md[EVP_MAX_MD_SIZE] = {};
    unsigned int md5Len = 0;
    EVP_DigestFinal_ex(ctx, md, &md5Len);
    EVP_MD_CTX_free(ctx);

    memcpy(hash, md, EVP_MAX_MD_SIZE);
    //printf("MetadataMap:\n%s", print().c_str());
    //printf("Computed MetadataMap hash: %s", cor::hexDump(hash, 16).c_str());
}


void MetaDataMapImp::loadImp(const std::string &filename, bool permissive) {
    getProfiler().count("MetaDataMap::Read");
    DEBUG_LOCAL("MetaDataMapImp::Load -- loading '%s'\n", filename.c_str());
    std::ifstream ifs(filename);

    loadDocument(ifs, permissive);
}


void MetaDataMapImp::loadDocument(std::istream &ifs, bool permissive) {
    int formatVersion;
    std::string clump;
    ifs >> clump;

    size_t lineNo = 1;

    if (ifs.fail() || ifs.bad())
        throw cor::Exception("incomplete (or corrupted) line %ld", lineNo);

    size_t size;
    if (clump == magic) {
        ifs >> formatVersion;
        lineNo++;
        if (ifs.fail() || ifs.bad())
            throw cor::Exception("bad version number on line %ld", lineNo);

        ifs >> size;

        lineNo++;
        if (ifs.fail() || ifs.bad())
            throw cor::Exception("incomplete (or corrupted) size on line %ld", lineNo);
    } else {
        throw cor::Exception("bad magic on line %ld", lineNo);
    }

    DEBUG_LOCAL("MetaDataMapImp::Load -- format version %d, %zu entries\n", formatVersion, size);

    EVP_MD_CTX* ctx = EVP_MD_CTX_new();
    EVP_DigestInit_ex(ctx, EVP_md5(), nullptr);

    Base incoming;
    for (size_t i = 0; i < size; ++lineNo, i++) {
        Base::key_type key;

        Version version;

        ifs >> key;

        std::string suuid;
        ifs >> suuid;
        if (!muuid::uuid::is_valid(suuid))
            throw cor::Exception("line %d: invalid GUID '%s'", lineNo, suuid.c_str());
        version.parse(suuid);
        version.MD5_Update(ctx);

        if (ifs.fail() || ifs.bad())
            throw cor::Exception("incomplete or corrupted line %d", lineNo);
        MetaData md;
        md.mVersion = version;
        incoming[key] = md;

        EVP_DigestUpdate(ctx, &key, sizeof(key));
    }

    unsigned char md5[EVP_MAX_MD_SIZE];
    unsigned int md5_len = 0;
    EVP_DigestFinal_ex(ctx, md5, &md5_len);
    EVP_MD_CTX_free(ctx);

    std::string md5check;
    ifs >> md5check;
    if (ifs.fail() || ifs.bad())
        throw cor::Exception("incomplete or corrupted md5 in line %d", lineNo + 1);

    if (!permissive) {
        const char *md5ptr = md5check.c_str();
        size_t numDigits = md5check.length() / 2; // 2 ASCII per digit
        for (size_t i = 0; i < numDigits; i++) {
            unsigned int digit;
            sscanf(md5ptr, "%02x", &digit);
            md5ptr += 2;
            if (md5[i] != digit)
                throw cor::Exception("bad md5");
        }
    }

    DEBUG_LOCAL("MetaDataMapImp::Load -- complete%s\n", "");

    Base::swap(incoming);
}


// the key is rendered as the Chunk (unsigned) bit pattern rather than its
// signed key_type, so the wire format doesn't change just because this
// map's own key type did -- see fromJson()'s matching cast back
void MetaDataMapImp::toJson(Json::Value &v) const {
    const_iterator i = begin();
    for (; i != end(); i++) {
        Json::Value entry;
        entry["key"] = (Json::UInt) (Chunk) i->first;
        i->second.toJson(entry["value"]);
        v.append(entry);
    }
}


void MetaDataMapImp::fromJson(const Json::Value &v) {
    clear();
    Json::ValueConstIterator i = v.begin();
    for (; i != v.end(); i++) {
        Base::key_type key = (Base::key_type) (Chunk) (*i)["key"].asUInt();
        MetaData value;
        value.fromJson((*i)["value"]);

        (*this)[key] = value;
    }
}


std::string MetaDataMapImp::print() const {
    std::ostringstream oss;
    const_iterator i = begin();
    for (; i != end(); i++) {
        oss << i->first << " : " << i->second.print() << std::endl;
    }

    return oss.str();;
}


} //  end namespace
