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

#include "column_hash_map.h"
#include "exception.h"
#include "leak_detector.h"
#include "profiler.h"

#define DEBUG 0
#define DEBUG_LOCAL(fmt, ...) \
            do { if (DEBUG) fprintf(stderr, fmt, __VA_ARGS__); } while (0)

namespace nabu {


const uint16_t currentVersion = 1;

const std::string magic = "aeiioeai";

/* File format ('.clm')
 *
 *    MAGIC                         <string> aeiioeai
 *    VERSION                       <string> 1
 *    NUMBER_OF_ENTRIES             <integer>
 *
 * Record Format
 *      hash (hex)    version (16-byte UUID)
 *
 * trailing line: MD5 of the above, hex
 */

ColumnHashMapImp::ColumnHashMapImp() {
    LeakDetector::get().increment("ColumnHashMapImp");
}


ColumnHashMapImp::~ColumnHashMapImp() {
    LeakDetector::get().decrement("ColumnHashMapImp");
}


void ColumnHashMapImp::persistDocument(std::string &document) const {
    std::ostringstream oss(document);
    persistDocument(oss);
    document = oss.str();
}


void ColumnHashMapImp::persist(const std::string &filename) const {
    cor::filesystem::makePath(filename);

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

    cor::filesystem::rename(tempName, filename);
    cor::filesystem::remove(tempName);

    cor::filesystem::sync(filename);
}


void ColumnHashMapImp::persistDocument(std::ostream &os) const {
    os << magic << std::endl;
    os << currentVersion << std::endl;
    os << Base::size() << std::endl;
    if (os.fail() || os.bad())
        throw cor::Exception("Could not write file header");

    EVP_MD_CTX* ctx = EVP_MD_CTX_new();
    EVP_DigestInit_ex(ctx, EVP_md5(), nullptr);
    unsigned char md[EVP_MAX_MD_SIZE];

    size_t line = 3;
    Base::const_iterator i = Base::begin();
    for (; i != Base::end(); i++, line++) {
        os << i->first.print() << " " << i->second.getLiteral() << std::endl;
        if (os.fail() || os.bad())
            throw cor::Exception("Could not write line %ld", line);

        EVP_DigestUpdate(ctx, i->first.mValue, i->first.size());
        i->second.MD5_Update(ctx);
    }

    unsigned int md5Len = 0;
    EVP_DigestFinal_ex(ctx, md, &md5Len);
    EVP_MD_CTX_free(ctx);
    char md5AsciiBuffer[EVP_MAX_MD_SIZE * 2];
    char *md5ptr = md5AsciiBuffer;
    for (size_t i = 0; i < md5Len; i++) {
        snprintf(md5ptr, 3, "%02x", md[i]);
        md5ptr += 2;
    }
    os << std::string(md5AsciiBuffer) << std::endl;

    if (os.fail() || os.bad())
        throw cor::Exception("Could not write file line %ld (md5)", line);
}


void ColumnHashMapImp::loadDocument(const std::string &document) {
    std::istringstream iss(document);
    loadDocument(iss, false);
}


void ColumnHashMapImp::hash(unsigned char (*hash)[EVP_MAX_MD_SIZE]) const {
    EVP_MD_CTX* ctx = EVP_MD_CTX_new();
    EVP_DigestInit_ex(ctx, EVP_md5(), nullptr);

    const_iterator i = begin();
    for (; i != end(); i++) {
        EVP_DigestUpdate(ctx, i->first.mValue, i->first.size());
        i->second.MD5_Update(ctx);
    }

    unsigned char md[EVP_MAX_MD_SIZE];
    memset(md, 0, EVP_MAX_MD_SIZE);
    unsigned int md5Len = 0;
    EVP_DigestFinal_ex(ctx, md, &md5Len);
    EVP_MD_CTX_free(ctx);

    memcpy(hash, md, EVP_MAX_MD_SIZE);
}


void ColumnHashMapImp::loadImp(const std::string &filename, bool permissive) {
    getProfiler().count("ColumnHashMap::Read");
    std::ifstream ifs(filename);
    loadDocument(ifs, permissive);
}


namespace {
cor::HashValue parseHash(const std::string &s) {
    cor::HashValue h;
    h.reset();
    size_t numDigits = s.length() / 2;
    for (size_t i = 0; i < numDigits; i++) {
        unsigned int digit;
        sscanf(s.c_str() + (i * 2), "%02x", &digit);
        h.mValue[i] = (unsigned char) digit;
    }
    h.mSize = numDigits;
    return h;
}
}


void ColumnHashMapImp::loadDocument(std::istream &ifs, bool permissive) {
    int formatVersion;
    std::string clump;
    ifs >> clump;

    size_t lineNo = 1;

    if (ifs.fail() || ifs.bad())
        throw cor::Exception("incomplete (or corrupted) line %ld", lineNo);

    if (clump != magic)
        throw cor::Exception("bad magic on line %ld", lineNo);

    ifs >> formatVersion;
    lineNo++;
    if (ifs.fail() || ifs.bad())
        throw cor::Exception("bad version number on line %ld", lineNo);

    size_t size;
    ifs >> size;
    lineNo++;
    if (ifs.fail() || ifs.bad())
        throw cor::Exception("incomplete (or corrupted) size on line %ld", lineNo);

    EVP_MD_CTX* ctx = EVP_MD_CTX_new();
    EVP_DigestInit_ex(ctx, EVP_md5(), nullptr);

    std::map<cor::HashValue, Version> incoming;
    for (size_t i = 0; i < size; ++lineNo, i++) {
        std::string shash;
        std::string suuid;
        ifs >> shash >> suuid;

        if (ifs.fail() || ifs.bad())
            throw cor::Exception("incomplete or corrupted line %d", lineNo);

        if (!muuid::uuid::is_valid(suuid))
            throw cor::Exception("line %d: invalid GUID '%s'", lineNo, suuid.c_str());

        cor::HashValue h = parseHash(shash);
        Version version;
        version.parse(suuid);

        EVP_DigestUpdate(ctx, h.mValue, h.size());
        version.MD5_Update(ctx);

        incoming[h] = version;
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
        size_t numDigits = md5check.length() / 2;
        for (size_t i = 0; i < numDigits; i++) {
            unsigned int digit;
            sscanf(md5ptr, "%02x", &digit);
            md5ptr += 2;
            if (md5[i] != digit)
                throw cor::Exception("bad md5");
        }
    }

    Base::swap(incoming);
}


void ColumnHashMapImp::toJson(Json::Value &v) const {
    const_iterator i = begin();
    for (; i != end(); i++) {
        Json::Value entry;
        entry["hash"] = i->first.print();
        i->second.toJson(entry["value"]);
        v.append(entry);
    }
}


void ColumnHashMapImp::fromJson(const Json::Value &v) {
    clear();
    Json::ValueConstIterator i = v.begin();
    for (; i != v.end(); i++) {
        cor::HashValue key = parseHash((*i)["hash"].asString());
        Version value;
        value.fromJson((*i)["value"]);

        (*this)[key] = value;
    }
}


std::string ColumnHashMapImp::print() const {
    std::ostringstream oss;
    const_iterator i = begin();
    for (; i != end(); i++) {
        oss << i->first.print() << " : " << i->second.getLiteral() << std::endl;
    }

    return oss.str();
}


} //  end namespace
