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


const uint16_t currentVersion = 4;

/* File format
 *
 * (version > 1)
 *    MAGIC                         <string> aeieo
 *    VERSION                       <string> 2
 *
 * (version < 4)
 * NUMBER_OF_ENTRIES       <integer>
 * (version >= 4)
 * NUMBER_OF_ENTRIES  <integer> TYPE <"chunk"|"address">
 *
 * Record Format (version 1)
 *      metakey     version
 *
 * Record Format (version 2)
 *      metakey     branch      version (32-bit unsigned)
 *
 * Record Format (version 3)
 *      metakey     branch      version (16-byte UUID)
 *
  * Record Format (version > 3)
 *      metakey    version (16-byte UUID)
 *
 */

MetaDataMapImp::MetaDataMapImp() : mType(MetaKey::eNone) {
    LeakDetector::get().increment("MetaDataMapImp");
}


MetaDataMapImp::MetaDataMapImp(MetaKey::Type type) : mType(type) {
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
    os << Base::size() << " " << std::string(mType == MetaKey::eChunk ? "chunk" : "address") << std::endl;
    if (os.fail() || os.bad())
        throw cor::Exception("Could not write file header");

    // compute md5
    EVP_MD_CTX* ctx = EVP_MD_CTX_new();
    EVP_DigestInit_ex(ctx, EVP_md5(), nullptr);
    unsigned char md[EVP_MAX_MD_SIZE];

    size_t line = 4;
    Base::const_iterator i = Base::begin();
    for (; i != Base::end(); i++, line++) {
        os << i->first << " " << i->second.mVersion.getLiteral() << std::endl;
        if (os.fail() || os.bad())
            throw cor::Exception("Could not write line %ld", line);

        i->second.mVersion.MD5_Update(ctx);
        i->first.MD5Update(ctx);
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
        i->first.MD5Update(ctx);
        i->second.MD5Update(ctx);
    }

    unsigned char md[EVP_MAX_MD_SIZE];
    memset(md, 0, EVP_MAX_MD_SIZE); // pad with zero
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

    mType = MetaKey::eNone; // TBD below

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

        // type is on same line as size, like:
        //    13 address
        if (formatVersion >= 4) {
            std::string s;
            ifs >> s;
            if (s == "chunk")
                mType = MetaKey::eChunk;
            else if (s == "address")
                mType = MetaKey::eAddress;
            else // DEFENSIVE!
                throw cor::Exception("Unknown type '%s' in metadata file\n", s.c_str());
        }

        lineNo++;
        if (ifs.fail() || ifs.bad())
            throw cor::Exception("incomplete (or corrupted) size on line %ld", lineNo);
    } else {
        formatVersion = 1;
        // 'clump' contains length rather than magic, so parse it
        std::istringstream iss(clump);
        iss >> size;
        if (iss.fail() || iss.bad())
            throw cor::Exception("bad length on line %ld", lineNo);
    }

    DEBUG_LOCAL("MetaDataMapImp::Load -- format version %d, %zu entries\n", formatVersion, size);

    EVP_MD_CTX* ctx = EVP_MD_CTX_new();
    EVP_DigestInit_ex(ctx, EVP_md5(), nullptr);

    if (permissive) {
        char c;
        std::string whitespace(" \n\r\t");
        while (true) {
            c = ifs.peek();
            if (whitespace.find(c) != std::string::npos) {
                c = ifs.get(); // consume it
            } else {
                break;
            }
        }

        if (c == '"')
            mType = MetaKey::eAddress;
        else
            mType = MetaKey::eChunk;
    }

    std::map<MetaKey, MetaData> incoming;
    for (size_t i = 0; i < size; ++lineNo, i++) {
        MetaKey key;

        Version version;

        key.parse(ifs, mType);

        if (formatVersion == 1) {
            uint32_t n;
            ifs >> n;
            version.asNumber(n);
            EVP_DigestUpdate(ctx, &n, sizeof(uint32_t));
        } else if (formatVersion == 2) {
            uint32_t n;
            std::string branchIgnored;
            ifs >> branchIgnored >> n;
            version.asNumber(n);
            EVP_DigestUpdate(ctx, &n, sizeof(uint32_t));
        } else if (formatVersion == 3) {
            std::string suuid;
            std::string branchIgnored;
            ifs >> branchIgnored >> suuid;
            if (!muuid::uuid::is_valid(suuid))
                throw cor::Exception("line %d: invalid GUID '%s'", lineNo, suuid.c_str());
            version.parse(suuid);
            version.MD5_Update(ctx);
        } else {
            std::string suuid;
            ifs >> suuid;
            if (!muuid::uuid::is_valid(suuid))
                throw cor::Exception("line %d: invalid GUID '%s'", lineNo, suuid.c_str());
            version.parse(suuid);
            version.MD5_Update(ctx);
        }
        if (ifs.fail() || ifs.bad())
            throw cor::Exception("incomplete or corrupted line %d", lineNo);
        MetaData md;
        md.mVersion = version;
        incoming[key] = md;

        key.MD5Update(ctx);
    }

    unsigned char md5[EVP_MAX_MD_SIZE];
    unsigned int md5_len = 0;
    EVP_DigestFinal_ex(ctx, md5, &md5_len);
    EVP_MD_CTX_free(ctx);

    std::string md5check;
    ifs >> md5check;
    if (ifs.fail() || ifs.bad())
        throw cor::Exception("incomplete or corrupted md5 in line %d", lineNo + 1);

    // print the parsed and computed MD5s
    /*
    printf("file MD5 is %s\n", md5check.c_str());
    for (size_t i = 0; i < EVP_MAX_MD_SIZE; i++)
    {
        printf("%02x", md5[i]);
    }
    printf("\n");
    */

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


void MetaDataMapImp::toJson(Json::Value &v) const {
    const_iterator i = begin();
    for (; i != end(); i++) {
        Json::Value entry;
        i->first.toJson(entry["key"]);
        i->second.toJson(entry["value"]);
        v.append(entry);
    }
}


void MetaDataMapImp::fromJson(const Json::Value &v) {
    clear();
    Json::ValueConstIterator i = v.begin();
    for (; i != v.end(); i++) {
        MetaKey key;
        key.fromJson((*i)["key"]);
        MetaData value;
        value.fromJson((*i)["value"]);

        (*this)[key] = value;
    }
}


std::string MetaDataMapImp::print() const {
    std::ostringstream oss;
    std::map<MetaKey, MetaData>::const_iterator i = begin();
    for (; i != end(); i++) {
        oss << i->first.getLiteral() << " : " << i->second.print() << std::endl;
        //printf("%s : %s\n", i->first.getLiteral().c_str(), i->second.getLiteral().c_str());
    }

    return oss.str();;
}


} //  end namespace
