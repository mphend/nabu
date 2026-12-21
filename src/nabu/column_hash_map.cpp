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
#include "crash_point.h"
#include "exception.h"
#include "leak_detector.h"
#include "profiler.h"

#define DEBUG 0
#define DEBUG_LOCAL(fmt, ...) \
            do { if (DEBUG) fprintf(stderr, fmt, __VA_ARGS__); } while (0)

namespace nabu {


const uint16_t currentVersion = 1;

const std::string directoryMagic = "aeiioeai3";

/* File format
 *
 *    MAGIC                         <string> aeiioeai3
 *    VERSION                       <string> 1
 *    DEPTH                         <integer>
 *    KIND                          <integer>
 *    NUMBER_OF_ENTRIES             <integer>
 *
 * Record Format
 *      hash (hex)    {"name":..., "version":..., "policy":...}
 *
 * trailing line: MD5 of the above, hex
 */

void DirectoryEntry::toJson(Json::Value &json) const {
    json["name"] = mName;
    mVersion.toJson(json["version"]);
    json["policy"] = mPolicy;
}


void DirectoryEntry::fromJson(const Json::Value &json) {
    mName = json["name"].asString();
    mVersion.fromJson(json["version"]);
    mPolicy = json["policy"];
}


DirectoryImp::DirectoryImp() {
    LeakDetector::get().increment("DirectoryImp");
}


DirectoryImp::~DirectoryImp() {
    LeakDetector::get().decrement("DirectoryImp");
}


void DirectoryImp::persistDocument(std::string &document, size_t depth, size_t kind) const {
    std::ostringstream oss(document);
    persistDocument(oss, depth, kind);
    document = oss.str();
}


void DirectoryImp::persist(const std::string &filename, size_t depth, size_t kind,
                           const std::string &temporaryName) const {
    cor::filesystem::makePath(filename);

    std::string tempName = temporaryName.empty() ? filename + "." + muuid::uuid::random().string() : temporaryName;
    cor::filesystem::makePath(tempName);
    {
        std::ofstream ofs(tempName);

        if (ofs.fail() || ofs.bad())
            throw cor::Exception("Could not open file '%s'", filename.c_str());

        try {
            persistDocument(ofs, depth, kind);
        } catch (cor::Exception &err) {
            err.setWhat("Error with %s: %s", filename.c_str(), err.what());
            throw err;
        }
    }

    crashPoint();
    cor::filesystem::rename(tempName, filename);
    crashPoint();
    cor::filesystem::remove(tempName);

    cor::filesystem::sync(filename);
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


// a single entry's name/version/policy, as one line-safe JSON blob
// (FastWriter's trailing newline stripped)
std::string entryToJsonLine(const DirectoryEntry &entry) {
    Json::Value v;
    entry.toJson(v);
    Json::FastWriter writer;
    std::string s = writer.write(v);
    while (!s.empty() && (s.back() == '\n' || s.back() == '\r'))
        s.pop_back();
    return s;
}


DirectoryEntry entryFromJsonLine(const std::string &line) {
    Json::Value v;
    Json::Reader reader;
    if (!reader.parse(line, v))
        throw cor::Exception("DirectoryImp -- entry is not valid JSON: '%s'", line.c_str());
    DirectoryEntry entry;
    entry.fromJson(v);
    return entry;
}
}


// see MetaDataMapImp::hash()'s comment for why depth/kind are folded in
void DirectoryImp::persistDocument(std::ostream &os, size_t depth, size_t kind) const {
    os << directoryMagic << std::endl;
    os << currentVersion << std::endl;
    os << depth << std::endl;
    os << kind << std::endl;
    os << Base::size() << std::endl;
    if (os.fail() || os.bad())
        throw cor::Exception("Could not write file header");

    EVP_MD_CTX* ctx = EVP_MD_CTX_new();
    EVP_DigestInit_ex(ctx, EVP_md5(), nullptr);
    EVP_DigestUpdate(ctx, &depth, sizeof(depth));
    EVP_DigestUpdate(ctx, &kind, sizeof(kind));
    unsigned char md[EVP_MAX_MD_SIZE] = {};

    size_t line = 5;
    Base::const_iterator i = Base::begin();
    for (; i != Base::end(); i++, line++) {
        std::string jsonLine = entryToJsonLine(i->second);
        os << i->first.print() << " " << jsonLine << std::endl;
        if (os.fail() || os.bad())
            throw cor::Exception("Could not write line %ld", line);

        EVP_DigestUpdate(ctx, i->first.mValue, i->first.size());
        EVP_DigestUpdate(ctx, jsonLine.data(), jsonLine.size());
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


void DirectoryImp::loadDocument(const std::string &document, size_t depth, size_t kind) {
    std::istringstream iss(document);
    loadDocument(iss, depth, kind, false);
}


void DirectoryImp::hash(unsigned char (*hash)[EVP_MAX_MD_SIZE], size_t depth, size_t kind) const {
    EVP_MD_CTX* ctx = EVP_MD_CTX_new();
    EVP_DigestInit_ex(ctx, EVP_md5(), nullptr);
    EVP_DigestUpdate(ctx, &depth, sizeof(depth));
    EVP_DigestUpdate(ctx, &kind, sizeof(kind));

    const_iterator i = begin();
    for (; i != end(); i++) {
        std::string jsonLine = entryToJsonLine(i->second);
        EVP_DigestUpdate(ctx, i->first.mValue, i->first.size());
        EVP_DigestUpdate(ctx, jsonLine.data(), jsonLine.size());
    }

    unsigned char md[EVP_MAX_MD_SIZE] = {};
    unsigned int md5Len = 0;
    EVP_DigestFinal_ex(ctx, md, &md5Len);
    EVP_MD_CTX_free(ctx);

    memcpy(hash, md, EVP_MAX_MD_SIZE);
}


void DirectoryImp::loadImp(const std::string &filename, size_t &depth, size_t &kind, bool permissive) {
    getProfiler().count("Directory::Read");
    std::ifstream ifs(filename);
    loadDocument(ifs, depth, kind, permissive);
}


void DirectoryImp::loadDocument(std::istream &ifs, size_t &depth, size_t &kind, bool permissive) {
    int formatVersion;
    std::string clump;
    ifs >> clump;

    size_t lineNo = 1;

    if (ifs.fail() || ifs.bad())
        throw cor::Exception("incomplete (or corrupted) line %ld", lineNo);

    if (clump != directoryMagic)
        throw cor::Exception("bad magic on line %ld", lineNo);

    ifs >> formatVersion;
    lineNo++;
    if (ifs.fail() || ifs.bad())
        throw cor::Exception("bad version number on line %ld", lineNo);

    size_t fileDepth;
    ifs >> fileDepth;
    lineNo++;
    if (ifs.fail() || ifs.bad())
        throw cor::Exception("incomplete (or corrupted) depth on line %ld", lineNo);

    size_t fileKind;
    ifs >> fileKind;
    lineNo++;
    if (ifs.fail() || ifs.bad())
        throw cor::Exception("incomplete (or corrupted) kind on line %ld", lineNo);

    size_t size;
    ifs >> size;
    lineNo++;
    if (ifs.fail() || ifs.bad())
        throw cor::Exception("incomplete (or corrupted) size on line %ld", lineNo);

    // consume the rest of the size line before reading record lines
    std::string discardRestOfLine;
    std::getline(ifs, discardRestOfLine);

    // see MetaDataMapImp::loadDocument()'s comment on permissive's
    // in/out use of depth/kind
    if (permissive) {
        depth = fileDepth;
        kind = fileKind;
    } else {
        if (fileDepth != depth)
            throw cor::Exception("DirectoryImp::load() -- depth mismatch: file has depth %zu, expected %zu",
                                 fileDepth, depth);
        if (fileKind != kind)
            throw cor::Exception("DirectoryImp::load() -- kind mismatch: file has kind %zu, expected %zu",
                                 fileKind, kind);
    }

    EVP_MD_CTX* ctx = EVP_MD_CTX_new();
    EVP_DigestInit_ex(ctx, EVP_md5(), nullptr);
    EVP_DigestUpdate(ctx, &fileDepth, sizeof(fileDepth));
    EVP_DigestUpdate(ctx, &fileKind, sizeof(fileKind));

    std::map<cor::HashValue, DirectoryEntry> incoming;
    for (size_t i = 0; i < size; ++lineNo, i++) {
        std::string shash;
        std::string jsonLine;
        ifs >> shash;
        std::getline(ifs, jsonLine);
        // istream >> left a leading space before the json blob
        size_t firstNonSpace = jsonLine.find_first_not_of(" \t");
        if (firstNonSpace != std::string::npos)
            jsonLine = jsonLine.substr(firstNonSpace);

        if (ifs.fail() || ifs.bad())
            throw cor::Exception("incomplete or corrupted line %d", lineNo);

        cor::HashValue h = parseHash(shash);
        DirectoryEntry entry = entryFromJsonLine(jsonLine);

        EVP_DigestUpdate(ctx, h.mValue, h.size());
        EVP_DigestUpdate(ctx, jsonLine.data(), jsonLine.size());

        incoming[h] = entry;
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


void DirectoryImp::toJson(Json::Value &v) const {
    const_iterator i = begin();
    for (; i != end(); i++) {
        Json::Value entry;
        entry["hash"] = i->first.print();
        i->second.toJson(entry["value"]);
        v.append(entry);
    }
}


void DirectoryImp::fromJson(const Json::Value &v) {
    clear();
    Json::ValueConstIterator i = v.begin();
    for (; i != v.end(); i++) {
        cor::HashValue key = parseHash((*i)["hash"].asString());
        DirectoryEntry value;
        value.fromJson((*i)["value"]);

        (*this)[key] = value;
    }
}


std::string DirectoryImp::print() const {
    std::ostringstream oss;
    const_iterator i = begin();
    for (; i != end(); i++) {
        oss << i->first.print() << " : " << i->second.mName
            << " " << i->second.mVersion.getLiteral() << std::endl;
    }

    return oss.str();
}


} //  end namespace
