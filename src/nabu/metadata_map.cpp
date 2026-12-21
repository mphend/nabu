//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//

#include <fstream>
#include <limits>
#include <string.h>

#include <mcor/mfile.h>
#include <mcor/strutil.h>
#include <openssl/evp.h>

#include "filenamer.h"
#include "garbage.h"
#include "leak_detector.h"
#include "crash_point.h"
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
 *    DEPTH                         <integer>
 *    KIND                          <integer>
 *    COLUMN                        <string> (may be empty)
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


void MetaDataMapImp::persistDocument(std::string &document, size_t depth, size_t kind, const std::string &column) const {
    std::ostringstream oss(document);

    persistDocument(oss, depth, kind, column);
    document = oss.str();
}


void MetaDataMapImp::persist(const std::string &filename, size_t depth, size_t kind, const std::string &column,
                             const std::string &temporaryName) const {
    // create any necessary directories
    cor::filesystem::makePath(filename);

    // create a temporary unique file
    std::string tempName = temporaryName.empty() ? filename + "." + muuid::uuid::random().string() : temporaryName;
    cor::filesystem::makePath(tempName);
    {
        std::ofstream ofs(tempName);

        if (ofs.fail() || ofs.bad())
            throw cor::Exception("Could not open file '%s'", filename.c_str());

        try {
            persistDocument(ofs, depth, kind, column);
        } catch (cor::Exception &err) {
            err.setWhat("Error with %s: %s", filename.c_str(), err.what());
            throw err;
        }
    }

    //printf("renaming %s -> %s\n", tempName.c_str(), filename.c_str());
    crashPoint();
    cor::filesystem::rename(tempName, filename);
    crashPoint();
    cor::filesystem::remove(tempName);

    // persistence of metadata to disk is ordered to avoid incoherency in the
    // event of an interruption. Do not let the file system cache this and
    // potentially delay this or allow operations to get out of order.
    cor::filesystem::sync(filename);
}


void MetaDataMapImp::persistDocument(std::ostream &os, size_t depth, size_t kind, const std::string &column) const {
    os << magic << std::endl;
    os << currentVersion << std::endl;
    os << depth << std::endl;
    os << kind << std::endl;
    os << column << std::endl;
    os << Base::size() << std::endl;
    if (os.fail() || os.bad())
        throw cor::Exception("Could not write file header");

    // compute md5
    EVP_MD_CTX* ctx = EVP_MD_CTX_new();
    EVP_DigestInit_ex(ctx, EVP_md5(), nullptr);
    EVP_DigestUpdate(ctx, &depth, sizeof(depth));
    EVP_DigestUpdate(ctx, &kind, sizeof(kind));
    EVP_DigestUpdate(ctx, column.data(), column.size());
    unsigned char md[EVP_MAX_MD_SIZE] = {};

    size_t line = 5;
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


void MetaDataMapImp::loadDocument(const std::string &document, size_t depth, size_t kind, const std::string &column) {
    std::istringstream iss(document);
    size_t d = depth; size_t k = kind; std::string c = column;
    loadDocument(iss, d, k, c, false);
}


// A node's content hash used to be computed from its entries alone, which
// meant a freshly-created, still-empty node hashed identically regardless
// of which chain or depth it belonged to -- the global root and a brand
// new per-label root, both momentarily empty, could land on the exact
// same Version and collide in Cache (whose own identity deliberately
// excludes layer -- see NodeAddress::getLayer()). Folding depth into the
// digest here (and into the persisted file's own trailing checksum, in
// persistDocument()/loadDocument() below) makes that collision
// impossible: two nodes can only share a Version if they also share a
// depth, which is already required for them to be safely interchangeable.
//
// Depth alone is not enough once NodeAddress no longer carries a column
// identity (see AddressKind): an ordinary generic node and a directory
// leaf at the same depth are different, incompatible formats that would
// otherwise still collide when both empty. Kind is folded in for exactly
// the same reason depth is, and by the same mechanism.
//
// Column is folded in for a related but distinct reason: FileNamer no
// longer segregates files by column (see the comment on
// NodeAddress::getColumn()), so two different columns' nodes with
// identical content -- not unusual, e.g. two freshly-created, still-empty
// trees -- would otherwise collide on the same Version and filename.
// Chain-level nodes (any node above a resolved column's own tree) always
// pass an empty column, which is folded in just as deterministically.
void MetaDataMapImp::hash(unsigned char (*hash)[EVP_MAX_MD_SIZE], size_t depth, size_t kind, const std::string &column) const {
    EVP_MD_CTX* ctx = EVP_MD_CTX_new();
    EVP_DigestInit_ex(ctx, EVP_md5(), nullptr);
    EVP_DigestUpdate(ctx, &depth, sizeof(depth));
    EVP_DigestUpdate(ctx, &kind, sizeof(kind));
    EVP_DigestUpdate(ctx, column.data(), column.size());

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


void MetaDataMapImp::loadImp(const std::string &filename, size_t &depth, size_t &kind, std::string &column, bool permissive) {
    getProfiler().count("MetaDataMap::Read");
    DEBUG_LOCAL("MetaDataMapImp::Load -- loading '%s'\n", filename.c_str());
    std::ifstream ifs(filename);

    loadDocument(ifs, depth, kind, column, permissive);
}


void MetaDataMapImp::loadDocument(std::istream &ifs, size_t &depth, size_t &kind, std::string &column, bool permissive) {
    int formatVersion;
    std::string clump;
    ifs >> clump;

    size_t lineNo = 1;

    if (ifs.fail() || ifs.bad())
        throw cor::Exception("incomplete (or corrupted) line %ld", lineNo);

    size_t size;
    size_t fileDepth;
    size_t fileKind;
    std::string fileColumn;
    if (clump == magic) {
        ifs >> formatVersion;
        lineNo++;
        if (ifs.fail() || ifs.bad())
            throw cor::Exception("bad version number on line %ld", lineNo);

        ifs >> fileDepth;
        lineNo++;
        if (ifs.fail() || ifs.bad())
            throw cor::Exception("incomplete (or corrupted) depth on line %ld", lineNo);

        ifs >> fileKind;
        lineNo++;
        if (ifs.fail() || ifs.bad())
            throw cor::Exception("incomplete (or corrupted) kind on line %ld", lineNo);

        // the column may legitimately be empty (any chain-level node), so
        // it cannot be read with '>>' (which would silently skip an empty
        // line and misread the next field as the column name) -- consume
        // the rest of the KIND line, then take the whole COLUMN line as-is
        ifs.ignore(std::numeric_limits<std::streamsize>::max(), '\n');
        std::getline(ifs, fileColumn);
        lineNo++;
        if (ifs.fail() || ifs.bad())
            throw cor::Exception("incomplete (or corrupted) column on line %ld", lineNo);

        ifs >> size;

        lineNo++;
        if (ifs.fail() || ifs.bad())
            throw cor::Exception("incomplete (or corrupted) size on line %ld", lineNo);
    } else {
        throw cor::Exception("bad magic on line %ld", lineNo);
    }

    // permissive (file-repair) loads don't know the correct depth/kind/
    // column in advance -- report back whatever the file says instead of
    // validating
    if (permissive) {
        depth = fileDepth;
        kind = fileKind;
        column = fileColumn;
    } else {
        if (fileDepth != depth)
            throw cor::Exception("MetaDataMapImp::load() -- depth mismatch: file has depth %zu, expected %zu",
                                 fileDepth, depth);
        if (fileKind != kind)
            throw cor::Exception("MetaDataMapImp::load() -- kind mismatch: file has kind %zu, expected %zu",
                                 fileKind, kind);
        if (fileColumn != column)
            throw cor::Exception("MetaDataMapImp::load() -- column mismatch: file has column '%s', expected '%s'",
                                 fileColumn.c_str(), column.c_str());
    }

    DEBUG_LOCAL("MetaDataMapImp::Load -- format version %d, %zu entries\n", formatVersion, size);

    EVP_MD_CTX* ctx = EVP_MD_CTX_new();
    EVP_DigestInit_ex(ctx, EVP_md5(), nullptr);
    EVP_DigestUpdate(ctx, &fileDepth, sizeof(fileDepth));
    EVP_DigestUpdate(ctx, &fileKind, sizeof(fileKind));
    EVP_DigestUpdate(ctx, fileColumn.data(), fileColumn.size());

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
