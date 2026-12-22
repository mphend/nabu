//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//

#include <sstream>
#include <stdio.h>
#include <cinttypes>

#include <mcor/mfile.h>
#include <mcor/mexception.h>
#include <mcor/strutil.h>
#include <mcor/mtime.h>

#include "filenamer.h"

#define DEBUG 0
#define DEBUG_LOCAL(fmt, ...) \
            do { if (DEBUG) fprintf(stderr, fmt, __VA_ARGS__); } while (0)

namespace nabu {
FileNamer::FileNamer(const std::string &root) : mRoot(root) {
    // validate the root
    if (root.empty())
        throw cor::Exception("FileNamer: empty root");

    // make sure this exists as a directory, or not at all
    if (!cor::filesystem::exists(root)) {
        cor::filesystem::makePath(root + "/"); // create it
    } else {
        if (!cor::filesystem::isDirectory(root))
            throw cor::Exception("FileNamer: Root '%s' exists but is not a directory", root.c_str());
    }

    std::vector<std::string> v;
    mRoot = cor::filesystem::canonicalPath(root, v);

    if (mRoot.empty())
        throw cor::Exception("FileNamer: empty root");

    mRootDepth = v.size();
}


FileNamer::~FileNamer() {
}


std::string FileNamer::nameOf(const NodeAddress &ta, FileType type, int fileVersion) const {
    // DEFENSIVE
    if (mRoot.empty())
        throw cor::Exception("FileNamer used before initialization");

    if (type == eJournal) {
        if (ta.getColumn().empty())
            throw cor::Exception("FileNamer::nameOf() -- 'Invalid' column");

        // XXX journal names will need to include more to support per-branch and
        // per-column appending
        return mRoot + "/" + ta.getColumn().getLiteral() + "/" +
               "journal." +
               ta.getVersion().getLiteral() + "." + extension(eJournal);
    }

    // one flat, content-addressed namespace for every data/metadata/
    // directory file, regardless of column or layer -- see the class
    // comment. getLiteral() returns "root" for an empty timepath (the
    // true root), "<coarsest>_..._<finest>" otherwise
    return mRoot + "/" + ta.getTimePath().getLiteral('_') + "." + ta.getVersion().getLiteral() + "." + extension(type);
}


std::string FileNamer::nameOf(const ColumnName &column, const ChunkRow &timePath, const Version &version, FileType type,
                  int fileVersion) const {
    NodeAddress ta(timePath, version);
    ta.setColumn(column);
    return nameOf(ta, type, fileVersion);
}


bool FileNamer::parse(const std::string &filePath, NodeAddress &ta, FileType &type) const {
    DEBUG_LOCAL("FileNamer::parse() %s\n", filePath.c_str());
    // DEFENSIVE
    if (mRoot.empty())
        throw cor::Exception("FileNamer used before initialization");

    // split filename into directory components, including final filename
    std::vector<std::string> pathFields;
    cor::split(cor::trim(filePath, "/"), "/", pathFields);

    // DEFENSIVE; make sure the file is under the root directory
    if (pathFields.size() <= mRootDepth) {
        printf("%s is not inside database root '%s'\n", filePath.c_str(), mRoot.c_str());
    }

    // ignore all files that have '.nabu' as part of their path; they are internal
    for (size_t i = 0; i < pathFields.size(); i++) {
        if (pathFields[i] == ".nabu") {
            DEBUG_LOCAL("This is a database internal file; ignoring\n%s", "");
            return false;
        }
    }
    // remove leading directories that are part of the root path
    pathFields.erase(pathFields.begin(), pathFields.begin() + mRootDepth);

    DEBUG_LOCAL("   %zu path fields\n", pathFields.size());

    // DEFENSIVE
    if (pathFields.empty()) {
        printf("Could not find a filename in '%s'\n", filePath.c_str());
        return false;
    }

    std::vector<std::string> dotFields;
    DEBUG_LOCAL("   splitting %s with '.'\n", pathFields.back().c_str());
    cor::split(pathFields.back(), ".", dotFields);

    // DEFENSIVE -- also rejects unrelated files (e.g. 'branches/main.head')
    if (dotFields.size() != 3) {
        printf("Could not find data/metadata filename components in '%s'", pathFields.back().c_str());
        return false;
    }

    if (dotFields.back() == "json")
        return false;

    // final clump is extension and determines how to parse what precedes it
    type = typeOf(dotFields.back());

    DEBUG_LOCAL("   type = %s\n", extension(type).c_str());

    // every data/metadata/directory file lives directly under root, one
    // flat path field (see nameOf()'s class comment); only a journal still
    // lives under its own column subdirectory, so it is the one type that
    // can have more than one leading path field
    if (type == eJournal) {
        if (pathFields.size() < 2) {
            printf("Journal file '%s' has no column directory\n", filePath.c_str());
            return false;
        }
    } else if (pathFields.size() != 1) {
        printf("Unexpected path depth in '%s' -- expected a flat, column-less filename\n", filePath.c_str());
        return false;
    }

    ColumnName column;
    if (type == eJournal) {
        // every leading path field, rejoined, is the column's own literal
        // name -- unlike the old ColumnId-named directory, a ColumnName
        // can itself have multiple components
        std::vector<std::string> columnFields(pathFields.begin(), pathFields.end() - 1);
        column = ColumnName(columnFields);
    }

    DEBUG_LOCAL("   column = %s\n", column.getLiteral().c_str());

    // parse
    //    root.7.met, 0.7.met, 0_0.7.met, 0_0_0.7.dat

    Version version;
    ChunkRow timePath;
    if ((type == eData) || (type == eMetaData) || (type == eColumnMap)) {
        std::vector<std::string> timeFields;
        DEBUG_LOCAL("   splitting %s with '_'\n", dotFields.front().c_str());
        cor::split(dotFields.front(), "_", timeFields);

        DEBUG_LOCAL("   %zu '_' fields\n", timeFields.size());

        // DEFENSIVE -- sanity
        if (timeFields.empty()) {
            throw cor::Exception("Split returned empty");
        }

        for (int i = timeFields.size() - 1; i >= 0; i--) {
            if (i == 0) {
                std::vector<std::string> colonFields;
                cor::split(timeFields[i], ":", colonFields);
                DEBUG_LOCAL("   %zu ':' fields in timefield %d, '%s'\n", colonFields.size(), i, timeFields[i].c_str());
                if (colonFields.size() == 2) {
                    //version.mBranch = colonFields[0];
                }
                if (colonFields.size() == 1) {
                    DEBUG_LOCAL("   this is on 'main'%s\n", "");
                    //version.mBranch = "main";
                    if (colonFields[0] == "root") {
                        DEBUG_LOCAL("   this is a root%s\n", "");
                        // a bare 'root' means an empty path (the true
                        // root); 'root_<chunks>' means a column-hash-layer
                        // node with a path -- its chunks were already
                        // pushed by the i>0 iterations above, in the
                        // correct finest-first order
                        if (timeFields.size() == 1)
                            timePath = ChunkRow();
                    } else {
                        DEBUG_LOCAL("   parsing timefield '%s' into integer\n", timeFields[i].c_str());
                        //uint32_t chunk = std::stoul(timeFields[i]);
                        // stoul not available before C++11
                        uint32_t chunk;
                        std::istringstream iss(timeFields[i]);
                        iss >> chunk;
                        timePath.push_back(chunk);
                        DEBUG_LOCAL("      %u\n", chunk);
                    }
                } else {
                    printf("Illegal branch component '%s' in filename '%s'\n", timeFields[0].c_str(), filePath.c_str());
                    return false;
                }
            } else {
                try {
                    DEBUG_LOCAL("   parsing timefield %d (%s) into integer\n", i, timeFields[i].c_str());
                    //uint32_t chunk = std::stoul(timeFields[i]);
                    // stoul not available before C++11
                    uint32_t chunk;
                    std::istringstream iss(timeFields[i]);
                    iss >> chunk;
                    timePath.push_back(chunk);
                    DEBUG_LOCAL("      %u\n", chunk);
                } catch (...) {
                    printf("Could not parse chunk '%s' in '%s'\n", timeFields[i].c_str(), pathFields.front().c_str());
                    return false;
                }
            }
        }

        // get version
        try {
            DEBUG_LOCAL("   parsing dot field 1 (%s) into integer\n", dotFields[1].c_str());
            if (!muuid::uuid::is_valid(dotFields[1])) {
                throw cor::Exception("Invalid UUID");
            } else {
                version.parse(dotFields[1]);
            }
            DEBUG_LOCAL("      %s\n", version.getLiteral().c_str());
        } catch (...) {
            printf("Could not parse version field '%s' in '%s'\n", dotFields[1].c_str(), filePath.c_str());
            return false;
        }

        //printf("Parse: %s\n", filePath.c_str());
        //printf("   timepath = %s\n", timePath.getLiteral().c_str());
        //printf("    version = %s\n", version.getLiteral().c_str());
    } else if (type == eJournal) {
        // parsing "journal.00000000-0000-0001-0000-000000000000.jou" or
        //         "journal.00000000-0000-0002-0000-000000000000.jou"
        // and nothing else

        // DEFENSIVE
        if (dotFields[0] != "journal") {
            printf("Unexpected filename '%s' for journal file '%s'\n", dotFields[0].c_str(),
                   pathFields.front().c_str());
            return false;
        }

        // get version
        try {
            if (!muuid::uuid::is_valid(dotFields[1]))
                throw cor::Exception("Invalid version field '%s' in %s", dotFields[1].c_str(), filePath.c_str());

            version.parse(dotFields[1]);
            uint64_t n = version.toNumber();
            // DEFENSIVE
            if ((n < 1) || (n > 2)) {
                printf("Unexpected version %" PRIu64 " in journal file '%s'\n", n, pathFields.front().c_str());
                return false;
            }
        } catch (...) {
            printf("Could not parse version field '%s' in '%s'\n", dotFields[1].c_str(), filePath.c_str());
            return false;
        }
    }
    ta = NodeAddress(timePath, version);
    ta.setColumn(column);
    return true;
}


std::string FileNamer::journalGlob(const std::string &branchPath, const ColumnName &column) const {
    // DEFENSIVE
    if (mRoot.empty())
        throw cor::Exception("FileNamer used before initialization");

    if (column.empty())
        throw cor::Exception("FileNamer::nameOf() -- 'Invalid' column");

    if (branchPath.empty())
        return mRoot + "/" + column.getLiteral() + "/journal." + branchPath + "*.jou";

    // main
    return mRoot + "/" + column.getLiteral() + "/journal.*.jou";
}


bool FileNamer::validateLabelName(const std::string &candidate, std::string &problem) {
    // this is not a file name itself, but expectations about it are related
    // to the naming scheme encoded by this class

    if (candidate.find_first_not_of("abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_-") !=
        std::string::npos) {
        problem = "non alphanumeric, underscore, or hyphen character(s)";
        return false;
    }
    if (cor::iEquals(candidate, "main")) {
        problem = "label 'main' not allowed";
        return false;
    }
    if (cor::iEquals(candidate, "null")) {
        problem = "label 'null' not allowed";
        return false;
    }
    if (cor::iEquals(candidate, "nabu")) {
        problem = "label 'nabu' not allowed";
        return false;
    }
    if (candidate.empty()) {
        problem = "empty label not allowed";
        return false;
    }

    return true;
}


// Both directories are under ".nabu", which parse() (and so the orphan
// check) ignores.
std::string FileNamer::intentDirectory() const {
    return mRoot + "/.nabu/garbage";
}


std::string FileNamer::temporaryDirectory() const {
    return mRoot + "/.nabu/tmp";
}


std::string FileNamer::temporaryName() const {
    return temporaryDirectory() + "/" + muuid::uuid::random().string();
}


std::string FileNamer::uniqueLabelName() {
    cor::Time t;
    // want 2PM on March 15, 1971 to be:
    // Mon_Mar_15_1971_2PM_00_00
    const std::string format = "%a_%b_%d_%Y_%I%p_%M_%S";
    std::string s = t.toString(format.c_str());
    muuid::uuid random = muuid::uuid::random();
    s += "_" + random.string().substr(0, 7);
    return s;
}


std::string FileNamer::extension(FileType t) {
    if (t == eData)
        return "dat";
    else if (t == eGarbage)
        return "gar";
    else if (t == eJournal)
        return "jou";
    else // eMetaData, eRoot, or eColumnMap -- one extension throughout the
         // unified metadata tree; which hash-layer leaf (if any) a node is
         // belongs to its NodeAddress (depth-from-root), not its filename
        return "met";
}


FileType FileNamer::typeOf(const std::string &extension) {
    if (cor::iEquals(extension, "dat"))
        return eData;
    else if (cor::iEquals(extension, "gar"))
        return eGarbage;
    else if (cor::iEquals(extension, "jou"))
        return eJournal;
    else if (cor::iEquals(extension, "clm"))
        return eColumnMap;
    else if (cor::iEquals(extension, "met"))
        return eMetaData;

    throw cor::Exception("Type of extension '%s' is not known", extension.c_str());
}


std::string FileNamer::getRoot() const {
    return mRoot;
}


Version FileNamer::extractVersion(const std::string &candidate) {
    std::string::size_type slash = candidate.find_last_of('/');
    if (slash == std::string::npos) {
        slash = 0; // path is optional; if no slash, assume entire string is filename
    }
    // find first '.' after the path
    std::string::size_type dot1 = candidate.find('.', slash);
    if (dot1 == std::string::npos) {
        throw cor::Exception("Ill-formed file name '%s', ignoring", candidate.c_str());
    }
    // find second '.'
    std::string::size_type dot2 = candidate.find('.', dot1 + 1);
    if (dot2 == std::string::npos) {
        throw cor::Exception("Ill-formed file name '%s', ignoring", candidate.c_str());
    }
    //printf("dot1=%d, dot2=%d\n", dot1, dot2);

    // extract version
    Version r;
    std::string versionString(candidate.substr(dot1 + 1, dot2 - dot1 - 1));
    if (muuid::uuid::is_valid(versionString)) {
        //printf("Candidate version = '%s'\n", iss.str().c_str());
        r.parse(versionString);
        //printf("Candidate version = %d\n", version);
    } else {
        std::istringstream iss(candidate.substr(dot1 + 1, dot2 - dot1 - 1));
        //printf("Candidate version = '%s'\n", iss.str().c_str());
        uint64_t version = 0;
        iss >> version;
        if (iss.bad() || iss.fail())
            throw cor::Exception("Unable to interpret apparent version field '%s' to an integer", iss.str().c_str());
        r.asNumber(version);
    }
    return r;
}
} //  end namespace
