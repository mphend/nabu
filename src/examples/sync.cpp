//
// sync.cpp : example exercising database-to-database synchronization
//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//
// Creates (or opens) a source database and writes a little sample data to
// it, clones a destination database from it if one doesn't already exist
// (push()/pull() refuse to sync databases that aren't related this way --
// see DatabaseImp::clone()), then pushes the source's main branch to the
// destination. After the push, garbage collection is run to completion on
// both databases and verified empty -- push() disables the destination's
// GC for the duration of the sync, so it is not otherwise guaranteed to
// have run yet -- and finally the two databases' root directories are
// compared directly on disk (no nabu API involved) to confirm they hold
// exactly the same set of files, with identical content, as external
// validation that the sync produced a truly identical copy rather than
// just one that looks identical through nabu's own read path.
//
// This is a template for other one-source-file examples in this
// directory: instantiate libnabu classes directly (no server, no
// nabu_client), and parse arguments the same way src/utilities/nabu does.
//

#include <filesystem>
#include <fstream>
#include <iostream>
#include <set>
#include <sstream>
#include <vector>

#include <CLI/CLI.hpp>

#include <mcor/big_number_range.h>

#include <nabu/access.h>
#include <nabu/database_imp.h>
#include <nabu/io_op.h>
#include <nabu/record.h>

using namespace nabu;

namespace fs = std::filesystem;

namespace {

// writes a handful of records into 'column' on 'db's main branch, starting
// at 'startTime' -- enough to span a few leaf buckets, same as
// hello_database.cpp
void writeSampleData(DatabaseImpPtr db, const ColumnName &column, int64_t startTime,
                     const std::string &payloadPrefix) {
    RecordVector written(52);
    for (size_t i = 0; i < written.size(); i++) {
        std::ostringstream oss;
        oss << payloadPrefix << i;

        Record r;
        for (char c : oss.str())
            r.mData->push_back((unsigned char) c);
        r.setTime(startTime + (int64_t) i);
        written[i] = r;
    }

    AccessPtr access = db->createAccess(mainBranchName(), cor::BigNumberRange::infinity(), eWrite);
    access->open("Waiting for write access...");

    IOOperationPtr iop = access.createIOOperation(cor::BigNumberRange::infinity());
    iop->write(column, written);
    iop->commit();
}

// runs garbage collection to completion on 'db' and throws if anything is
// left queued afterward -- which should be impossible, since
// emptyAllInteractive() is synchronous and processes everything queued at
// the time it's called, but this is the explicit verification the sync
// example was asked to make, not an assumption
void verifyGarbageCollected(DatabaseImpPtr db, const std::string &label) {
    db->getGarbage().emptyAllInteractive();
    if (!db->getGarbage().isEmpty()) {
        throw cor::Exception("%s: garbage collection did not complete -- %zu entries remain",
                             label.c_str(), db->getGarbage().size());
    }
    std::cout << label << ": garbage collection verified complete" << std::endl;
}

// collects the relative path of every file-system entry found by
// recursively walking 'root', EXCEPT directories themselves (a directory
// is just a container in this storage layout, not a comparable unit --
// comparing its contained files/symlinks is what actually matters).
// Symlinks are included as their own entries, not followed/expanded --
// symlink_status() (rather than is_directory()/status()) is used to
// classify each entry precisely so that a symlink (even a dangling one)
// is never mistaken for, or silently resolved through to, whatever it
// points at.
std::set<std::string> collectRelativePaths(const fs::path &root) {
    std::set<std::string> paths;
    for (auto it = fs::recursive_directory_iterator(root, fs::directory_options::skip_permission_denied);
        it != fs::recursive_directory_iterator(); ++it) {
        if (fs::is_directory(it->symlink_status()))
            continue;
        paths.insert(fs::relative(it->path(), root).generic_string());
    }
    return paths;
}

// reads every byte of the regular file at 'path'
std::vector<unsigned char> readFileBytes(const fs::path &path) {
    std::ifstream file(path, std::ios::binary);
    if (!file)
        throw cor::Exception("could not open '%s' for reading", path.string().c_str());
    return std::vector<unsigned char>(std::istreambuf_iterator<char>(file), std::istreambuf_iterator<char>());
}

// compares the entry at 'relativePath' under both roots: a symlink is
// compared by its target string (not followed -- the two databases live
// under entirely different absolute paths, so only the recorded target
// itself is meaningful to compare), anything else by raw byte content
bool filesAreIdentical(const fs::path &sourceRoot, const fs::path &destinationRoot,
                       const std::string &relativePath) {
    fs::path sourcePath = sourceRoot / relativePath;
    fs::path destinationPath = destinationRoot / relativePath;

    bool sourceIsSymlink = fs::is_symlink(fs::symlink_status(sourcePath));
    bool destinationIsSymlink = fs::is_symlink(fs::symlink_status(destinationPath));
    if (sourceIsSymlink != destinationIsSymlink)
        return false;

    if (sourceIsSymlink)
        return fs::read_symlink(sourcePath) == fs::read_symlink(destinationPath);

    return readFileBytes(sourcePath) == readFileBytes(destinationPath);
}

// a purely filesystem-level comparison of the two database directories --
// deliberately independent of any nabu API, as external validation of the
// sync rather than a check that only exercises the same read path the sync
// itself used. Verifies that exactly the same set of files (and symlinks,
// by target) exists under both roots -- nothing extra, nothing missing --
// and that every entry present under both is byte-identical. Prints every
// mismatch found; returns true only if there were none.
bool databasesAreIdentical(const std::string &sourceRoot, const std::string &destinationRoot) {
    std::set<std::string> sourceFiles = collectRelativePaths(sourceRoot);
    std::set<std::string> destinationFiles = collectRelativePaths(destinationRoot);

    bool identical = true;

    for (const std::string &path : sourceFiles) {
        if (destinationFiles.find(path) == destinationFiles.end()) {
            std::cerr << "mismatch: '" << path << "' exists in source but not destination" << std::endl;
            identical = false;
        }
    }
    for (const std::string &path : destinationFiles) {
        if (sourceFiles.find(path) == sourceFiles.end()) {
            std::cerr << "mismatch: '" << path << "' exists in destination but not source" << std::endl;
            identical = false;
        }
    }

    for (const std::string &path : sourceFiles) {
        if (destinationFiles.find(path) == destinationFiles.end())
            continue; // already reported above as missing from destination

        if (!filesAreIdentical(sourceRoot, destinationRoot, path)) {
            std::cerr << "mismatch: '" << path << "' differs between source and destination" << std::endl;
            identical = false;
        }
    }

    return identical;
}

} // end anonymous namespace

int main(int argc, char *argv[]) {
    CLI::App app{"sync -- synchronize two nabu databases via push, then verify garbage "
                "collection completed and the databases are identical"};
    argv = app.ensure_utf8(argv);

    std::string sourceRoot, destinationRoot;
    app.add_option("source", sourceRoot, "path to create/open the source database at")->required();
    app.add_option("destination", destinationRoot,
                   "path to create/open the destination database at (cloned from source if it "
                   "does not already exist)")->required();

    CLI11_PARSE(app, argc, argv);

    try {
        DatabaseImpPtr source(new DatabaseImp(sourceRoot));
        if (!source->exists()) {
            // leaf bucket of 60 units, 60 of those per next layer, 24 of
            // those per (unbounded) root layer -- arbitrary for this example
            std::vector<unsigned int> periods = {60, 60, 24};
            source->tryCreateNew(AddressResolver::singleDimension(periods));
            std::cout << "created new source database at " << sourceRoot << std::endl;
        } else {
            std::cout << "opening existing source database at " << sourceRoot << std::endl;
        }
        source->initialize();
        source->cleanOrphans(std::cout);
        source->getGarbage().start();

        // ---- write a little data to sync, spanning a couple of columns
        writeSampleData(source, ColumnName("sync_column_a"), 0, "a");
        writeSampleData(source, ColumnName("sync_column_b"), 1000, "b");

        DatabaseImpPtr destination(new DatabaseImp(destinationRoot));
        if (!destination->exists()) {
            // clone() creates a brand-new, empty database compatible with
            // 'source' (same fingerprint and radix scheme) -- required by
            // push(), which refuses to sync unrelated databases. It
            // transfers no branches or data; that happens below, via push().
            destination->clone(source);
            std::cout << "cloned new destination database at " << destinationRoot << std::endl;
        } else {
            std::cout << "opening existing destination database at " << destinationRoot << std::endl;
        }
        destination->initialize();
        destination->cleanOrphans(std::cout);
        destination->getGarbage().start();

        // ---- synchronize: push source's main branch to destination
        std::cout << "pushing '" << mainBranchName() << "' from source to destination..." << std::endl;
        CopyStats stats = source->push(destination, mainBranchName());
        std::cout << "push complete: " << stats.print() << std::endl;

        // ---- garbage collection must be verified complete on both ends
        // before comparing
        verifyGarbageCollected(source, "source");
        verifyGarbageCollected(destination, "destination");

        // ---- the databases should now be identical
        if (databasesAreIdentical(sourceRoot, destinationRoot)) {
            std::cout << "PASS: source and destination are identical" << std::endl;
        } else {
            std::cerr << "FAIL: source and destination differ (see above)" << std::endl;
            return 1;
        }

        // one does not normally run these checks at termination; done here
        // to show correctness only.
        printf("cleaning orphans on source...\n");
        source->cleanOrphans(std::cout);
        printf("counting missing on source...\n");
        source->countMissing(std::cout);
        printf("cleaning orphans on destination...\n");
        destination->cleanOrphans(std::cout);
        printf("counting missing on destination...\n");
        destination->countMissing(std::cout);

    } catch (const cor::Exception &err) {
        std::cerr << "Error: " << err.what() << std::endl;
        return 1;
    }

    return 0;
}
