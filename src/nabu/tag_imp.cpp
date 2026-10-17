//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//

#include "database_imp.h"
#include "branch_imp.h"
#include "tag_imp.h"

#define DEBUG 0
#define DEBUG_LOCAL(fmt, ...) \
            do { if (DEBUG) fprintf(stderr, fmt, __VA_ARGS__); } while (0)

namespace nabu {
TagImp::TagImp(DatabaseImp *databaseImp,
               const std::string &tagName,
               const Version &tagVersion,
               MetaDataTable root,
               TagType type) : Tag(*databaseImp, tagName, tagVersion),
                               mDatabaseImp(databaseImp),
                               mRoot(root),
                               mAccessTable(tagName),
                               mType(type),
                               mColumnTable(nullptr),
                               mDeleted(false),
                               mMutex(std::string("tag_") + tagName + "_mutex") {
}


TagImp::~TagImp() {
    // this object will only be destroyed if the tag has been
    // deleted, and only when the last user of the tag has
    // stopped using it.
    // During the period when "Delete" was called and this moment,
    // the tag is no longer available to open new Accesses, but
    // the data is still around.
    //printf("0x%x: TagImp::~TagImp() %s\n", cor::Thread::Self(), getLiteral().c_str());

    if (isDeleted()) {

        // remove any data unique to this tag by inserting everything into garbage collection
        mDatabaseImp->removeTagInternal(this);
        TableAddress ta(ColumnId(), ChunkRow(), getVersion());
        mDatabaseImp->getGarbage().insert(Garbage::Entry(ta, FileType::eRoot));

        // remove the symlink to the tag
        std::string symlinkName(mDatabaseImp->getFileNamer().getRoot() + "/snapshots/" + getLiteral() + ".head");
        if (!cor::filesystem::remove(symlinkName)) {
            printf("WARNING: Could not delete %s\n", symlinkName.c_str());
        }

        // remove the column files
        std::vector<std::string> columnFiles;
        cor::filesystem::findFilenames(columnAliasGlob(), columnFiles);
        for (const std::string &columnFile : columnFiles) {
            if (!cor::filesystem::remove(columnFile)) {
                printf("WARNING: Could not delete %s\n", columnFile.c_str());
            }
        }
    }
}


void TagImp::initialize() {
    DEBUG_LOCAL("TagImp::Initialize() %s\n", getLiteral().c_str());

    try {
        mColumnTable.load(columnAliasGlob());
    } catch (cor::Exception &err) {
        err.setWhat("TagImp::Initialize() -- %s", err.what());
        throw err;
    }

    DEBUG_LOCAL("TagImp::Initialize() -- %s complete\n", getLiteral().c_str());
}


std::string TagImp::columnAliasGlob() const {
    return getDatabaseImp()->getFileNamer().getRoot() + "/snapshots/" + mTagName + "_columns.*.json";
}


MetaDataTable TagImp::getHead() {
    return mRoot;
}


bool TagImp::isDeleted() const {
    cor::ObjectLocker ol(mMutex);
    return mDeleted;
}


void TagImp::Delete() {
    cor::ObjectLocker ol(mMutex);
    //printf("Tag %s marked for Delete\n", getLiteral().c_str());
    mDeleted = true;
}


void TagImp::getColumns(ColumnTable &columns) {
    cor::ObjectLocker ol(mMutex, "getColumns");
    columns = mColumnTable;
}


void TagImp::setColumns(const ColumnTable &columns) {
    cor::ObjectLocker ol(mMutex, "setColumns");
    mColumnTable = columns;
    mColumnTable.persist(columnAliasGlob());
}


void TagImp::persist() {
    DEBUG_LOCAL("TagImp::Persist %s %s\n", getLiteral().c_str(), mVersion.getLiteral().c_str());

    std::string symlinkName(mDatabaseImp->getFileNamer().getRoot() + "/snapshots/" + getLiteral() + ".head");
    //printf("symlinkName: %s\n", symlinkName.c_str());
    std::string tempSymlinkName(
        mDatabaseImp->getFileNamer().getRoot() + "/snapshots/" + mVersion.getLiteral() + ".head");
    //printf("tempSymlinkName: %s\n", tempSymlinkName.c_str());
    //std::string newRootPath = mDatabase.getFileNamer().nameOf(newHead->GetTableAddress(), eMetaData);
    std::string newRootPath = "../root." + mVersion.getLiteral() + ".met";
    //printf("newRootPath: %s\n", newRootPath.c_str());
    cor::filesystem::createSymlink(tempSymlinkName, newRootPath);
    cor::filesystem::rename(tempSymlinkName, symlinkName);
    //printf("renamed %s to %s\n", tempSymlinkName.c_str(), symlinkName.c_str());
}
}
