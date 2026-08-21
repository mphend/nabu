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

TagImp::TagImp(DatabaseImp* databaseImp,
               const std::string& tagName,
               const Version& tagVersion,
               MetaDataTable root,
               TagType type) :
    Tag(*databaseImp, tagName, tagVersion),
    mDatabaseImp(databaseImp),
    mRoot(root),
    mAccessTable(tagName),
    mType(type),
    mColumnTable(nullptr),
    mDeleted(false),
    mMutex(std::string("tag_") + tagName + "_mutex")
{
}

TagImp::~TagImp()
{
    // this object will only be destroyed if the tag has been
    // deleted, and only when the last user of the tag has
    // stopped using it.
    // During the period when "Delete" was called and this moment,
    // the tag is no longer available to open new Accesses, but
    // the data is still around.
    //printf("0x%x: TagImp::~TagImp() %s\n", cor::Thread::Self(), GetLiteral().c_str());

    if (IsDeleted())
    {
        mDatabaseImp->removeTagInternal(this);
        TableAddress ta(MetaKey(), TimePath(), GetVersion());
        mDatabaseImp->getGarbage().Insert(Garbage::Entry(ta, FileType::eRoot));

        std::string symlinkName(mDatabaseImp->getFileNamer().GetRoot() + "/snapshots/" + GetLiteral() + ".head");
        if (!cor::filesystem::remove(symlinkName))
        {
            printf("WARNING: Could not delete %s\n", symlinkName.c_str());
        }
    }
}

void TagImp::initialize() {
    DEBUG_LOCAL("TagImp::Initialize() %s\n", GetLiteral().c_str());

    try {
        mColumnTable.load(columnAliasGlob());
    }
    catch (cor::Exception& err)
    {
        err.setWhat("TagImp::Initialize() -- %s", err.what());
        throw err;
    }

    DEBUG_LOCAL("TagImp::Initialize() -- %s complete\n", GetLiteral().c_str());
}

std::string TagImp::columnAliasGlob() const {
    return GetDatabaseImp()->getFileNamer().GetRoot() + "/tags/" + mTagName + "_columns.*.json";
}

MetaDataTable
TagImp::getHead()
{
    return mRoot;
}

bool
TagImp::IsDeleted() const
{
    cor::ObjectLocker ol(mMutex);
    return mDeleted;
}

void TagImp::Delete()
{
    cor::ObjectLocker ol(mMutex);
    //printf("Tag %s marked for Delete\n", GetLiteral().c_str());
    mDeleted = true;
}

void TagImp::getColumns(ColumnTable &columns) {
    cor::ObjectLocker ol(mMutex, "getColumns");
    columns = mColumnTable;
}

void
TagImp::persist()
{
    DEBUG_LOCAL("TagImp::Persist %s %s\n", GetLiteral().c_str(), mVersion.GetLiteral().c_str());

    std::string symlinkName(mDatabaseImp->getFileNamer().GetRoot() + "/snapshots/" + GetLiteral() + ".head");
    //printf("symlinkName: %s\n", symlinkName.c_str());
    std::string tempSymlinkName(mDatabaseImp->getFileNamer().GetRoot() + "/snapshots/" + mVersion.GetLiteral() + ".head");
    //printf("tempSymlinkName: %s\n", tempSymlinkName.c_str());
    //std::string newRootPath = mDatabase.GetFileNamer().NameOf(newHead->GetTableAddress(), eMetaData);
    std::string newRootPath = "../root." + mVersion.GetLiteral() + ".met";
    //printf("newRootPath: %s\n", newRootPath.c_str());
    cor::filesystem::createSymlink(tempSymlinkName, newRootPath);
    cor::filesystem::rename(tempSymlinkName, symlinkName);
    //printf("renamed %s to %s\n", tempSymlinkName.c_str(), symlinkName.c_str());
}

}
