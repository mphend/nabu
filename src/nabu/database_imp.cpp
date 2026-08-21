//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//
#include <algorithm>
#include <errno.h>
#include <ftw.h>
#include <unistd.h>

#include <mcor/mfile.h>
#include <mcor/mmutex.h>
#include <mcor/strutil.h>
#include <mcor/thread_analysis.h>

#include "access_imp.h"
#include "branch_imp.h"
#include "cache.h"
#include "config.h"
#include "exception.h"
#include "filenamer.h"
#include "garbage.h"
#include "database_imp.h"
#include "leak_detector.h"
#include "trace.h"

#define DEBUG 0
#define DEBUG_LOCAL(fmt, ...) \
            do { if (DEBUG) fprintf(stderr, fmt, __VA_ARGS__); } while (0)

namespace nabu {
DatabaseImp::DatabaseImp(const std::string &rootDirectory) : Database("file://" + rootDirectory),
                                                             mFileNamer(rootDirectory),
                                                             mGarbageCollector(*this),
                                                             mLabelMutex("label_mutex") {
    DEBUG_LOCAL("DatabaseImp::DatabaseImp() -- root %s\n", rootDirectory.c_str());
    LeakDetector::Get().Increment("DatabaseImp");
}


DatabaseImp::~DatabaseImp() {
    DEBUG_LOCAL("DatabaseImp destructor%s\n", "");

    LeakDetector::Get().Decrement("DatabaseImp");
}


void DatabaseImp::getTags(std::set<std::string> &tags) {
    tags.clear();
    cor::ObjectLocker rl(mLabelMutex, "DB " + getLiteral() + " GetTags");

    TagImpTable::const_iterator i = mTagImpTable.begin();
    for (; i != mTagImpTable.end(); ++i) {
        // avoid local temporary tags
        if (i->second->IsTemporary())
            continue;

        tags.insert(i->first);
        if (mTagImpInternalTable.find(i->second.get()) == mTagImpInternalTable.end()) {
            throw FatalException(getUrl(), "tag %s is not in internal table", i->first.c_str());
        }
    }
}


std::pair<bool, TagPtr> DatabaseImp::createTagAtVersion(const std::string &tagName,
                                const Version &version,
                                bool internal,
                                const cor::TimeRange &limits) {
    DEBUG_LOCAL("DatabaseImp::createTagAtVersion database %s, branch %s adding %s tag %s (%s)\n",
                getFileNamer().GetRoot().c_str(),
                getLiteral().c_str(),
                internal ? "internal" : "permanent",
                tagName.c_str(),
                limits.print().c_str());

    // make sure user is not asking for an illegal tag name (like "main" or ".mike")
    {
        std::string nameViolation;
        if (!FileNamer::ValidateLabelName(tagName, nameViolation)) {
            throw cor::Exception("createTagAtVersion -- tag name '%s' is invalid: %s", tagName.c_str(),
                                 nameViolation.c_str());
        }
    }

    if (version.Invalid())
        throw cor::Exception("DatabaseImp::createTagAtVersion (%s) -- version is invalid", tagName.c_str());

    cor::ObjectLocker rl(mLabelMutex, "DB " + getLiteral() + " createTagAtVersion");

    // check for existing tag
    {
        TagImpTable::const_iterator i = mTagImpTable.find(tagName);
        if (i != mTagImpTable.end()) {
            if (i->second->GetVersion() == version)
                return {false, i->second}; //  tag exists already
            throw cor::Exception("DatabaseImp:::createTagAtVersion -- tag '%s' already exists at different version\n",
                                 tagName.c_str());
        }
    }

    // create new tag
    TableAddress ta(MetaKey(), TimePath(), version);
    MetaDataTable tagHead = Cache::get().find(*this, ta);

    // corner case; empty database
    if (tagHead->Empty()) {
        printf("DatabaseImp::createTagAtVersion() -- ignoring tag of empty database\n");
        return {false, TagPtr()};
    }

    TagImpPtr r;

    // if this tag is limited in time, remove out-of-bound data
    if (!limits.isInfinite()) {
        const std::string tempBranchName = tagName + "_branch";
        nabu::BranchPtr tempBranch = createBranch(tempBranchName);

        if (limits.first() != cor::Time::negativeInf()) {
            cor::TimeRange deleteTr(cor::Time::negativeInf(), limits.first());
            AccessPtr access = createAccess(tempBranchName, deleteTr, eWrite);
            access->open();
            IOOperationPtr op = access.createIOOperation(deleteTr, eIterateForwards);
            if (op) {
                std::vector<MetaKey> columns;
                access->getColumns(MetaKey(), columns);
                for (size_t i = 0; i < columns.size(); i++) {
                    const MetaKey &column = columns[i];
                    op->write(column, RecordVector());
                }
                op->commit();
            }
        }
        if (limits.final() != cor::Time::positiveInf()) {
            cor::TimeRange deleteTr(limits.final(), cor::Time::positiveInf());
            AccessPtr access = createAccess(tempBranchName, deleteTr, eWrite);
            access->open();
            IOOperationPtr op = access.createIOOperation(deleteTr, eIterateForwards);
            if (op) {
                std::vector<MetaKey> columns;
                access->getColumns(MetaKey(), columns);
                for (size_t i = 0; i < columns.size(); i++) {
                    const MetaKey &column = columns[i];
                    op->write(column, RecordVector());
                }
                op->commit();
            }
        }

        r = tempBranch->getImp().tagHead(tagName, internal);
    } else {
        r = std::shared_ptr<TagImp>(new TagImp(this,
                                               tagName,
                                               version,
                                               tagHead,
                                               internal ? eTemporary : ePublic
        ));
    }

    addTag(r);
    r->persist();

    DEBUG_LOCAL("DatabaseImp::createTagAtVersion tag %s added at version %s\n",
                tagName.c_str(),
                r->getHead()->GetTableAddress().GetVersion().GetLiteral().c_str());

    return {true, r};
}


std::pair<bool, TagPtr> DatabaseImp::createTagFromTag(const std::string &tagName,
                              const std::string &sourceTagName,
                              bool internal,
                              const cor::TimeRange &limits) {
    DEBUG_LOCAL("DatabaseImp::CreateTagFromTag database %s, branch %s adding %s tag %s from %s (%s)\n",
                getFileNamer().GetRoot().c_str(),
                getLiteral().c_str(),
                internal ? "internal" : "permanent",
                tagName.c_str(),
                sourceTagName.c_str(),
                limits.print().c_str());

    // make sure user is not asking for an illegal tag name (like "main" or ".mike")
    {
        std::string nameViolation;
        if (!FileNamer::ValidateLabelName(tagName, nameViolation)) {
            throw cor::Exception("CreateTagFromTag -- tag name '%s' is invalid: %s", tagName.c_str(),
                                 nameViolation.c_str());
        }
    }

    TagPtr sourceTag = getTag(sourceTagName);
    if (!sourceTag)
        throw cor::Exception("CreateTagFromTag() -- no source tag '%s'", sourceTagName.c_str());

    cor::ObjectLocker rl(mLabelMutex, "DB " + getLiteral() + " CreateTagFromTag");
    // check for existing tag
    {
        TagImpTable::const_iterator i = mTagImpTable.find(tagName);
        if (i != mTagImpTable.end()) {
            return {false, i->second};
        }
    }

    // create new tag
    TableAddress ta(MetaKey(), TimePath(), sourceTag->GetVersion());
    MetaDataTable tagHead = Cache::get().find(*this, ta);

    // corner case; empty database
    if (tagHead->Empty()) {
        printf("DatabaseImp::CreateTagFromTag() -- ignoring tag of empty database\n");
        return {false, TagPtr()};
    }

    TagImpPtr r;

    // if this tag is limited in time, remove out-of-bound data
    if (!limits.isInfinite()) {
        const std::string tempBranchName = tagName + "_branch";
        nabu::BranchPtr tempBranch = createBranch(tempBranchName);
        tempBranch->moveHead(tagHead->GetTableAddress().GetVersion());

        if (limits.first() != cor::Time::negativeInf()) {
            cor::TimeRange deleteTr(cor::Time::negativeInf(), limits.first() - cor::Time::iota());
            AccessPtr access = createAccess(tempBranchName, deleteTr, eWrite);
            access->open();
            IOOperationPtr op = access.createIOOperation(deleteTr, eIterateForwards);
            if (op) {
                std::vector<MetaKey> columns;
                access->getColumns(MetaKey(), columns);
                for (size_t i = 0; i < columns.size(); i++) {
                    const MetaKey &column = columns[i];
                    op->write(column, RecordVector());
                }
                op->commit();
            }
        }
        if (limits.final() != cor::Time::positiveInf()) {
            cor::TimeRange deleteTr(limits.final() + cor::Time::iota(), cor::Time::positiveInf());
            AccessPtr access = createAccess(tempBranchName, deleteTr, eWrite);
            access->open();
            IOOperationPtr op = access.createIOOperation(deleteTr, eIterateForwards);
            if (op) {
                std::vector<MetaKey> columns;
                access->getColumns(MetaKey(), columns);
                for (size_t i = 0; i < columns.size(); i++) {
                    const MetaKey &column = columns[i];
                    op->write(column, RecordVector());
                }
                op->commit();
            }
        }

        r = tempBranch->getImp().tagHead(tagName, internal);
    } else {
        r = std::shared_ptr<TagImp>(new TagImp(this,
                                               tagName,
                                               sourceTag->GetVersion(),
                                               tagHead,
                                               internal ? eTemporary : ePublic
        ));
    }

    addTag(r);
    r->persist();

    DEBUG_LOCAL("DatabaseImp::CreateTagFromTag tag %s added at version %s\n",
                tagName.c_str(),
                r->getHead()->GetTableAddress().GetVersion().GetLiteral().c_str());

    return {true, r};
}


std::pair<bool, TagPtr> DatabaseImp::createTagOfBranchHead(const std::string &tagName,
                                   const std::string &branchName,
                                   bool internal,
                                   const cor::TimeRange &limits) {
    DEBUG_LOCAL("DatabaseImp::createTagOfBranchHead database %s, branch %s adding %s tag %s (%s)\n",
                getFileNamer().GetRoot().c_str(),
                getLiteral().c_str(),
                internal ? "internal" : "permanent",
                tagName.c_str(),
                limits.print().c_str());

    // make sure user is not asking for an illegal tag name (like "main" or ".mike")
    {
        std::string nameViolation;
        if (!FileNamer::ValidateLabelName(tagName, nameViolation)) {
            throw cor::Exception("createTagOfBranchHead -- tag name '%s' is invalid: %s", tagName.c_str(),
                                 nameViolation.c_str());
        }
    }


    cor::ObjectLocker rl(mLabelMutex, "DB " + getLiteral() + " createTagOfBranchHead");

    // check for existing tag
    {
        TagImpTable::const_iterator i = mTagImpTable.find(tagName);
        if (i != mTagImpTable.end()) {
            return {false, i->second};
        }
    }

    BranchImpPtr branch = getBranchImp(branchName);
    if (!branch) {
        //printf("DatabaseImp::CreateTagOfBranchHead() -- branch '%s' does not exist\n", branchName.c_str());
        return {false, TagPtr()};
    }

    TagImpPtr r;

    // if this tag is limited in time, remove out-of-bound data
    if (!limits.isInfinite()) {
        const std::string tempBranchName = tagName + "_branch";
        nabu::BranchPtr tempBranch = createBranch(tempBranchName);

        if (limits.first() != cor::Time::negativeInf()) {
            cor::TimeRange deleteTr(cor::Time::negativeInf(), limits.first());
            AccessPtr access = createAccess(tempBranchName, deleteTr, eWrite);
            access->open();
            IOOperationPtr op = access.createIOOperation(deleteTr, eIterateForwards);
            if (op) {
                std::vector<MetaKey> columns;
                access->getColumns(MetaKey(), columns);
                for (size_t i = 0; i < columns.size(); i++) {
                    const MetaKey &column = columns[i];
                    op->write(column, RecordVector());
                }
                op->commit();
            }
        }
        if (limits.final() != cor::Time::positiveInf()) {
            cor::TimeRange deleteTr(limits.final(), cor::Time::positiveInf());
            AccessPtr access = createAccess(tempBranchName, deleteTr, eWrite);
            access->open();
            IOOperationPtr op = access.createIOOperation(deleteTr, eIterateForwards);
            if (op) {
                std::vector<MetaKey> columns;
                access->getColumns(MetaKey(), columns);
                for (size_t i = 0; i < columns.size(); i++) {
                    const MetaKey &column = columns[i];
                    op->write(column, RecordVector());
                }
                op->commit();
            }
        }

        r = tempBranch->getImp().tagHead(tagName, internal);
    } else {
        r = branch->tagHead(tagName, internal);
    }

    if (!r) {
        DEBUG_LOCAL("DatabaseImp::CreateTagOfBranchHead() -- branch %s is empty; ignoring\n", branchName.c_str());
        return {false, r};
    }
    addTag(r);
    r->persist();

    DEBUG_LOCAL("DatabaseImp::CreateTagOfBranchHead tag %s added at version %s\n",
                tagName.c_str(),
                r->GetVersion().GetLiteral().c_str());

    return {true, r};
}


TagPtr DatabaseImp::getTag(const std::string &tagName) {
    cor::ObjectLocker ol(mLabelMutex, "DB " + getLiteral() + " GetTag");
    TagImpTable::iterator i = mTagImpTable.find(tagName);
    if (i == mTagImpTable.end())
        return TagPtr();

    return i->second;
}


bool DatabaseImp::deleteTag(const std::string &tagName) {
    cor::ObjectLocker rl(mLabelMutex, "DB " + getLiteral() + " DeleteTag");

    // check for existing tag
    // (this can't be const_iterator for pre C++11)
    TagImpTable::iterator i = mTagImpTable.find(tagName);
    if (i == mTagImpTable.end()) {
        DEBUG_LOCAL("DatabaseImp::DeleteTag branch %s -- tag %s not found\n",
                    getLiteral().c_str(),
                    tagName.c_str());
        return false;
    }

    //printf("0x%lx DeleteTag -- erasing tag %s, this = 0x%lx\n", cor::Thread::Self(), tagName.c_str(), (unsigned long)this);
    i->second->Delete();
    mTagImpTable.erase(i);

    //printf("DatabaseImp::DeleteTag tag %s deleted\n", tagName.c_str());
    return true;
}


CopyStats DatabaseImp::trimTags(const std::set<std::string> &tags) {
    DEBUG_LOCAL("DatabaseImp::TrimTags database %s\n", getLiteral().c_str());

    cor::ObjectLocker rl(mLabelMutex, "DB " + getLiteral() + " TrimTags");

    // iterate tags
    TagImpTable::iterator i = mTagImpTable.begin();

    CopyStats r;

    while (i != mTagImpTable.end()) {
        // if non-temporary tag does not exist in other branch
        if (!i->second->IsTemporary() && (tags.find(i->first) == tags.end())) {
            // must advance iterator prior to erase with post-increment; pre C++11,
            // no iterator is returned by 'erase'
            TagImpTable::iterator ic = i++;
            ic->second->Delete();
            mTagImpTable.erase(ic);
            r.mTagsRemoved++;
        } else {
            i++;
        }
    }

    return r;
}


TagImpPtr DatabaseImp::getTagImp(TagPtr tag) {
    return getTagImp(tag->GetLiteral());
}


TagImpPtr DatabaseImp::getTagImp(const std::string &tagName) {
    cor::ObjectLocker rl(mLabelMutex, "DB " + getLiteral() + " GetTagImp");
    TagImpTable::iterator i = mTagImpTable.find(tagName);

    // SANITY
    if (i == mTagImpTable.end())
        throw cor::Exception("DatabaseImp::GetTagImp -- tag implementation for '%s' not found", tagName.c_str());

    return i->second;
}


BranchImpPtr DatabaseImp::getBranchImp(const std::string &branchName) {
    DEBUG_LOCAL("DatabaseImp::GetBranchImp() -- %s\n", branchName.c_str());

    verifyInitialized();

    cor::ObjectLocker rl(mLabelMutex, "DB " + getLiteral() + " GetBranchImp");
    BranchTable::iterator i = mBranchTable.find(branchName);
    if (i != mBranchTable.end())
        return i->second;
    return BranchImpPtr();
}


BranchPtr DatabaseImp::getMain() {
    return getBranchImp(MetaKey::MainBranch());
}


void DatabaseImp::getBranches(std::set<std::string> &branches) {
    branches.clear();
    cor::ObjectLocker rl(mLabelMutex, "DB " + getLiteral() + " GetBranches");

    BranchTable::const_iterator i = mBranchTable.begin();
    for (; i != mBranchTable.end(); ++i) {
        // avoid local temporary labels
        if (i->second->isTemporary())
            continue;

        branches.insert(i->first);
    }
}


BranchPtr DatabaseImp::createBranch(const std::string &newBranchName,
                          const std::string &originBranch) {
    // make sure user is not asking for an illegal name (like "main" or ".mike")
    {
        std::string nameViolation;
        if (!FileNamer::ValidateLabelName(newBranchName, nameViolation)) {
            throw cor::Exception("CreateBranch -- branch name '%s' is invalid: %s", newBranchName.c_str(),
                                 nameViolation.c_str());
        }
    }

    cor::ObjectLocker ol(mLabelMutex, "DB " + getLiteral() + " CreateBranch");

    // if a branch of this name already exists, return that
    {
        BranchTable::iterator i = mBranchTable.find(newBranchName);
        if (i != mBranchTable.end())
            return i->second;
    }

    BranchImpPtr origin = getBranchImp(originBranch);
    if (!origin)
        throw cor::Exception("CreateBranch -- no such origin '%s'", originBranch.c_str());

    BranchImpPtr r = std::shared_ptr<BranchImp>(new BranchImp(*this, newBranchName, ePublic));
    r->moveHead(origin->getHead()->GetTableAddress().GetVersion());

    addBranch(r);
    r->persist();

    return r;
}


BranchPtr DatabaseImp::createBranchAtVersion(const std::string &newBranchName,
                                   const Version &version) {
    DEBUG_LOCAL("DatabaseImp::CreateBranchAtVersion() -- %s at %s\n", newBranchName.c_str(),
                version.GetLiteral().c_str());
    cor::ObjectLocker ol(mLabelMutex, "DB " + getLiteral() + " CreateBranch");

    BranchImpPtr r;

    BranchTable::iterator i = mBranchTable.find(newBranchName);
    if (i != mBranchTable.end()) {
        r = i->second;
    } else // new branch
    {
        // make sure user is not asking for an illegal name (like "main" or ".mike")
        std::string nameViolation;
        if (!FileNamer::ValidateLabelName(newBranchName, nameViolation)) {
            throw cor::Exception("CreateBranchAtVersion -- branch name '%s' is invalid: %s", newBranchName.c_str(),
                                 nameViolation.c_str());
        }

        r = std::shared_ptr<BranchImp>(new BranchImp(*this, newBranchName, ePublic));
        addBranch(r);
    }

    r->moveHead(version);
    r->persist();

    return r;
}


BranchPtr DatabaseImp::createBranchFromTag(const std::string &newBranchName,
                                 const std::string &tagName) {
    // make sure user is not asking for an illegal name (like "main" or ".mike")
    {
        std::string nameViolation;
        if (!FileNamer::ValidateLabelName(newBranchName, nameViolation)) {
            throw cor::Exception("CreateBranch -- branch name '%s' is invalid: %s", newBranchName.c_str(),
                                 nameViolation.c_str());
        }
    }

    cor::ObjectLocker ol(mLabelMutex, "DB " + getLiteral() + " CreateBranchFromTag");

    // if a branch of this name already exists, return that
    {
        BranchTable::iterator i = mBranchTable.find(newBranchName);
        if (i != mBranchTable.end())
            return i->second;
    }

    TagImpPtr origin = getTagImp(tagName);
    if (!origin)
        throw cor::Exception("CreateBranch -- no such tag '%s'", tagName.c_str());

    BranchImpPtr r = std::shared_ptr<BranchImp>(new BranchImp(*this, newBranchName, ePublic));
    r->moveHead(origin->GetVersion());
    addBranch(r);

    return r;
}


bool DatabaseImp::deleteBranch(const std::string &branchName) {
    cor::ObjectLocker rl(mLabelMutex, "DB " + getLiteral() + " DeleteBranch");

    // delete of main branch is not allowed
    if (branchName == MetaKey::MainBranch())
        throw cor::Exception("main branch cannot be deleted");

    // check for existing tag
    // (this can't be const_iterator for pre C++11)
    BranchTable::iterator i = mBranchTable.find(branchName);
    if (i == mBranchTable.end()) {
        DEBUG_LOCAL("DatabaseImp::DeleteBranch database %s -- branch %s not found\n",
                    getLiteral().c_str(),
                    branchName.c_str());
        return false;
    }

    //printf("0x%lx DeleteBranch -- erasing branch %s, this = 0x%lx\n", cor::Thread::Self(), branchName.c_str(), (unsigned long)this);
    i->second->remove();
    mBranchTable.erase(i);

    //printf("DatabaseImp::DeleteBranch branch %s deleted\n", branchName.c_str());
    return true;
}


CopyStats DatabaseImp::trimBranches(const std::set<std::string> &branches) {
    DEBUG_LOCAL("DatabaseImp::trimBranches database %s\n", getLiteral().c_str());

    cor::ObjectLocker rl(mLabelMutex, "DB " + getLiteral() + " trimBranches");

    // iterate branches
    BranchTable::iterator i = mBranchTable.begin();

    CopyStats r;
    while (i != mBranchTable.end()) {
        // if non-temporary tag does not exist in other branch
        if (!i->second->isTemporary() && (branches.find(i->first) == branches.end())) {
            // must advance iterator prior to erase with post-increment; pre C++11,
            // no iterator is returned by 'erase'
            BranchTable::iterator ic = i++;
            ic->second->remove();
            mBranchTable.erase(ic);
            r.mBranchesRemoved++;
        } else {
            i++;
        }
    }

    return r;
}


void DatabaseImp::createNew(const nabu::UtcTimeScheme &timeScheme) {
    DEBUG_LOCAL("DatabaseImp::CreateNew() -- creating new database at root %s\n", mFileNamer.GetRoot().c_str());

    if (!tryCreateNew(timeScheme))
        throw cor::Exception("Database appears to already exist");
}


bool DatabaseImp::tryCreateNew(const nabu::UtcTimeScheme &timeScheme, muuid::uuid fingerprint) {
    DEBUG_LOCAL("DatabaseImp::TryCreateNew() -- trying to create a new database at root %s\n",
                mFileNamer.GetRoot().c_str());

    try {
        Config cfg(mFileNamer.GetRoot());
        if (cfg.exists())
            return false;

        if (fingerprint.is_nil())
            mFingerprint = muuid::uuid::random();
        else
            mFingerprint = fingerprint;

        cfg.create(timeScheme, mFingerprint);

        initialize();

        BranchImpPtr main = BranchImpPtr(new BranchImp(*this, MetaKey::MainBranch(), ePublic));
        addBranch(main);

        // this creates an empty root table file, and the symlink to it
        getMainBranch()->commit(ColumnId(), std::map<TimePath, Garbage::Entry>(), cor::TimeRange());
    } catch (cor::Exception &err) {
        err.setWhat("DatabaseImp::CreateNew -- %s", err.what());
        throw err;
    }

    return true;
}


void DatabaseImp::clone(const DatabasePtr remote) {
    DEBUG_LOCAL("DatabaseImp::Clone() -- cloning new database at root directory %s from %s\n",
                mFileNamer.GetRoot().c_str(),
                remote->getUrl().getLiteral().c_str());

    try {
        if (exists())
            throw cor::Exception("DatabaseImp::Clone -- database %s already exists\n", mFileNamer.GetRoot().c_str());

        // get fingerprint
        muuid::uuid fingerprint;
        fingerprint.set(remote->getFingerprint().string());

        // get time periods
        std::vector<unsigned int> timePeriods = remote->getPeriods();
        UtcTimeScheme timeScheme(timePeriods);

        tryCreateNew(timeScheme, fingerprint);
    } catch (cor::Exception &err) {
        err.setWhat("DatabaseImp::Clone -- %s", err.what());
        throw err;
    }
}


void DatabaseImp::initialize() {
    DEBUG_LOCAL("DatabaseImp::Initialize%s\n", "");

    // ignore if already initialized
    if (isInitialized())
        return;

    Config cfg(getFileNamer().GetRoot());
    cfg.parse();

    mTimeScheme = cfg.getTimeScheme();
    mFingerprint = cfg.getFingerprint();

    cor::ObjectLocker ol(mLabelMutex, "Initialize");

    initializeBranches();
    initializeTags();
}


void DatabaseImp::setCacheLimit(int entries) {
    DEBUG_LOCAL("DatabaseImp::SetCacheLimit() -- cache limit was %ld, now %d\n",
                Cache::get().getLimit(),
                entries);
    Cache::get().setLimit(entries);
}


bool DatabaseImp::exists() {
    try {
        Config cfg(getFileNamer().GetRoot());
        cfg.parse();
        return true;
    } catch (...) {
        return false;
    }
}


AccessPtr DatabaseImp::createAccess(const std::string &branchName,
                          const cor::TimeRange &timeRangeIn,
                          AccessType type) {
    DEBUG_LOCAL("DatabaseImp::CreateAccess %s on branch %s\n", timeRangeIn.print().c_str(), branchName.c_str());

    verifyInitialized();

    AccessPtr newAccess;

    BranchImpPtr branch = getBranchImp(branchName);
    if (branch) {
        cor::TimeRange timeRange = timeRangeIn;

        // this will throw if tag does not exist
        newAccess.reset(new AccessImp(branch,
                                      muuid::uuid::random(),
                                      type,
                                      timeRange));
        //printf("DatabaseImp::CreateAccess %s on tag '%s'\n", newAccess->GetHandle().string().c_str(), tagName.c_str());
    } else {
        printf("Could not create access at branch '%s': branch not found\n", branchName.c_str());
    }

    return newAccess;
}


AccessPtr DatabaseImp::createInternalAccess(const std::string &branchName) {
    DEBUG_LOCAL("DatabaseImp::CreateInternalAccess on branch %s\n", branchName.c_str());

    verifyInitialized();

    AccessPtr newAccess;

    BranchImpPtr branch = getBranchImp(branchName);
    if (branch) {
        newAccess.reset(new AccessImp(branch,
                                      muuid::uuid::random()));
    } else {
        printf("Could not create internal access of branch '%s': branch not found\n", branchName.c_str());
    }

    return newAccess;
}


AccessPtr DatabaseImp::createTagAccess(const std::string &tagName,
                             const cor::TimeRange &timeRangeIn) {
    DEBUG_LOCAL("DatabaseImp::CreateTagAccess %s tag '%s'\n", timeRangeIn.print().c_str(), tagName.c_str());

    verifyInitialized();

    AccessPtr newAccess;

    TagImpPtr tag = getTagImp(tagName);
    if (tag) {
        cor::TimeRange timeRange = timeRangeIn;

        // this will throw if tag does not exist
        try {
            newAccess.reset(new AccessImp(tag,
                                          muuid::uuid::random(),
                                          timeRange));
            //printf("DatabaseImp::CreateAccess %s on tag '%s'\n", newAccess->GetHandle().string().c_str(), tagName.c_str());
        } catch (const cor::Exception &err) {
            // this exception can be expected when trying to manipulate a tag which may
            // or may not be in the branch. Testing for existence of the tag before gaining
            // an Access is non-atomic and unsafe. So this execution path is sort of the
            // trylock() on tags.
            printf("Could not create access at tag '%s': %s\n", tagName.c_str(), err.what());
        }
    } else {
        printf("Could not create access at tag '%s': tag not found\n", tagName.c_str());
    }

    return newAccess;
}


void DatabaseImp::writeFile(const std::vector<unsigned char> &buffer,
                       const TableAddress &tableAddress,
                       FileType fileType) {
    std::string destinationFile = getFileNamer().NameOf(tableAddress, fileType);

    cor::filesystem::makePath(destinationFile);
    cor::File file(destinationFile, O_WRONLY | O_CREAT | O_TRUNC);
    file.writeAll((const char *) buffer.data(), buffer.size());
}


void DatabaseImp::readFile(std::vector<unsigned char> &data,
                      const TableAddress &tableAddress,
                      FileType fileType) const {
    DEBUG_LOCAL("DatabaseImp::ReadFile() -- reading %s (%s)\n",
                tableAddress.GetLiteral().c_str(),
                FileTypeToString(fileType).c_str());
    std::string sourceFile = getFileNamer().NameOf(tableAddress, fileType);

    cor::File file(sourceFile, O_RDONLY);
    data.resize(file.size());
    file.read((char *) data.data(), data.size());
}


bool DatabaseImp::getMetadata(MetaDataMap metaDataMap, const TableAddress &ta) const {
    std::string fn = getFileNamer().NameOf(ta, FileType::eMetaData);

    if (!cor::filesystem::isOrdinaryFile(fn)) {
        DEBUG_LOCAL("-------------------- Metadata %s : no file '%s'\n", ta.GetTimePath().GetLiteral().c_str(),
                    fn.c_str());
        return false;
    }

    metaDataMap->Load(fn);
    return true;
}


void DatabaseImp::persistMetadata(MetaDataMap metaDataMap, const TableAddress &ta) const {
    std::string fn = getFileNamer().NameOf(ta, FileType::eMetaData);

    metaDataMap->Persist(fn);
}


// nftw (Not Fully Thread Worthy?) does not have any private data scheme,
// so this thread local storage is used to allow multiple threads to use
// this callback at once. Set these pointers before invoking ntfw below.
// (reference: https://gcc.gnu.org/onlinedocs/gcc/Thread-Local.html)
static __thread DatabaseImp *nftwDataBase = NULL;
static __thread AsyncStatus *nftwData = NULL;


int countFileNode(const char *fp, const struct stat *info,
              const int typeflag, struct FTW *pathinfo) {
    if (typeflag == FTW_F) {
        nftwData->totalInc(1); // +=1
    }

    return 0;
}


void DatabaseImp::waitForGarbageEmpty() {
    getGarbage().WaitUntilEmpty();
}


int handleFileNode(const char *fp, const struct stat *info,
               const int typeflag, struct FTW *pathinfo) {
    std::vector<std::string> v;
    std::string filePath(cor::filesystem::canonicalPath(fp, v));

    if (typeflag == FTW_F) {
        // turn filename into a node address
        TableAddress ta;
        FileType type;

        if (nftwDataBase->getFileNamer().Parse(filePath, ta, type) && (type != FileType::eJournal)) {
            //printf(" %s = %s (%s)\n", filePath.c_str(), ta.GetLiteral().c_str(), FileNamer::Extension(type).c_str());
            if (!nftwDataBase->versionInUse(ta)) {
                bool b = cor::filesystem::exists(filePath);
                if (b) {
                    printf("Orphan: %s\n", filePath.c_str());
                    cor::filesystem::remove(filePath);
                    nftwData->countInc(1);
                }
            }
        } else {
            // this is expected for .nabu/instanc.cfg, etc.
            //printf(" %s is not a node file\n", fp);
        }
        nftwData->processedInc(1); // += 1
    } else if (typeflag == FTW_D || typeflag == FTW_DNR || typeflag == FTW_DP) {
        int r = rmdir(filePath.c_str());
        if (r == 0) {
            //printf("Removed empty directory %s\n", filePath.c_str());
        } else {
            if ((errno != ENOTEMPTY) && (errno != EEXIST)) {
                cor::ErrException err("Error deleting directory '%s' :", filePath.c_str());
                printf("%s\n", err.what());
            }
        }
    }

    return 0;
}


int updateFileNode(const char *fp, const struct stat *info,
               const int typeflag, struct FTW *pathinfo) {
    std::vector<std::string> v;
    std::string filePath(cor::filesystem::canonicalPath(fp, v));

    if (typeflag == FTW_F) {
        // turn filename into a node address
        TableAddress ta;
        FileType type;
        printf("%s\n", filePath.c_str());

        if (nftwDataBase->getFileNamer().Parse(filePath, ta, type) && (type != FileType::eJournal)) {
            std::string s = nftwDataBase->getFileNamer().NameOf(ta, type);
            if (s != filePath) {
                cor::File source(filePath, O_RDWR);
                printf("    ->  %s\n", s.c_str());
                source.copyTo(s);
                source.remove();
                nftwData->countInc(1);

                if (type == FileType::eMetaData) {
                    // XXX this assumes Chunk type files; roots done manually, or need
                    // to autodetect the type somehow
                    {
                        nabu::MetaDataMap meta(new nabu::MetaDataMapImp(nabu::MetaKey::eChunk));
                        try {
                            meta->LoadPermissive(s);
                            meta->Persist(s);
                        } catch (const cor::Exception &err) {
                            printf("Could not update %s: %s\n", filePath.c_str(), err.what());
                        }
                    }
                }
            }
        } else {
            // this is expected for .nabu/instanc.cfg, etc.
            printf("    not a node file\n");
        }
        nftwData->processedInc(1); // += 1
    } else {
        // directory, etc... don't care
        //if (typeflag == FTW_D || typeflag == FTW_DP)
        //    printf(" %s/\n", filePath.c_str());
    }

    return 0;
}


const int maxNumberOpenFds = 15;

/** class cleanOrphansThread
 *
 * asynchronously cleans all orphans
 *
 */
class cleanOrphansThread : public cor::Thread {
public:
    cleanOrphansThread(DatabaseImp &database, AsyncStatus &orphanData) : cor::Thread("cleanOrphansThread"),
                                                                         mDataBase(database),
                                                                         mAsyncData(orphanData) {
    }


    ~cleanOrphansThread() {
    }


    void threadFunction() {
        nftwDataBase = &mDataBase;
        nftwData = &mAsyncData;

        try {
            // depth-first so that directories are emptied prior to trying to remove
            // the directory itself
            nftw(mDataBase.getFileNamer().GetRoot().c_str(),
                 handleFileNode,
                 maxNumberOpenFds,
                 FTW_PHYS | FTW_DEPTH);
        } catch (const cor::Exception &err) {
            printf("\nError cleaning orphans: %s\n", err.what());
        }

        mAsyncData.setRunning(false);
    }


    DatabaseImp &mDataBase;
    AsyncStatus &mAsyncData;
};


void DatabaseImp::cleanOrphans() {
    DEBUG_LOCAL("DatabaseImp::cleanOrphans%s\n", "");

    if (mAsyncData.setRunning(true)) {
        throw cor::Exception("Operation is already in progress");
    }

    // DEFENSIVE
    if (!isInitialized()) {
        mAsyncData.setRunning(false);
        throw cor::Exception("DatabaseImp is not initialized");
    }

    try {
        // general algorithm:
        //   walk root directory
        //   parse each file into an address if possible, skip otherwise
        //   check the database to see if that address is in use
        //   delete the file if it is not

        // first, quickly count the number of files
        mAsyncData.total(0);
        mAsyncData.processed(0);
        nftwData = &mAsyncData;
        nftw(getFileNamer().GetRoot().c_str(), countFileNode, maxNumberOpenFds, FTW_PHYS);

        // now iterate all files and delete them
        mAsyncData.count(0);
        cleanOrphansThread *coThread = new cleanOrphansThread(*this, mAsyncData);
        coThread->startDetached();
    } catch (cor::Exception &err) {
        err.setWhat("DatabaseImp::cleanOrphans() -- %s", err.what());
        mAsyncData.setRunning(false);
        throw err;
    }
}


AsyncStatus DatabaseImp::cleanOrphans(std::ostream &os) {
    nabu::AsyncStatus status;
    cleanOrphans();
    while (true) {
        double p = percentDoneAsynchronous(status);
        //fprintf(stderr, "\r%d%% of %ld", (int)(p), status.Total());
        os << "\r" << (int) p << "% of " << status.total() << std::flush;

        if (p >= 100) {
            os << std::endl;
            break;
        }

        usleep(250000);
    }
    os << "Found " << status.count() << " orphans in " << status.total() << " total files" << std::endl;

    return status;
}


double DatabaseImp::percentDoneAsynchronous(AsyncStatus &stats) {
    if (mAsyncData.total() == 0)
        return 100;

    stats = mAsyncData;

    // DEFENSIVE -- avoid divide-by-zero
    if (stats.total() == 0)
        return 100.0;

    return (double) stats.processed() * 100.0 / (double) stats.total();
}


/** class countMissingThread
 *
 * asynchronously counts all missing files
 *
 */
class countMissingThread : public cor::Thread {
public:
    countMissingThread(DatabaseImp &database) : cor::Thread("countMissingThread"),
                                                mDataBase(database) {
    }


    ~countMissingThread() {
    }


    void threadFunction() {
        try {
            mDataBase.doCountMissing();
        } catch (const cor::Exception &err) {
            printf("Error counting missing files: %s\n", err.what());
        }
    }


    DatabaseImp &mDataBase;
};


void
DatabaseImp::countMissing() {
    if (mAsyncData.setRunning(true)) {
        throw cor::Exception("Operation is already in progress");
    }

    verifyInitialized();

    // zero out existing results
    mAsyncData.processed(0);
    mAsyncData.count(0);

    // count the total nodes
    size_t total = 0;
    {
        cor::ObjectLocker ol(mLabelMutex, "countMissing");

        // tags
        {
            TagImpTable::const_iterator i = mTagImpTable.begin();
            for (; i != mTagImpTable.end(); ++i) {
                total += i->second->getHead()->TotalSize(*this);
            }
        }

        // branches
        {
            BranchTable::const_iterator i = mBranchTable.begin();
            for (; i != mBranchTable.end(); ++i) {
                total += i->second->getHead()->TotalSize(*this);
            }
        }
    }
    mAsyncData.total(total);

    // spawn a thread to test all nodes
    countMissingThread *thread = new countMissingThread(*this);
    thread->startDetached();
}


AsyncStatus DatabaseImp::countMissing(std::ostream &os) {
    nabu::AsyncStatus status;
    countMissing();
    while (true) {
        double p = percentDoneAsynchronous(status);
        //fprintf(stderr, "\r%d%% of %ld", (int)(p), status.Total());
        os << "\r" << (int) p << "% of " << status.total() << std::flush;

        if (p >= 100) {
            os << std::endl;
            break;
        }

        usleep(250000);
    }
    os << "Found " << status.count() << " missing files in " << status.total() << " total files" << std::endl;

    return status;
}


void DatabaseImp::doCountMissing() {
    DEBUG_LOCAL("DatabaseImp::doCountMissing() -- %s\n", getFileNamer().GetRoot().c_str());

    try {
        cor::ObjectLocker rl(mLabelMutex, "DB " + getLiteral() + " countMissing");

        // check tags
        {
            TagImpTable::const_iterator i = mTagImpTable.begin();
            for (; i != mTagImpTable.end(); i++) {
                MetaDataTable tag = getTagMetaData(i->first);

                tag->RootcountMissing(*this, mAsyncData);
            }
        }

        // check branches
        {
            BranchTable::const_iterator i = mBranchTable.begin();
            for (; i != mBranchTable.end(); i++) {
                i->second->countMissing(mAsyncData);
            }
        }
        mAsyncData.setRunning(false);
    } catch (cor::Exception &err) {
        err.setWhat("Error initializing branches: %s\n", err.what());
        mAsyncData.setRunning(false);
        throw err;
    }
}


/** class UpdateFilesThread
 *
 *  asynchronously updates filenames of all files
 *
 */
class UpdateFilesThread : public cor::Thread {
public:
    UpdateFilesThread(DatabaseImp &database, AsyncStatus &orphanData) : cor::Thread("UpdateFilesThread"),
                                                                        mDataBase(database),
                                                                        mAsyncData(orphanData) {
    }


    ~UpdateFilesThread() {
    }


    void threadFunction() {
        nftwDataBase = &mDataBase;
        nftwData = &mAsyncData;

        nftw(mDataBase.getFileNamer().GetRoot().c_str(), updateFileNode, maxNumberOpenFds, FTW_PHYS);

        mAsyncData.setRunning(false);
    }


    DatabaseImp &mDataBase;
    AsyncStatus &mAsyncData;
};


void DatabaseImp::updateFiles() {
    if (mAsyncData.setRunning(true)) {
        throw cor::Exception("Operation is already in progress");
    }

    // DEFENSIVE
    verifyInitialized();

    // zero out existing results
    mAsyncData.processed(0);
    mAsyncData.count(0);

    // first, quickly count the number of files
    mAsyncData.total(0);
    mAsyncData.processed(0);
    nftwData = &mAsyncData;
    nftw(getFileNamer().GetRoot().c_str(), countFileNode, maxNumberOpenFds, FTW_PHYS);

    // now iterate all files and delete them
    mAsyncData.count(0);
    mAsyncData.processed(0);

    // spawn a thread to test all nodes
    UpdateFilesThread *thread = new UpdateFilesThread(*this, mAsyncData);
    thread->startDetached();
}


TimePath DatabaseImp::getPath(const cor::Time &in) {
    return mTimeScheme.GetPath(in);
}


cor::TimeRange DatabaseImp::getTime(const TimePath &in) {
    return mTimeScheme.GetTime(in);
}


void DatabaseImp::flushJournals() {
    //DEBUG_LOCAL("DatabaseImp::FlushJournals()%s\n","");

    // ignore if database is not initialized
    if (!isInitialized())
        return;

    cor::ObjectLocker rl(mLabelMutex, "DB " + getLiteral() + " FlushJournals");

    BranchTable::const_iterator i = mBranchTable.begin();
    if (i == mBranchTable.end())
        i->second->flushJournals();
}


size_t DatabaseImp::deleteRoot(const TableAddress &rootAddress) {
    DEBUG_LOCAL("DatabaseImp::DeleteRoot() %s\n", rootAddress.GetLiteral().c_str());

    verifyInitialized();

    if (!rootAddress.IsRoot()) {
        throw cor::Exception("DatabaseImp::DeleteRoot() -- '%s' is not a root\n", rootAddress.GetLiteral().c_str());
    }

    // check the root itself
    if (versionInUse(rootAddress))
        return 0;

    MetaDataTable root = Cache::get().at(*this, rootAddress);

    size_t r = 0;
    if (root) {
        r += root->DeleteUnused(*this);
        std::string s = mFileNamer.NameOf(root->GetTableAddress(), FileType::eMetaData);
        //printf("deleting '%s'\n", s.c_str());
        r += cor::filesystem::remove(s);
        Cache::get().remove(root);
    }
    return r;
}


CopyStats DatabaseImp::pull(const DatabasePtr remote, const std::string &label) {
    DEBUG_LOCAL("DatabaseImp::pull() -- pulling label %s on %s from %s\n",
                label.c_str(),
                getLiteral().c_str(),
                remote->getLiteral().c_str());

    verifyInitialized();

    // check the fingerprint on destination to verify it is related
    if (remote->getFingerprint() != getFingerprint()) {
        throw cor::Exception("DatabaseImp::pull() -- The remote database at %s is not related to %s",
                             remote->getUrl().getLiteral().c_str(),
                             getLiteral().c_str());
    }

    // Data Integrity During Push and Pull
    //
    // If there are modifications to the head of the branch on either end of the
    // synchronization action, a race condition exists that will cause one of
    // the competing transactions to "lose", the result of which is a social
    // problem. However, there is the danger of having an expected file not
    // exist at the end of the synch, which is database corruption. The
    // source of this danger is that one side is comparing its tree of (meta)data
    // against the other, and will skip a node as already synchronized just
    // before the competing operation deletes it through a local write.
    //
    // The source of the synch operation can be stabilized by a tag, or snapshot.
    //
    // The destination can't work this way. Consider a destination branch with one
    // tag. Some files on head are referenced by this tag, others are unique to the
    // tag. An incoming new tag will have its own mix of unique files as well as
    // some shared by the existing local tag.
    // Deleting the local tag can drop the final reference of some of the shared
    // files even as the incoming tag is being created; the result is that the new
    // tag references deleted data. Once the incoming tag is completely in place,
    // garbage collection will have the correct reference count for all data and
    // the danger is past.
    //
    // The solution to this is to disable garbage collection until the synch action
    // has completed.

    AccessPtr destinationAccess = createAccess(
        MetaKey::MainBranch(), // doesn't matter which branch
        cor::TimeRange(cor::Time::negativeInf(), cor::Time::negativeInf()),
        eWrite
    );
    destinationAccess->disableGarbageCollection();

    CopyStats n;
    {
        cor::ContextScope cs("pull");

        cor::ObjectLocker ol(mLabelMutex, "pull");

        // get branch at given label
        {
            auto [isNew, remoteBranch] = remote->getBranch(label);
            if (remoteBranch) {
                n += syncBranch(label, remote.get(), this, ePull);
            }
        }

        // get tag at given label
        {
            TagPtr remoteTag = remote->getTag(label);
            if (remoteTag) {
                MetaDataTable rootOfSync = remoteTag->getHead();
                n += rootOfSync->RootPullUniqueNodes(*remote, *this);

                auto [isNew, newTag] = createTagAtVersion(label, remoteTag->GetVersion(), false); // not internal
                n.mTagsAdded += isNew;
            }
        }
    }

    return n;
}


CopyStats DatabaseImp::pullAll(const DatabasePtr remote, bool trim) {
    DEBUG_LOCAL("DatabaseImp::pullAll() -- pulling %s from %s%s\n",
                getLiteral().c_str(),
                remote->getLiteral().c_str(),
                trim ? " (trimming)" : "");

    verifyInitialized();

    // check the fingerprint on destination to verify it is related
    if (remote->getFingerprint() != getFingerprint()) {
        throw cor::Exception("DatabaseImp::pull() -- The remote database at %s is not related to %s",
                             remote->getUrl().getLiteral().c_str(),
                             getLiteral().c_str());
    }

    // Data Integrity During Push and Pull
    //
    // If there are modifications to the head of the branch on either end of the
    // synchronization action, a race condition exists that will cause one of
    // the competing transactions to "lose", the result of which is a social
    // problem. However, there is the danger of having an expected file not
    // exist at the end of the synch, which is database corruption. The
    // source of this danger is that one side is comparing its tree of (meta)data
    // against the other, and will skip a node as already synchronized just
    // before the competing operation deletes it through a local write.
    //
    // The source of the synch operation can be stabilized by a tag, or snapshot.
    //
    // The destination can't work this way. Consider a destination branch with one
    // tag. Some files on head are referenced by this tag, others are unique to the
    // tag. An incoming new tag will have its own mix of unique files as well as
    // some shared by the existing local tag.
    // Deleting the local tag can drop the final reference of some of the shared
    // files even as the incoming tag is being created; the result is that the new
    // tag references deleted data. Once the incoming tag is completely in place,
    // garbage collection will have the correct reference count for all data and
    // the danger is past.
    //
    // The solution to this is to disable garbage collection until the synch action
    // has completed.

    AccessPtr destinationAccess = createAccess(
        MetaKey::MainBranch(), // doesn't matter which branch
        cor::TimeRange(cor::Time::negativeInf(), cor::Time::negativeInf()),
        eWrite
    );
    destinationAccess->disableGarbageCollection();

    CopyStats n;
    {
        cor::ContextScope cs("pullAll");

        cor::ObjectLocker ol(mLabelMutex, "pullAll");

        // ---- branches
        {
            std::set<std::string> sourceBranches;
            remote->getBranches(sourceBranches);
            std::set<std::string>::iterator i = sourceBranches.begin();
            for (; i != sourceBranches.end(); i++) {
                const std::string &branchName = *i;
                n += syncBranch(branchName, remote.get(), this, ePull);
            }
            if (trim) {
                // remove all branches at destination (here) that are not at source (remote)
                n += trimBranches(sourceBranches);
            }
        }

        // ---- tags
        {
            std::set<std::string> sourceTags;
            remote->getTags(sourceTags);
            std::set<std::string>::iterator i = sourceTags.begin();
            for (; i != sourceTags.end(); i++) {
                const std::string &tagName = *i;

                TagPtr localTag = remote->getTag(tagName);
                if (!localTag) {
                    //printf("0x%lx : Skipping tag %s: it no longer exists\n", cor::Thread::Self(), tagName.c_str());
                    continue;
                }

                MetaDataTable rootOfSync = localTag->getHead();
                n += rootOfSync->RootPullUniqueNodes(*remote, *this);

                auto [isNew, newTag] = createTagAtVersion(tagName, localTag->GetVersion(), false); // not internal
                n.mTagsAdded += isNew;
            }
            if (trim) {
                // remove all tags at destination (here) that are not at source (remote)
                n += trimTags(sourceTags);
            }
        }
    }

    return n;
}


CopyStats DatabaseImp::push(const DatabasePtr remote, const std::string &label) {
    DEBUG_LOCAL("DatabaseImp::push() -- pushing %s on %s to %s\n",
                label.c_str(),
                getLiteral().c_str(),
                remote->getUrl().getLiteral().c_str());

    verifyInitialized();

    // check the fingerprint on destination to verify it is related
    if (remote->getFingerprint() != getFingerprint()) {
        throw cor::Exception("DatabaseImp::push() -- The remote database at %s is not related to %s",
                             remote->getUrl().getLiteral().c_str(),
                             getLiteral().c_str());
    }

    // Data Integrity During Push and Pull
    //
    // If there are modifications to the head of the branch on either end of the
    // synchronization action, a race condition exists that will cause one of
    // the competing transactions to "lose", the result of which is a social
    // problem. However, there is the danger of having an expected file not
    // exist at the end of the synch, which is database corruption. The
    // source of this danger is that one side is comparing its tree of (meta)data
    // against the other, and will skip a node as already synchronized just
    // before the competing operation deletes it through a local write.
    //
    // The source of the synch operation can be stabilized by a tag, or snapshot.
    //
    // The destination can't work this way. Consider a destination branch with one
    // tag. Some files on head are referenced by this tag, others are unique to the
    // tag. An incoming new tag will have its own mix of unique files as well as
    // some shared by the existing local tag.
    // Deleting the local tag can drop the final reference of some of the shared
    // files even as the incoming tag is being created; the result is that the new
    // tag references deleted data. Once the incoming tag is completely in place,
    // garbage collection will have the correct reference count for all data and
    // the danger is past.
    //
    // The solution to this is to disable garbage collection until the synch action
    // has completed.

    AccessPtr destinationAccess = remote->createAccess(
        MetaKey::MainBranch(), // doesn't matter which branch
        cor::TimeRange(cor::Time::negativeInf(), cor::Time::negativeInf()),
        eWrite
    );
    destinationAccess->disableGarbageCollection();

    CopyStats n;

    // branch at given label
    {
        auto [isNew, remoteBranch] = remote->getBranch(label);
        if (remoteBranch) {
            n += syncBranch(label, this, remote.get(), ePush);
        }
    }

    // tag at given label
    try {
        TagImpPtr localTag = mTagImpTable.at(label);
        n += syncTag(localTag, this, remote.get(), ePush);
    } catch (const std::out_of_range &) {
    }

    return n;
}


CopyStats DatabaseImp::pushAll(const DatabasePtr remote, bool trim) {
    DEBUG_LOCAL("DatabaseImp::pushAll() -- pushing %s to %s%s\n",
                getLiteral().c_str(),
                remote->getUrl().getLiteral().c_str(),
                trim ? " (trimming)" : "");

    verifyInitialized();

    // check the fingerprint on destination to verify it is related
    if (remote->getFingerprint() != getFingerprint()) {
        throw cor::Exception("DatabaseImp::pushAll() -- The remote database at %s is not related to %s",
                             remote->getUrl().getLiteral().c_str(),
                             getLiteral().c_str());
    }

    // Data Integrity During Push and Pull
    //
    // If there are modifications to the head of the branch on either end of the
    // synchronization action, a race condition exists that will cause one of
    // the competing transactions to "lose", the result of which is a social
    // problem. However, there is the danger of having an expected file not
    // exist at the end of the synch, which is database corruption. The
    // source of this danger is that one side is comparing its tree of (meta)data
    // against the other, and will skip a node as already synchronized just
    // before the competing operation deletes it through a local write.
    //
    // The source of the synch operation can be stabilized by a tag, or snapshot.
    //
    // The destination can't work this way. Consider a destination branch with one
    // tag. Some files on head are referenced by this tag, others are unique to the
    // tag. An incoming new tag will have its own mix of unique files as well as
    // some shared by the existing local tag.
    // Deleting the local tag can drop the final reference of some of the shared
    // files even as the incoming tag is being created; the result is that the new
    // tag references deleted data. Once the incoming tag is completely in place,
    // garbage collection will have the correct reference count for all data and
    // the danger is past.
    //
    // The solution to this is to disable garbage collection until the synch action
    // has completed.

    AccessPtr destinationAccess = remote->createAccess(
        MetaKey::MainBranch(), // doesn't matter which branch
        cor::TimeRange(cor::Time::negativeInf(), cor::Time::negativeInf()),
        eWrite
    );
    destinationAccess->disableGarbageCollection();

    CopyStats n;

    {
        cor::ContextScope cs("BranchPush");

        cor::ObjectLocker ol(mLabelMutex, "BranchPush");

        for (BranchTable::const_iterator i = mBranchTable.begin(); i != mBranchTable.end(); ++i) {
            n += syncBranch(i->second->getLiteral(), this, remote.get(), ePush);
        }
        // remove all branches at destination (remote) that are not at source (here)
        std::set<std::string> branches;
        getBranches(branches);
        if (trim) {
            n += remote->trimBranches(branches);
        }

        for (TagImpTable::const_iterator i = mTagImpTable.begin(); i != mTagImpTable.end(); ++i) {
            n += syncTag(i->second, this, remote.get(), ePush);
        }
        if (trim) {
            // remove all tags at destination (remote) that are not at source (here)
            std::set<std::string> tags;
            getTags(tags);
            n += remote->trimTags(tags);
        }
    }

    return n;
}


BranchImpPtr DatabaseImp::getMainBranch() {
    cor::ObjectLocker ol(mLabelMutex, "GetMainBranch");
    BranchTable::iterator it = mBranchTable.find(MetaKey::MainBranch());
    if (it != mBranchTable.end())
        return it->second;

    return BranchImpPtr(); // database is not initialized
}


void DatabaseImp::initializeBranches() {
    DEBUG_LOCAL("DatabaseImp::InitializeBranches()%s\n", "");

    try {
        std::string glob = mFileNamer.GetRoot() + "/branches/*.head";
        std::vector<std::string> candidateFiles;

        cor::filesystem::findFilenames(glob, candidateFiles);
        DEBUG_LOCAL("LabelFile::Load() -- Found %ld candidates from search '%s'\n",
                    candidateFiles.size(),
                    glob.c_str());

        cor::ObjectLocker ol(mLabelMutex, "InitializeBranches");

        // get version of each branch
        std::vector<std::string>::iterator ri = candidateFiles.begin();
        while (ri != candidateFiles.end()) {
            try {
                std::string actualFile = cor::filesystem::followSymlink(*ri);

                // parse branch name from symlink
                std::string::size_type lastSlash = ri->find_last_of('/');
                if (lastSlash == std::string::npos) {
                    printf("Malformed branch symlink: %s\n", ri->c_str());
                    continue;
                }
                std::string::size_type lastDot = ri->find_last_of('.');
                if ((lastDot == std::string::npos) || (lastDot < lastSlash)) {
                    printf("Malformed branch symlink: %s\n", ri->c_str());
                    continue;
                }
                std::string branchName = ri->substr(lastSlash + 1, lastDot - lastSlash - 1);
                Version version = FileNamer::ExtractVersion(actualFile);
                //printf("Found branch '%s' at version '%s'\n", branchName.c_str(), version.GetLiteral().c_str());

                BranchImpPtr r = std::shared_ptr<BranchImp>(new BranchImp(*this, branchName, ePublic));
                addBranch(r);
                r->initialize(version);
            } catch (const cor::Exception &err) {
                printf("Database::InitializeBranches() -- error initializing branch '%s' : %s\n", ri->c_str(),
                       err.what());
                ri = candidateFiles.erase(ri);
                continue;
            }

            ri++;
        }

        DEBUG_LOCAL("DatabaseImp::InitializeBranches() -- All branches are initialized%s\n", "");
    } catch (cor::Exception &err) {
        err.setWhat("Error initializing branches: %s\n", err.what());
        throw err;
    }
}


void DatabaseImp::initializeTags() {
    DEBUG_LOCAL("DatabaseImp::InitializeTags()%s\n", "");

    try {
        std::string glob = mFileNamer.GetRoot() + "/snapshots/*.head";
        std::vector<std::string> candidateFiles;

        cor::filesystem::findFilenames(glob, candidateFiles);
        DEBUG_LOCAL("InitializeTags() -- Found %ld candidates from search '%s'\n",
                    candidateFiles.size(),
                    glob.c_str());

        cor::ObjectLocker ol(mLabelMutex, "InitializeTags");

        // get version of each branch
        std::vector<std::string>::iterator ri = candidateFiles.begin();
        while (ri != candidateFiles.end()) {
            try {
                std::string actualFile = cor::filesystem::followSymlink(*ri);

                // parse branch name from symlink
                std::string::size_type lastSlash = ri->find_last_of('/');
                if (lastSlash == std::string::npos) {
                    printf("Malformed tag symlink: %s\n", ri->c_str());
                    continue;
                }
                std::string::size_type lastDot = ri->find_last_of('.');
                if ((lastDot == std::string::npos) || (lastDot < lastSlash)) {
                    printf("Malformed tag symlink: %s\n", ri->c_str());
                    continue;
                }
                std::string tagName = ri->substr(lastSlash + 1, lastDot - lastSlash - 1);
                Version version = FileNamer::ExtractVersion(actualFile);
                //printf("Found tag '%s' at version '%s'\n", tagName.c_str(), version.GetLiteral().c_str());

                TableAddress ta(MetaKey(), TimePath(), version);
                MetaDataTable tagRoot = Cache::get().find(*this, ta);
                if (tagRoot->Empty())
                    printf("WARNING: empty tag '%s' found\n", tagName.c_str());

                TagImpPtr r = std::shared_ptr<TagImp>(new TagImp(this, tagName, version, tagRoot, ePublic));
                addTag(r);
                r->initialize();
            } catch (const cor::Exception &err) {
                printf("Database::InitializeTags() -- error initializing tag '%s' : %s\n", ri->c_str(), err.what());
                ri = candidateFiles.erase(ri);
                continue;
            }

            ri++;
        }

        DEBUG_LOCAL("DatabaseImp::InitializeTags() -- All tags are initialized%s\n", "");
    } catch (cor::Exception &err) {
        err.setWhat("Error initializing tags: %s\n", err.what());
        throw err;
    }
}


MetaDataTable DatabaseImp::getTagMetaData(const std::string &tagName) {
    cor::ObjectLocker rl(mLabelMutex, "DB " + getLiteral() + " GetTagMetaData");

    TagImpTable::const_iterator i = mTagImpTable.find(tagName);
    if (i == mTagImpTable.end())
        return MetaDataTable();

    TableAddress ta(MetaKey(), TimePath(), i->second->GetVersion());
    return Cache::get().find(*this, ta);
}


size_t DatabaseImp::totalNodeCount() {
    cor::ObjectLocker rl(mLabelMutex, "DB " + getLiteral() + " TotalNodeCount");

    size_t count = 0;

    // tags
    {
        TagImpTable::const_iterator i = mTagImpTable.begin();
        for (; i != mTagImpTable.end(); i++) {
            count += getTagMetaData(i->first)->TotalSize(*this);
        }
    }

    // branches
    {
        BranchTable::const_iterator i = mBranchTable.begin();
        for (; i != mBranchTable.end(); i++) {
            count += i->second->totalSize();
        }
    }

    return count;
}


void DatabaseImp::removeTagInternal(TagImp *erasedTag) {
    DEBUG_LOCAL("DatabaseImp::RemoveTagInternal %s\n", erasedTag->GetLiteral().c_str());
    cor::ObjectLocker ol(mLabelMutex, "RemoveTagInternal");

    TagImpSet::iterator i = mTagImpInternalTable.find(erasedTag);
    if (i == mTagImpInternalTable.end())
        throw cor::Exception("DatabaseImp::RemoveTagInternal -- erased tag 0x%x (%s) not found",
                             (unsigned long) erasedTag,
                             erasedTag->GetLiteral().c_str());

    mTagImpInternalTable.erase(i);
}


void DatabaseImp::removeBranchInternal(BranchImp *erasedBranch) {
    DEBUG_LOCAL("DatabaseImp::RemoveBranchInternal %s\n", erasedBranch->getLiteral().c_str());
    cor::ObjectLocker ol(mLabelMutex, "RemoveBranchInternal");

    BranchImpSet::iterator i = mBranchImpInternalTable.find(erasedBranch);
    if (i == mBranchImpInternalTable.end())
        throw cor::Exception("DatabaseImp::RemoveBranchInternal -- erased tag 0x%x (%s) not found",
                             (unsigned long) erasedBranch,
                             erasedBranch->getLiteral().c_str());

    mBranchImpInternalTable.erase(i);
}


void DatabaseImp::addTag(TagImpPtr newTag) {
    DEBUG_LOCAL("DatabaseImp::AddTag %s\n", newTag->GetLiteral().c_str());
    cor::ObjectLocker ol(mLabelMutex, "AddTag");

    mTagImpTable[newTag->GetLiteral()] = newTag;
    mTagImpInternalTable.insert(newTag.get());
}


void DatabaseImp::addBranch(BranchImpPtr newBranch) {
    DEBUG_LOCAL("DatabaseImp::AddBranch %s\n", newBranch->getLiteral().c_str());
    cor::ObjectLocker ol(mLabelMutex, "AddBranch");

    // SANITY
    if (mBranchTable.find(newBranch->getLiteral()) != mBranchTable.end())
        throw nabu::FatalException(mUrl, "DatabaseImp::AddBranch() -- branch %s already exists",
                                   newBranch->getLiteral().c_str());

    mBranchTable[newBranch->getLiteral()] = newBranch;
    mBranchImpInternalTable.insert(newBranch.get());
}


std::pair<bool, BranchPtr> DatabaseImp::getBranch(const std::string &branchName, BranchFlag flag) {
    DEBUG_LOCAL("DatabaseImp::getBranch() -- %s%s\n",
                branchName.c_str(),
                flag == eExists ? "" : " (create)");

    cor::ObjectLocker ol(mLabelMutex, "getBranch");
    BranchPtr r = getBranchImp(branchName);
    if (!r && (flag == eCreate)) {
        return {true, createBranch(branchName)};
    }
    return {false, r};
}


bool DatabaseImp::versionInUse(const TableAddress &nodeAddress) {
    //printf("DatabaseImp::VersionInUse -- %s\n", nodeAddress.GetLiteral().c_str());
    Trace::Printf("%s DatabaseImp::VersionInUse -- %s\n", getLiteral().c_str(), nodeAddress.GetLiteral().c_str());

    cor::ObjectLocker rl(mLabelMutex, "DB " + getLiteral() + " VersionInUse");

    // check branches
    {
        BranchImpSet::const_iterator i = mBranchImpInternalTable.begin();
        for (; i != mBranchImpInternalTable.end(); i++) {
            MetaDataTable head = (*i)->getHead();
            Version v = head->LookupVersion(*this, nodeAddress.GetColumn(), nodeAddress.GetTimePath());
            if (v == nodeAddress.GetVersion()) {
                Trace::Printf("VersionInUse -- address '%s' is used by branch %s\n",
                              nodeAddress.GetLiteral().c_str(),
                              (*i)->getLiteral().c_str());
                return true;
            }
        }
    }

    // check tags
    {
        TagImpSet::const_iterator i = mTagImpInternalTable.begin();
        for (; i != mTagImpInternalTable.end(); i++) {
            MetaDataTable tag = (*i)->getHead();
            Version v = tag->LookupVersion(*this, nodeAddress.GetColumn(), nodeAddress.GetTimePath());
            Trace::Printf("VersionInUse -- tag %s = %s\n", (*i)->GetLiteral().c_str(), v.GetLiteral().c_str());
            Trace::Printf("   %d %d\n", nodeAddress.GetColumn().IsUnknown(), nodeAddress.GetTimePath().Valid());
            if (v == nodeAddress.GetVersion()) {
                Trace::Printf("   in use in tag 0x%x\n", (unsigned long) *i);
                return true;
            }
        }
    }

    // check branches
    {
        BranchTable::const_iterator i = mBranchTable.begin();
        for (; i != mBranchTable.end(); i++) {
            Version v = i->second->getHead()->LookupVersion(*this, nodeAddress.GetColumn(), nodeAddress.GetTimePath());
            if (v == nodeAddress.GetVersion()) {
                Trace::Printf("   in use in branch\n", i->first.c_str());
                return true;
            }
        }
    }

    // not in use
    Trace::Printf("   not in use\n");
    Trace::Printf("   nodeAddress.v = %s\n",
                  nodeAddress.GetVersion().GetLiteral().c_str());
    return false;
}


void DatabaseImp::getUnusedVersions(const TableAddress &ta, MetaDataMap diffs) {
    DEBUG_LOCAL("DatabaseImp::GetUnusedVersions -- %s\n", ta.GetLiteral().c_str());
    Trace::Printf("%s DatabaseImp::GetUnusedVersions\n", getLiteral().c_str());

    cor::ObjectLocker rl(mLabelMutex, "DB " + getLiteral() + " GetUnusedVersions");

    MetaDataMapImp::iterator j = diffs->begin();

    while (j != diffs->end()) {
        TableAddress nodeAddress(ta.GetColumn(), j->second.mPath, j->second.mVersion);

        // check branches
        BranchImpSet::const_iterator i = mBranchImpInternalTable.begin();
        for (; i != mBranchImpInternalTable.end(); i++) {
            MetaDataTable head = (*i)->getHead();
            Version v = head->LookupVersion(*this, nodeAddress.GetColumn(), nodeAddress.GetTimePath());
            if (v == nodeAddress.GetVersion()) {
                Trace::Printf("GetUnusedVersions -- address '%s' is used by Head\n", nodeAddress.GetLiteral().c_str());
                // stay compatible with pre C++11
                MetaDataMapImp::iterator jc = j++;
                diffs->erase(jc);
                break;
            }
        }
        // early exit means entry was found
        if (i != mBranchImpInternalTable.end())
            continue;

        // check tags
        {
            TagImpSet::const_iterator i = mTagImpInternalTable.begin();
            for (; i != mTagImpInternalTable.end(); i++) {
                MetaDataTable tag = (*i)->getHead();

                Version v = tag->LookupVersion(*this, nodeAddress.GetColumn(), nodeAddress.GetTimePath());
                Trace::Printf("GetUnusedVersions -- tag %s\n", v.GetLiteral().c_str());
                Trace::Printf("   %d %d\n", nodeAddress.GetColumn().IsUnknown(), nodeAddress.GetTimePath().Valid());
                if (v == nodeAddress.GetVersion()) {
                    Trace::Printf("   in use\n");
                    // stay compatible with pre C++11
                    MetaDataMapImp::iterator jc = j++;
                    diffs->erase(jc);
                    // existence in any tag is sufficient; continue with next entry in outer
                    // loop
                    break;
                }
                Trace::Printf("   not in use\n");
                Trace::Printf("   v = %s\n", v.GetLiteral().c_str());
                Trace::Printf("   nodeAddress.v = %s\n",
                              nodeAddress.GetVersion().GetLiteral().c_str());
            }
            // early exit means entry was found
            if (i != mTagImpInternalTable.end())
                continue;
        }

        Trace::Printf("not in use\n");
        j++;
    }
}


CopyStats DatabaseImp::syncBranch(const std::string &branchName,
                        Database *source,
                        Database *destination,
                        SyncDirection syncDirection) {
    DEBUG_LOCAL("DatabaseImp::SyncBranch() -- source '%s', destination '%s', branch '%s', %s\n",
                source->getLiteral().c_str(),
                destination->getLiteral().c_str(),
                branchName.c_str(),
                syncDirection == ePush ? "Push" : "Pull");

    CopyStats copied;

    // copy head of branch, possibly creating new destination branch in the process
    std::string s = FileNamer::UniqueLabelName();

    auto [trash, sourceTemporaryTag] = source->createTagOfBranchHead(s, branchName, true); // internal
    // internal tags are not counted for creation
    //copied.mTagsAdded += isNew;

    // could not create the tag (because database is empty, for instance)
    if (!sourceTemporaryTag) {
        return copied;
    }

    // find head metadata table of the tag, and have it copy all
    // unique nodes from this
    MetaDataTable rootOfSync = sourceTemporaryTag->getHead();
    if (syncDirection == ePush) {
        try {
            copied += rootOfSync->RootPushUniqueNodes(source->getImp(), *destination);
        } catch (const cor::Exception &err) {
            throw cor::Exception("Error pushing main: %s", err.what());
        }
    } else {
        try {
            copied += rootOfSync->RootPullUniqueNodes(*source, destination->getImp());
        } catch (const cor::Exception &err) {
            throw cor::Exception("Error pulling main: %s", err.what());
        }
    }

    // get the branch, or create it if it does not exist
    auto [isNew, destBranch] = destination->getBranch(branchName, eCreate);
    copied.mBranchesAdded += isNew;
    ColumnTable columnTable(nullptr);
    sourceTemporaryTag->getColumns(columnTable);
    destBranch->setColumns(columnTable);
    destBranch->moveHead(sourceTemporaryTag->GetVersion());
    destBranch->persist();

    source->deleteTag(sourceTemporaryTag->GetLiteral());

    return copied;
}


CopyStats DatabaseImp::syncTag(TagImpPtr tag,
                     Database *source,
                     Database *destination,
                     SyncDirection syncDirection) {
    DEBUG_LOCAL("DatabaseImp::SyncTag() -- source '%s', destination '%s', tag '%s', %s\n",
                source->getLiteral().c_str(),
                destination->getLiteral().c_str(),
                tag->GetLiteral().c_str(),
                syncDirection == ePush ? "Push" : "Pull");

    CopyStats copied;

    std::string tagName = tag->GetLiteral();

    TagPtr localTag = source->getTag(tagName);
    if (!localTag) {
        //printf("0x%lx : Skipping tag %s: it no longer exists\n", cor::Thread::Self(), tagName.c_str());
        return copied;
    }

    /*printf("0x%lx : Syncing tag %s (%s) from %s to %s\n",
        cor::Thread::Self(),
        localTag->GetLiteral().c_str(),
        syncDirection == ePush ? "Push" : "Pull",
        source->GetLiteral().c_str(),
        destination->GetLiteral().c_str());*/

    MetaDataTable rootOfSync = localTag->getHead();

    if (syncDirection == ePush) {
        try {
            copied += rootOfSync->RootPushUniqueNodes(source->getImp(), *destination);
        } catch (const cor::Exception &err) {
            throw cor::Exception("0x%x: Error pushing tag %s: %s", cor::Thread::self(), tagName.c_str(), err.what());
        }
    } else {
        try {
            copied += rootOfSync->RootPullUniqueNodes(*source, destination->getImp());
        } catch (const cor::Exception &err) {
            throw cor::Exception("0x%lx: Error pulling tag %s: %s", cor::Thread::self(), tagName.c_str(), err.what());
        }
    }

    auto [isNew, newTag] = destination->createTagAtVersion(tagName, localTag->GetVersion(), false); // not internal
    copied.mTagsAdded += isNew;
    //printf("tag %s synced to %s\n", tagName.c_str(), destination->GetLiteral().c_str());

    return copied;
}


bool DatabaseImp::isInitialized() const {
    cor::ObjectLocker ol(mLabelMutex, "IsInitialized");
    return mBranchTable.find(MetaKey::MainBranch()) != mBranchTable.end();
}


void DatabaseImp::verifyInitialized() const {
    if (!isInitialized())
        throw cor::Exception("DatabaseImp is not initialized");
}
} //  end namespace
