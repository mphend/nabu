//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//
#include <algorithm>
#include <filesystem>
#include <errno.h>
#include <ftw.h>
#include <unistd.h>
#include <utility>
#include <vector>

#include <mcor/mfile.h>
#include <mcor/mmutex.h>
#include <mcor/strutil.h>
#include <mcor/thread_analysis.h>

#include "access_imp.h"
#include "label_state.h"
#include "cache.h"
#include "config.h"
#include "exception.h"
#include "filenamer.h"
#include "garbage.h"
#include "garbage_intent.h"
#include "crash_point.h"
#include "database_imp.h"
#include "leak_detector.h"
#include "trace.h"

#define DEBUG 0
#define DEBUG_LOCAL(fmt, ...) \
            do { if (DEBUG) fprintf(stderr, fmt, __VA_ARGS__); } while (0)

namespace nabu {


DatabaseImp::DatabaseImp(const std::string &rootDirectory) : Database("file://" + rootDirectory),
                                                             mFileNamer(rootDirectory),
                                                             mGlobalRootMutex("global_root_mutex"),
                                                             mGarbageCollector(*this),
                                                             mCopyIntentMutex("copy_intent_mutex"),
                                                             mCopies(0),
                                                             mLabelTableMutex("label_mutex") {
    DEBUG_LOCAL("DatabaseImp::DatabaseImp() -- root %s\n", rootDirectory.c_str());
    LeakDetector::get().increment("DatabaseImp");
}


// Members are destroyed in the reverse of their order in the class, so
// the label table and its mutex would go before the collector, whose own
// destructor stops its thread; a walk under way meanwhile would use them
// once gone. So the collector is stopped first -- see shutdown().
DatabaseImp::~DatabaseImp() {
    DEBUG_LOCAL("DatabaseImp destructor%s\n", "");

    shutdown();
    LeakDetector::get().decrement("DatabaseImp");
}


// Stops everything that works on this database from another thread,
// while all of it is still here: the collector, and an asynchronous walk
// (cleanOrphans(), countMissing(), updateFiles()), which runs on a
// detached thread and uses the database until it clears the running
// flag. Entries the collector has not dealt with stay in their intents'
// files, for the next startup to queue again.
//
// ~DatabaseImp() calls this, but a subclass's destructor must call it
// first: by the time ~DatabaseImp() runs, the subclass's part is gone,
// and the collector may still be making virtual calls on this object.
// It may be called more than once.
void DatabaseImp::shutdown() {
    try {
        if (mGarbageCollector.isRunning())
            mGarbageCollector.stop();
    } catch (const std::exception &err) {
        printf("DatabaseImp::shutdown() -- stopping the collector: %s\n", err.what());
    }
    while (!mAsyncData.done())
        usleep(1000);
}


void DatabaseImp::getTags(std::set<std::string> &tags) {
    tags.clear();
    cor::ObjectLocker rl(mLabelTableMutex, "DB " + getLiteral() + " getTags");

    LabelStateTable::const_iterator i = mLabelStateTable.begin();
    for (; i != mLabelStateTable.end(); ++i) {
        if (i->second->isBranch())
            continue;
        // avoid local temporary tags
        if (i->second->isTemporary())
            continue;

        tags.insert(i->first);
    }
}


// The live label of this name, or null. eraseLabel() removes a deleted
// label from the table under the same mutex, so any entry found is live.
LabelStatePtr DatabaseImp::findLabelState(const std::string &labelName) {
    cor::ObjectLocker ol(mLabelTableMutex, "DB " + getLiteral() + " findLabelState");
    LabelStateTable::const_iterator i = mLabelStateTable.find(labelName);
    return (i == mLabelStateTable.end()) ? LabelStatePtr() : i->second;
}


// Used by the tag creators both before building a new tag and after
// losing the race to claim its name (claimLabel()). A tag still being
// built by its creator is write-locked, so the open blocks until it is
// finished, and then returns that tag. Null if 'existing' is null, or was
// erased before the open got it (its creation failed, or it was deleted
// straight after) -- a creator that lost the race then reports that, just
// as the winner would.
LabelPtr DatabaseImp::openExistingTag(LabelStatePtr existing,
                                      const Version *requiredVersion,
                                      const char *caller) {
    if (!existing)
        return LabelPtr();
    if (existing->isBranch())
        throw cor::Exception("DatabaseImp::%s -- '%s' is already in use by a branch",
                             caller, existing->getLiteral().c_str());
    if (requiredVersion && (existing->getVersion() != *requiredVersion))
        throw cor::Exception("DatabaseImp::%s -- tag '%s' already exists at different version",
                             caller, existing->getLiteral().c_str());
    return openForRead(existing);
}


// The branch counterpart of openExistingTag(): a branch still being built
// by its creator is write-locked, so the open blocks until it is
// finished. Null if 'existing' is null or was erased before the open got
// it (its creation failed, or it was deleted straight after).
LabelPtr DatabaseImp::openExistingBranch(LabelStatePtr existing, const char *caller) {
    if (!existing)
        return LabelPtr();
    if (!existing->isBranch())
        throw cor::Exception("%s -- '%s' is already in use by a tag", caller, existing->getLiteral().c_str());
    return openForRead(existing);
}


// Builds the tag 'tagName' as 'version' with all data outside 'limits'
// removed. 'limits' is closed, so records exactly at either end stay.
// The data is removed on a temporary branch of this creator's own:
// uniquely named, so concurrent creators never share one, and of type
// eTemporary, so it is never listed or synced. It is tagged, then
// deleted whether or not that succeeded. The tag shares the branch's
// head, but is already registered (by tagHead()) when the branch is
// deleted, so the garbage collector still finds that head in use.
// Returns the tag's creator open, or null if the name was claimed first
// (then in 'existing') or the limited branch is empty. A branch 'origin'
// may move on at any time, so its head is read and copied in one step
// (moveHeadToHeadOf()): a version read from it earlier could be
// collected before the temporary branch's reference to it is durable.
LabelImpPtr DatabaseImp::createLimitedTag(const std::string &tagName,
                                          const Version &version,
                                          LabelState *origin,
                                          bool internal,
                                          const cor::TimeRange &limits,
                                          LabelStatePtr &existing) {
    const std::string tempBranchName = tagName + "_" + FileNamer::uniqueLabelName();

    LabelStatePtr taken;
    LabelImpPtr tempCreator = claimLabel(std::make_shared<LabelState>(*this,
                                                                      tempBranchName,
                                                                      eBranch,
                                                                      eTemporary),
                                         taken);
    if (!tempCreator)
        throw cor::Exception("DatabaseImp::createLimitedTag -- temporary branch name '%s' is in use",
                             tempBranchName.c_str());
    try {
        if (origin)
            tempCreator->getState().moveHeadToHeadOf(*origin);
        else
            tempCreator->getState().moveHead(version);
    } catch (...) {
        abandonCreate(tempCreator);
        throw;
    }
    LabelPtr tempBranch = finishCreate(tempCreator);
    if (!tempBranch)
        throw cor::Exception("DatabaseImp::createLimitedTag -- temporary branch '%s' was deleted during creation",
                             tempBranchName.c_str());

    LabelImpPtr creator;
    try {
        if (!limits.goesToNegativeInfinity())
            eraseRange(tempBranchName, cor::TimeRange(cor::Time::negativeInf(), limits.first() - cor::Time::iota()));
        if (!limits.goesToPositiveInfinity())
            eraseRange(tempBranchName, cor::TimeRange(limits.final() + cor::Time::iota(), cor::Time::positiveInf()));

        creator = tempBranch->getImp().getState().tagHead(tagName, internal, existing);
    } catch (...) {
        deleteTemporaryBranch(tempBranch);
        throw;
    }
    deleteTemporaryBranch(tempBranch);
    return creator;
}


// Writing nothing over a range deletes everything in it, in every column.
void DatabaseImp::eraseRange(const std::string &branchName, const cor::TimeRange &range) {
    AccessPtr access = createAccess(branchName, range, eWrite);
    access->open();
    IOOperationPtr op = access.createIOOperation(range, eIterateForwards);
    if (!op)
        return;
    std::vector<ColumnName> columns;
    access->getColumns(ColumnName(), columns);
    for (const ColumnName &column : columns)
        op->write(column, RecordVector());
    op->commit();
}


// Our own open is released first, since the delete waits for every open
// to close. Nothing else ever opens this branch, so the wait is only for
// accesses of ours that are still closing. A failure is reported but
// not thrown: the tag it was made for is unaffected.
void DatabaseImp::deleteTemporaryBranch(LabelPtr &tempBranch) {
    const std::string name = tempBranch->getLiteral();
    tempBranch.reset();
    try {
        if (!deleteLabel(name, eBranch, 0))
            printf("DatabaseImp::deleteTemporaryBranch -- '%s' not found\n", name.c_str());
    } catch (const std::exception &err) {
        printf("DatabaseImp::deleteTemporaryBranch -- '%s': %s\n", name.c_str(), err.what());
    }
}


// Only a sync may tag a version given by number: nothing else ensures
// the version is still in use, rather than partly deleted already or
// being deleted now. The sync holds the collector's lockout from copying
// the version's files in until the tag is made (see writeFile()).
std::pair<bool, LabelPtr> DatabaseImp::createTagAtVersion(const std::string &tagName,
                                const Version &version,
                                bool internal,
                                const cor::TimeRange &limits) {
    if (!mGarbageCollector.isLocked())
        throw cor::Exception("DatabaseImp::createTagAtVersion() -- '%s' tagged while garbage collection is enabled",
                             tagName.c_str());

    DEBUG_LOCAL("DatabaseImp::createTagAtVersion database %s, branch %s adding %s tag %s (%s)\n",
                getFileNamer().getRoot().c_str(),
                getLiteral().c_str(),
                internal ? "internal" : "permanent",
                tagName.c_str(),
                limits.print().c_str());

    // make sure user is not asking for an illegal tag name (like "main" or ".mike")
    {
        std::string nameViolation;
        if (!FileNamer::validateLabelName(tagName, nameViolation)) {
            throw cor::Exception("createTagAtVersion -- tag name '%s' is invalid: %s", tagName.c_str(),
                                 nameViolation.c_str());
        }
    }

    if (version.invalid())
        throw cor::Exception("DatabaseImp::createTagAtVersion (%s) -- version is invalid", tagName.c_str());

    // an existing tag of this name is returned as is
    if (LabelPtr open = openExistingTag(findLabelState(tagName), &version, "createTagAtVersion"))
        return {false, open};

    // create new tag
    NodeAddress ta(ChunkRow(), version);
    ta.setLayer(AddressResolver::columnHashDepth());
    ta.setKind(AddressKind::eGeneric);
    MetaDataTable tagHead = Cache::get().findAndAssert(*this, ta);

    // corner case; empty database
    if (tagHead->empty()) {
        printf("DatabaseImp::createTagAtVersion() -- ignoring tag of empty database\n");
        return {false, LabelPtr()};
    }

    // the new tag's creator write open -- see openToCreate()
    LabelImpPtr creator;
    // set instead, if a concurrent creator claimed the name first
    LabelStatePtr existing;

    // if this tag is limited in time, remove out-of-bound data -- see
    // createLimitedTag()
    if (!limits.goesToNegativeInfinity() || !limits.goesToPositiveInfinity()) {
        creator = createLimitedTag(tagName, version, nullptr, internal, limits, existing);
        if (!creator && !existing)
            return {false, LabelPtr()};
    } else {
        creator = claimLabel(std::make_shared<LabelState>(*this,
                                                          tagName,
                                                          eTag,
                                                          internal ? eTemporary : ePermanent,
                                                          version),
                             existing);
        persistCreated(creator);
    }

    // lost the race to claim the name: the winner's tag is returned
    if (!creator)
        return {false, openExistingTag(existing, &version, "createTagAtVersion")};

    DEBUG_LOCAL("DatabaseImp::createTagAtVersion tag %s added at version %s\n",
                tagName.c_str(),
                creator->getHead()->getNodeAddress().getVersion().getLiteral().c_str());

    return {true, finishCreate(creator)};
}


std::pair<bool, LabelPtr> DatabaseImp::createTagFromTag(const std::string &tagName,
                              const std::string &sourceTagName,
                              bool internal,
                              const cor::TimeRange &limits) {
    DEBUG_LOCAL("DatabaseImp::CreateTagFromTag database %s, branch %s adding %s tag %s from %s (%s)\n",
                getFileNamer().getRoot().c_str(),
                getLiteral().c_str(),
                internal ? "internal" : "permanent",
                tagName.c_str(),
                sourceTagName.c_str(),
                limits.print().c_str());

    // make sure user is not asking for an illegal tag name (like "main" or ".mike")
    {
        std::string nameViolation;
        if (!FileNamer::validateLabelName(tagName, nameViolation)) {
            throw cor::Exception("CreateTagFromTag -- tag name '%s' is invalid: %s", tagName.c_str(),
                                 nameViolation.c_str());
        }
    }

    LabelPtr sourceTag = getTag(sourceTagName);
    if (!sourceTag)
        throw cor::Exception("CreateTagFromTag() -- no source tag '%s'", sourceTagName.c_str());

    // an existing tag of this name is returned as is
    if (LabelPtr open = openExistingTag(findLabelState(tagName), nullptr, "createTagFromTag"))
        return {false, open};

    // create new tag
    NodeAddress ta(ChunkRow(), sourceTag->getVersion());
    ta.setLayer(AddressResolver::columnHashDepth());
    ta.setKind(AddressKind::eGeneric);
    MetaDataTable tagHead = Cache::get().findAndAssert(*this, ta);

    // corner case; empty database
    if (tagHead->empty()) {
        printf("DatabaseImp::CreateTagFromTag() -- ignoring tag of empty database\n");
        return {false, LabelPtr()};
    }

    // the new tag's creator write open -- see openToCreate()
    LabelImpPtr creator;
    // set instead, if a concurrent creator claimed the name first
    LabelStatePtr existing;

    // if this tag is limited in time, remove out-of-bound data -- see
    // createLimitedTag()
    if (!limits.goesToNegativeInfinity() || !limits.goesToPositiveInfinity()) {
        creator = createLimitedTag(tagName, sourceTag->getVersion(), nullptr, internal, limits, existing);
        if (!creator && !existing)
            return {false, LabelPtr()};
    } else {
        creator = claimLabel(std::make_shared<LabelState>(*this,
                                                          tagName,
                                                          eTag,
                                                          internal ? eTemporary : ePermanent,
                                                          sourceTag->getVersion()),
                             existing);
        persistCreated(creator);
    }

    // lost the race to claim the name: the winner's tag is returned
    if (!creator)
        return {false, openExistingTag(existing, nullptr, "createTagFromTag")};

    DEBUG_LOCAL("DatabaseImp::CreateTagFromTag tag %s added at version %s\n",
                tagName.c_str(),
                creator->getHead()->getNodeAddress().getVersion().getLiteral().c_str());

    return {true, finishCreate(creator)};
}


std::pair<bool, LabelPtr> DatabaseImp::createTagOfBranchHead(const std::string &tagName,
                                   const std::string &branchName,
                                   bool internal,
                                   const cor::TimeRange &limits) {
    DEBUG_LOCAL("DatabaseImp::createTagOfBranchHead database %s, branch %s adding %s tag %s (%s)\n",
                getFileNamer().getRoot().c_str(),
                getLiteral().c_str(),
                internal ? "internal" : "permanent",
                tagName.c_str(),
                limits.print().c_str());

    // make sure user is not asking for an illegal tag name (like "main" or ".mike")
    {
        std::string nameViolation;
        if (!FileNamer::validateLabelName(tagName, nameViolation)) {
            throw cor::Exception("createTagOfBranchHead -- tag name '%s' is invalid: %s", tagName.c_str(),
                                 nameViolation.c_str());
        }
    }


    // an existing tag of this name is returned as is
    if (LabelPtr open = openExistingTag(findLabelState(tagName), nullptr, "createTagOfBranchHead"))
        return {false, open};

    // held open for the rest of this call, so the source branch can't be
    // deleted out from under the tag being made of it
    LabelPtr branchOpen = openLabel(branchName);
    if (!branchOpen || !branchOpen->isBranch()) {
        //printf("DatabaseImp::CreateTagOfBranchHead() -- branch '%s' does not exist\n", branchName.c_str());
        return {false, LabelPtr()};
    }
    LabelStatePtr branch = branchOpen->getImp().getStatePtr();

    // the new tag's creator write open -- see openToCreate()
    LabelImpPtr creator;
    // set instead, if a concurrent creator claimed the name first
    LabelStatePtr existing;

    // if this tag is limited in time, remove out-of-bound data -- see
    // createLimitedTag(). (An empty branch's version is invalid, and
    // gives null, as tagHead() does.)
    if (!limits.goesToNegativeInfinity() || !limits.goesToPositiveInfinity()) {
        if (branch->getVersion().valid())
            creator = createLimitedTag(tagName, Version(), branch.get(), internal, limits, existing);
    } else {
        creator = branch->tagHead(tagName, internal, existing);
    }

    if (existing)
        return {false, openExistingTag(existing, nullptr, "createTagOfBranchHead")};
    if (!creator) {
        DEBUG_LOCAL("DatabaseImp::CreateTagOfBranchHead() -- branch %s is empty; ignoring\n", branchName.c_str());
        return {false, LabelPtr()};
    }
    // tagHead() (directly, or within createLimitedTag()) registered and
    // persisted the tag itself

    DEBUG_LOCAL("DatabaseImp::CreateTagOfBranchHead tag %s added at version %s\n",
                tagName.c_str(),
                creator->getVersion().getLiteral().c_str());

    return {true, finishCreate(creator)};
}


LabelPtr DatabaseImp::getTag(const std::string &tagName) {
    LabelStatePtr tag;
    {
        cor::ObjectLocker ol(mLabelTableMutex, "DB " + getLiteral() + " getTag");
        LabelStateTable::iterator i = mLabelStateTable.find(tagName);
        if ((i == mLabelStateTable.end()) || i->second->isBranch() || i->second->isDeleted())
            return LabelPtr();
        tag = i->second;
    }
    return openForRead(tag);
}


bool DatabaseImp::deleteTag(const std::string &tagName, int timeout) {
    return deleteLabel(tagName, eTag, timeout);
}


CopyStats DatabaseImp::trimTags(const std::set<std::string> &tags, int timeout) {
    DEBUG_LOCAL("DatabaseImp::TrimTags database %s\n", getLiteral().c_str());

    // collect the names to remove first, under a brief lock, then delete
    // each one individually -- deleteLabel() can block, and needs
    // mLabelTableMutex itself to erase
    std::vector<std::string> toRemove;
    {
        cor::ObjectLocker rl(mLabelTableMutex, "DB " + getLiteral() + " TrimTags");
        for (LabelStateTable::iterator i = mLabelStateTable.begin(); i != mLabelStateTable.end(); i++) {
            if (i->second->isBranch() || i->second->isDeleted())
                continue;
            // if non-temporary tag does not exist in other branch
            if (!i->second->isTemporary() && (tags.find(i->first) == tags.end()))
                toRemove.push_back(i->first);
        }
    }

    CopyStats r;
    for (const std::string &name : toRemove) {
        if (deleteLabel(name, eTag, timeout))
            r.mTagsRemoved++;
    }

    return r;
}


LabelStatePtr DatabaseImp::getTagState(LabelPtr tag) {
    return getTagState(tag->getLiteral());
}


LabelStatePtr DatabaseImp::getTagState(const std::string &tagName) {
    cor::ObjectLocker rl(mLabelTableMutex, "DB " + getLiteral() + " getTagState");
    LabelStateTable::iterator i = mLabelStateTable.find(tagName);

    if ((i == mLabelStateTable.end()) || i->second->isDeleted())
        throw cor::Exception("DatabaseImp::GetTagImp -- tag implementation for '%s' not found", tagName.c_str());

    return i->second;
}


LabelStatePtr DatabaseImp::getBranchState(const std::string &branchName) {
    DEBUG_LOCAL("DatabaseImp::GetBranchImp() -- %s\n", branchName.c_str());

    verifyInitialized();

    cor::ObjectLocker rl(mLabelTableMutex, "DB " + getLiteral() + " getBranchState");
    LabelStateTable::iterator i = mLabelStateTable.find(branchName);
    if ((i != mLabelStateTable.end()) && i->second->isBranch() && !i->second->isDeleted())
        return i->second;
    return LabelStatePtr();
}


LabelPtr DatabaseImp::getMain() {
    return openForRead(getBranchState(mainBranchName()));
}


void DatabaseImp::getBranches(std::set<std::string> &branches) {
    branches.clear();
    cor::ObjectLocker rl(mLabelTableMutex, "DB " + getLiteral() + " getBranches");

    LabelStateTable::const_iterator i = mLabelStateTable.begin();
    for (; i != mLabelStateTable.end(); ++i) {
        if (!i->second->isBranch())
            continue;
        // avoid local temporary labels
        if (i->second->isTemporary())
            continue;

        branches.insert(i->first);
    }
}


LabelPtr DatabaseImp::createOrReturnBranch(const std::string &newBranchName,
                          const std::string &originBranch) {
    // make sure user is not asking for an illegal name (like "main" or ".mike")
    {
        std::string nameViolation;
        if (!FileNamer::validateLabelName(newBranchName, nameViolation)) {
            throw cor::Exception("CreateBranch -- branch name '%s' is invalid: %s", newBranchName.c_str(),
                                 nameViolation.c_str());
        }
    }

    // Claim the name, or else open the label that already has it -- see
    // openExistingBranch(). Only the slow work (moveHeadToHeadOf() below)
    // happens after the claim.
    LabelStatePtr existing;
    LabelImpPtr creator = claimLabel(std::make_shared<LabelState>(*this, newBranchName, eBranch, ePermanent),
                                     existing);
    if (!creator)
        return openExistingBranch(existing, "CreateBranch");

    try {
        // (opening the new branch itself as its own origin would wait on
        // the creator's own write lock)
        if (originBranch == newBranchName)
            throw cor::Exception("CreateBranch -- no such origin '%s'", originBranch.c_str());

        // held open while its head is copied, so it can't be deleted meanwhile
        LabelPtr origin = openLabel(originBranch);
        if (!origin || !origin->isBranch())
            throw cor::Exception("CreateBranch -- no such origin '%s'", originBranch.c_str());

        // now at origin's own head version, so with origin's (identical,
        // already-shared) column directory
        creator->getState().moveHeadToHeadOf(origin->getImp().getState());
    } catch (...) {
        abandonCreate(creator);
        throw;
    }

    return finishCreate(creator);
}


LabelPtr DatabaseImp::createBranchFromTag(const std::string &newBranchName,
                                 const std::string &tagName) {
    // make sure user is not asking for an illegal name (like "main" or ".mike")
    {
        std::string nameViolation;
        if (!FileNamer::validateLabelName(newBranchName, nameViolation)) {
            throw cor::Exception("CreateBranch -- branch name '%s' is invalid: %s", newBranchName.c_str(),
                                 nameViolation.c_str());
        }
    }

    // claim the name -- see createOrReturnBranch()
    LabelStatePtr existing;
    LabelImpPtr creator = claimLabel(std::make_shared<LabelState>(*this, newBranchName, eBranch, ePermanent),
                                     existing);
    if (!creator)
        return openExistingBranch(existing, "CreateBranch");

    try {
        // (opening the new branch itself as the tag would wait on the
        // creator's own write lock)
        if (tagName == newBranchName)
            throw cor::Exception("CreateBranch -- no such tag '%s'", tagName.c_str());

        // held open while its version is copied, so it can't be deleted meanwhile
        LabelPtr origin = openLabel(tagName);
        if (!origin || !origin->isTag())
            throw cor::Exception("CreateBranch -- no such tag '%s'", tagName.c_str());

        creator->getState().moveHead(origin->getVersion());
    } catch (...) {
        abandonCreate(creator);
        throw;
    }

    return finishCreate(creator);
}


bool DatabaseImp::deleteBranch(const std::string &branchName, int timeout) {
    // delete of main branch is not allowed
    if (branchName == mainBranchName())
        throw cor::Exception("main branch cannot be deleted");

    return deleteLabel(branchName, eBranch, timeout);
}


CopyStats DatabaseImp::trimBranches(const std::set<std::string> &branches, int timeout) {
    DEBUG_LOCAL("DatabaseImp::trimBranches database %s\n", getLiteral().c_str());

    // collect the names to remove first, under a brief lock, then delete
    // each one individually -- see trimTags() for why
    std::vector<std::string> toRemove;
    {
        cor::ObjectLocker rl(mLabelTableMutex, "DB " + getLiteral() + " trimBranches");
        for (LabelStateTable::iterator i = mLabelStateTable.begin(); i != mLabelStateTable.end(); i++) {
            if (!i->second->isBranch() || i->second->isDeleted())
                continue;
            // if non-temporary branch does not exist in other database
            if (!i->second->isTemporary() && (branches.find(i->first) == branches.end()))
                toRemove.push_back(i->first);
        }
    }

    CopyStats r;
    for (const std::string &name : toRemove) {
        if (deleteLabel(name, eBranch, timeout))
            r.mBranchesRemoved++;
    }

    return r;
}


// Opens the label for write (exclusive: waits, per 'timeout', for every
// other open of it to close), marks it removed, and releases it -- the
// actual erase happens in that LabelImp's destructor (see eraseLabel()).
// A timeout leaves the label exactly as it was. The caller must not hold
// this label open itself, or this waits on its own open.
bool DatabaseImp::deleteLabel(const std::string &labelName, LabelType type, int timeout) {
    LabelPtr label = openLabel(labelName, eWrite, timeout);
    if (!label || (label->getType() != type)) {
        DEBUG_LOCAL("DatabaseImp::deleteLabel database %s -- %s %s not found (or timed out)\n",
                    getLiteral().c_str(), labelTypeToString(type).c_str(), labelName.c_str());
        return false;
    }

    label->remove();
    return true;
}


// Runs while the removing LabelImp still holds the write lock, so no
// other open of this label can exist. The deleted mark is set before
// that lock is released, which is what an opener waiting behind it
// re-checks (see LabelImp::open()). The table erase and the mark happen
// under mLabelTableMutex together, so no by-name lookup ever finds a
// deleted entry. Its head goes to the garbage, which deletes whatever
// files are unique to it.
//
// The removal is made durable before the label leaves the table: the
// collector treats everything the table's labels use as in use, so
// until then it can't delete a file the saved database still needs.
// The head is recorded before that, and queued after, so nothing the
// collector passes over in between is lost.
void DatabaseImp::eraseLabel(LabelStatePtr label) {
    const std::string labelName = label->getLiteral();
    Version version = label->getVersion();

    GarbageIntentPtr intent = mGarbageCollector.newIntent();
    if (version.valid())
        intent->recordOld(Garbage::Entry(NodeAddress(ChunkRow(), version), FileType::eRoot));
    updateGlobalRoot(labelName, Version(), Json::Value(), *intent);

    {
        cor::ObjectLocker ol(mLabelTableMutex, "DB " + getLiteral() + " eraseLabel");
        LabelStateTable::iterator i = mLabelStateTable.find(labelName);
        if ((i != mLabelStateTable.end()) && (i->second == label))
            mLabelStateTable.erase(i);
        label->markDeleted();
    }

    intent->committed();
    intent->finish();
}


// Opening blocks (the existence lock), so it must never happen while
// holding mLabelTableMutex: a write open being released erases its label
// under that mutex (eraseLabel()) while still holding the lock.
LabelPtr DatabaseImp::openForRead(LabelStatePtr state) {
    return LabelImp::open(state, eRead, 0);
}


// Creating a label is a structural change, so its creator holds the
// write lock from before the label can be found by name until it is
// fully built (head moved, columns refreshed, persisted into the global
// root): anyone finding it in the meantime waits on the lock, exactly as
// behind a delete, and never sees it half-built. Nothing else can reach
// a not-yet-registered state, so the lock is free and this never waits
// -- which is also why it is safe to call while holding
// mLabelTableMutex, unlike any other open.
LabelImpPtr DatabaseImp::openToCreate(LabelStatePtr newLabel) {
    LabelImpPtr creator = LabelImp::open(newLabel, eWrite, -1);
    if (!creator)
        throw cor::Exception("DatabaseImp::openToCreate() -- could not lock new label '%s'",
                             newLabel->getLiteral().c_str());
    return creator;
}


// The check for an existing name and the insert happen in one critical
// section of mLabelTableMutex, so of two concurrent creators of the same
// name exactly one claims it; the other is handed the winner's state to
// open instead. The open is taken before inserting, so the label is never
// visible unlocked; openToCreate() never waits, so it is safe under the
// mutex. eraseLabel() removes a deleted label from the table under the
// same mutex, so any entry found here is live.
LabelImpPtr DatabaseImp::claimLabel(LabelStatePtr newLabel, LabelStatePtr &existing) {
    DEBUG_LOCAL("DatabaseImp::claimLabel %s\n", newLabel->getLiteral().c_str());

    cor::ObjectLocker ol(mLabelTableMutex, "DB " + getLiteral() + " claimLabel");
    LabelStateTable::const_iterator i = mLabelStateTable.find(newLabel->getLiteral());
    if (i != mLabelStateTable.end()) {
        existing = i->second;
        return LabelImpPtr();
    }
    existing.reset();
    LabelImpPtr creator = openToCreate(newLabel);
    mLabelStateTable[newLabel->getLiteral()] = newLabel;
    return creator;
}


// Persists a just-claimed label (null: nothing to do), abandoning it if
// that fails.
void DatabaseImp::persistCreated(LabelImpPtr &creator) {
    if (!creator)
        return;
    try {
        creator->persist();
    } catch (...) {
        abandonCreate(creator);
        throw;
    }
}


// cor::RWLock can't downgrade write to read, so the write lock is
// released before the read open is taken; a delete may get in between,
// in which case the label was created and then deleted, and null is
// returned.
LabelPtr DatabaseImp::finishCreate(LabelImpPtr &creator) {
    LabelStatePtr state = creator->getStatePtr();
    creator.reset();
    return openForRead(state);
}


// remove() then release, the same path as a delete: the erase in
// ~LabelImp() takes the label out of the table and marks it deleted
// before the write lock is released, so any opener that was waiting on
// it gets null (and openLabel() re-looks up the name).
void DatabaseImp::abandonCreate(LabelImpPtr &creator) {
    try {
        creator->remove();
    } catch (const std::exception &err) {
        printf("DatabaseImp::abandonCreate() -- '%s': %s\n", creator->getLiteral().c_str(), err.what());
    }
    creator.reset();
}


// A label found by name may be erased between the lookup and the open
// (LabelImp::open() then returns null): the open then simply comes after
// the delete, and finds nothing, just as if it had looked the name up a
// moment later. A label recreated under the same name in between is a
// later label than the one this open was after, so it is not chased.
// Null also on a timeout.
LabelPtr DatabaseImp::openLabel(const std::string &labelName, AccessType mode, int timeout) {
    verifyInitialized();

    return LabelImp::open(findLabelState(labelName), mode, timeout);
}


AccessPtr DatabaseImp::makeAccess(LabelImpPtr label,
                                  const muuid::uuid &handle,
                                  AccessType type,
                                  const cor::BigNumberRange &timeRange) {
    return AccessPtr(new AccessImp(label, handle, type, timeRange));
}


void DatabaseImp::createNew(const nabu::AddressResolver &addressResolver) {
    DEBUG_LOCAL("DatabaseImp::CreateNew() -- creating new database at root %s\n", mFileNamer.getRoot().c_str());

    if (!tryCreateNew(addressResolver))
        throw cor::Exception("Database appears to already exist");
}


bool DatabaseImp::tryCreateNew(const nabu::AddressResolver &addressResolver, muuid::uuid fingerprint) {
    DEBUG_LOCAL("DatabaseImp::TryCreateNew() -- trying to create a new database at root %s\n",
                mFileNamer.getRoot().c_str());

    try {
        Config cfg(mFileNamer.getRoot());
        if (cfg.exists())
            return false;

        if (fingerprint.is_nil())
            mFingerprint = muuid::uuid::random();
        else
            mFingerprint = fingerprint;

        cfg.create(addressResolver, mFingerprint);

        initialize();
        bootstrapGlobalRoot();

        LabelStatePtr main = std::make_shared<LabelState>(*this, mainBranchName(), eBranch, ePermanent);
        addLabel(main);

        // this creates an empty root table file, and the symlink to it.
        // The bootstrap's resolver is never consulted (rootCommit() returns
        // immediately for an empty column name), so the database default
        // is just a placeholder here.
        GarbageIntentPtr intent = mGarbageCollector.newIntent();
        getMainBranch()->commit(ColumnName(), getAddressResolver(), std::map<ChunkRow, Garbage::Entry>(),
                                cor::TimeRange(), *intent);
        intent->finish();

        // The above commit replaces the bootstrap's empty global root. GC
        // is not yet running, so just delete the replaced file now explicitly
        mGarbageCollector.emptyAll();
    } catch (cor::Exception &err) {
        err.setWhat("DatabaseImp::CreateNew -- %s", err.what());
        throw err;
    }

    return true;
}


void DatabaseImp::clone(const DatabasePtr remote) {
    DEBUG_LOCAL("DatabaseImp::Clone() -- cloning new database at root directory %s from %s\n",
                mFileNamer.getRoot().c_str(),
                remote->getUrl().getLiteral().c_str());

    try {
        if (exists())
            throw cor::Exception("DatabaseImp::Clone -- database %s already exists\n", mFileNamer.getRoot().c_str());

        // get fingerprint
        muuid::uuid fingerprint;
        fingerprint.set(remote->getFingerprint().string());

        // get time periods
        std::vector<unsigned int> timePeriods = remote->getDefaultPeriods();
        AddressResolver addressResolver = AddressResolver::singleDimension(timePeriods);

        tryCreateNew(addressResolver, fingerprint);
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

    Config cfg(getFileNamer().getRoot());
    cfg.parse();

    mAddressResolver = cfg.getAddressResolver();
    mFingerprint = cfg.getFingerprint();

    // anything here was left by a process that died while writing it
    std::filesystem::remove_all(getFileNamer().temporaryDirectory());
    std::filesystem::create_directories(getFileNamer().temporaryDirectory());

    {
        cor::ObjectLocker ol(mLabelTableMutex, "Initialize");

        loadGlobalRoot();
        initializeLabels();
    }

    // before anything here can record intents of its own
    mGarbageCollector.recover();

    removeTemporaryLabels();
}


// A temporary label (sync's temporary tags, createLimitedTag()'s
// temporary branches) lives only as long as the process that made it,
// and only one process ever uses a database, so any found at startup was
// left by a process that died while using it. Each is deleted the usual
// way, through a write open, which never waits here: nothing else can
// have it open yet. This runs only once every label is loaded, so the
// garbage collector sees every permanent label that shares files with a
// deleted one.
void DatabaseImp::removeTemporaryLabels() {
    std::vector<LabelStatePtr> temporaries;
    {
        cor::ObjectLocker ol(mLabelTableMutex, "DB " + getLiteral() + " removeTemporaryLabels");
        for (auto &kv : mLabelStateTable) {
            if (kv.second->isTemporary())
                temporaries.push_back(kv.second);
        }
    }

    for (const LabelStatePtr &label : temporaries) {
        printf("DatabaseImp::removeTemporaryLabels() -- removing leftover temporary %s '%s'\n",
               labelTypeToString(label->getType()).c_str(), label->getLiteral().c_str());
        try {
            LabelImpPtr open = LabelImp::open(label, eWrite, -1);
            if (!open)
                throw cor::Exception("could not open it for write");
            open->remove();
        } catch (const std::exception &err) {
            printf("DatabaseImp::removeTemporaryLabels() -- '%s': %s\n", label->getLiteral().c_str(), err.what());
        }
    }
}


void DatabaseImp::setCacheLimit(int entries) {
    DEBUG_LOCAL("DatabaseImp::SetCacheLimit() -- cache limit was %zu, now %d\n",
                Cache::get().getLimit(),
                entries);
    Cache::get().setLimit(entries);
}


bool DatabaseImp::exists() {
    try {
        Config cfg(getFileNamer().getRoot());
        cfg.parse();
        return true;
    } catch (...) {
        return false;
    }
}


AccessPtr DatabaseImp::createAccess(const std::string &branchName,
                          const cor::BigNumberRange &timeRange,
                          AccessType type) {
    DEBUG_LOCAL("DatabaseImp::CreateAccess %s on branch %s\n", timeRange.print().c_str(), branchName.c_str());

    LabelPtr branch = openLabel(branchName);
    if (!branch || !branch->isBranch()) {
        printf("Could not create access at branch '%s': branch not found\n", branchName.c_str());
        return AccessPtr();
    }
    return branch->createAccess(timeRange, type);
}


AccessPtr DatabaseImp::createTagAccess(const std::string &tagName,
                             const cor::BigNumberRange &timeRange) {
    DEBUG_LOCAL("DatabaseImp::CreateTagAccess %s tag '%s'\n", timeRange.print().c_str(), tagName.c_str());

    LabelPtr tag = openLabel(tagName);
    if (!tag || !tag->isTag()) {
        printf("Could not create access at tag '%s': tag not found\n", tagName.c_str());
        return AccessPtr();
    }
    return tag->createAccess(timeRange, eRead);
}


// Only a sync copies files in, and nothing uses them until the sync
// moves a label onto them; it holds the collector's lockout until then
// (see pull()). Each is queued as it arrives, so one the sync never uses
// (it failed, say) is deleted once the lockout is released. The file is
// written under a temporary name and renamed into place once recorded,
// so it is never found under its own name partly written.
void DatabaseImp::writeFile(const std::vector<unsigned char> &buffer,
                       const NodeAddress &tableAddress,
                       FileType fileType) {
    if (!mGarbageCollector.isLocked())
        throw cor::Exception("DatabaseImp::writeFile() -- '%s' copied in while garbage collection is enabled",
                             tableAddress.getLiteral().c_str());

    std::string destinationFile = getFileNamer().nameOf(tableAddress, fileType);
    std::string tempName = getFileNamer().temporaryName();

    cor::filesystem::makePath(tempName);
    {
        cor::File file(tempName, O_WRONLY | O_CREAT | O_TRUNC);
        file.writeAll((const char *) buffer.data(), buffer.size());
    }
    crashPoint();

    // a copied label root is queued as a root, so that it is walked --
    // see Garbage::insert(). (A column's top table also has an empty
    // path, but belongs to a column.)
    bool labelRoot = tableAddress.isRoot() && tableAddress.getColumn().empty() && (fileType == FileType::eMetaData);
    Garbage::Entry entry(tableAddress, labelRoot ? FileType::eRoot : fileType);
    GarbageIntentPtr intent = copyIntent();
    intent->recordNew(entry);
    cor::filesystem::makePath(destinationFile);
    cor::filesystem::rename(tempName, destinationFile);
    crashPoint();
    intent->queueNew(entry);
}


void DatabaseImp::releaseCopyIntent() {
    cor::ObjectLocker ol(mCopyIntentMutex, "releaseCopyIntent");
    mCopyIntent.reset();
}


// Copied files share an intent, a new one every kCopiesPerIntent files,
// so that no one intent file grows without bound over a long run. Each
// entry is queued as soon as it is recorded, so a replaced intent has
// nothing left unresolved, and its file goes once they are dealt with.
GarbageIntentPtr DatabaseImp::copyIntent() {
    static const size_t kCopiesPerIntent = 1000;
    cor::ObjectLocker ol(mCopyIntentMutex, "copyIntent");
    if (!mCopyIntent || (++mCopies % kCopiesPerIntent == 0))
        mCopyIntent = mGarbageCollector.newIntent();
    return mCopyIntent;
}


void DatabaseImp::readFile(std::vector<unsigned char> &data,
                      const NodeAddress &tableAddress,
                      FileType fileType) const {
    DEBUG_LOCAL("DatabaseImp::ReadFile() -- reading %s (%s)\n",
                tableAddress.getLiteral().c_str(),
                fileTypeToString(fileType).c_str());
    std::string sourceFile = getFileNamer().nameOf(tableAddress, fileType);

    cor::File file(sourceFile, O_RDONLY);
    data.resize(file.size());
    file.read((char *) data.data(), data.size());
}


bool DatabaseImp::getMetadata(MetaDataMap metaDataMap, const NodeAddress &ta) const {
    std::string fn = getFileNamer().nameOf(ta, FileType::eMetaData);

    if (!cor::filesystem::isOrdinaryFile(fn)) {
        DEBUG_LOCAL("-------------------- Metadata %s : no file '%s'\n", ta.getTimePath().getLiteral().c_str(),
                    fn.c_str());
        return false;
    }

    metaDataMap->load(fn, ta.getLayer(), (size_t) ta.getKind(), ta.getColumn().getLiteral());
    return true;
}


void DatabaseImp::persistMetadata(MetaDataMap metaDataMap, const NodeAddress &ta) const {
    std::string fn = getFileNamer().nameOf(ta, FileType::eMetaData);

    metaDataMap->persist(fn, ta.getLayer(), (size_t) ta.getKind(), ta.getColumn().getLiteral(),
                         getFileNamer().temporaryName());
}


bool DatabaseImp::getDirectory(Directory directory, const NodeAddress &ta) const {
    std::string fn = getFileNamer().nameOf(ta, FileType::eColumnMap);

    if (!cor::filesystem::isOrdinaryFile(fn))
        return false;

    directory->load(fn, ta.getLayer(), (size_t) ta.getKind());
    return true;
}


void DatabaseImp::persistDirectory(Directory directory, const NodeAddress &ta) const {
    std::string fn = getFileNamer().nameOf(ta, FileType::eColumnMap);

    directory->persist(fn, ta.getLayer(), (size_t) ta.getKind(), getFileNamer().temporaryName());
}


// nftw (Not Fully Thread Worthy?) does not have any private data scheme,
// so this thread local storage is used to allow multiple threads to use
// this callback at once. Set these pointers before invoking ntfw below.
// (reference: https://gcc.gnu.org/onlinedocs/gcc/Thread-Local.html)
static __thread DatabaseImp *nftwDataBase = NULL;
static __thread AsyncStatus *nftwData = NULL;
static __thread GarbageCheck *nftwCheck = NULL;


int countFileNode(const char *fp, const struct stat *info,
              const int typeflag, struct FTW *pathinfo) {
    if (typeflag == FTW_F) {
        nftwData->totalInc(1); // +=1
    }

    return 0;
}


void DatabaseImp::waitForGarbageEmpty() {
    getGarbage().waitUntilEmpty();
}


int handleFileNode(const char *fp, const struct stat *info,
               const int typeflag, struct FTW *pathinfo) {
    std::vector<std::string> v;
    std::string filePath(cor::filesystem::canonicalPath(fp, v));

    if (typeflag == FTW_F) {
        // turn filename into a node address
        NodeAddress ta;
        FileType type;

        if (nftwDataBase->getFileNamer().parse(filePath, ta, type) && (type != FileType::eJournal)) {
            // parse() cannot recover which column this file belongs to --
            // the flat namespace no longer encodes it in the path (see
            // FileNamer's class comment) -- so peek it from the file's
            // own self-described header before asking versionInUse(),
            // which needs it to resolve the one column whose tree to
            // check (see NodeAddress::getColumn()).
            if (type == FileType::eMetaData) {
                try {
                    MetaDataMapImp peek;
                    size_t peekDepth = 0, peekKind = 0;
                    std::string peekColumn;
                    peek.loadPermissive(filePath, peekDepth, peekKind, peekColumn);
                    ta.setColumn(ColumnName(peekColumn));
                } catch (const cor::Exception &) {
                    // leave column empty; versionInUse() may then miss
                    // this file, no worse than before this fold existed
                }
            } else if (type == FileType::eData) {
                try {
                    DataFile peek(filePath);
                    peek.readHeaderOnly();
                    ta.setColumn(peek.getColumn());
                } catch (const cor::Exception &) {
                }
            }

            //printf(" %s = %s (%s)\n", filePath.c_str(), ta.getLiteral().c_str(), FileNamer::Extension(type).c_str());
            if (!nftwDataBase->versionInUse(ta)) {
                if (nftwCheck->remove(ta, type)) {
                    printf("Orphan: %s\n", filePath.c_str());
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
        NodeAddress ta;
        FileType type;
        printf("%s\n", filePath.c_str());

        if (nftwDataBase->getFileNamer().parse(filePath, ta, type) && (type != FileType::eJournal)) {
            std::string s = nftwDataBase->getFileNamer().nameOf(ta, type);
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
                        const nabu::MetaDataMap meta(new nabu::MetaDataMapImp());
                        try {
                            // repair doesn't know the correct depth/kind/
                            // column in advance -- loadPermissive() recovers
                            // whatever the file itself says, and those same
                            // values are written straight back out
                            size_t depth = 0;
                            size_t kind = 0;
                            std::string column;
                            meta->loadPermissive(s, depth, kind, column);
                            meta->persist(s, depth, kind, column, nftwDataBase->getFileNamer().temporaryName());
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
    cleanOrphansThread(DatabaseImp &database, AsyncStatus &orphanData, std::unique_ptr<GarbageCheck> check) :
        cor::Thread("cleanOrphansThread"),
        mDataBase(database),
        mAsyncData(orphanData),
        mCheck(std::move(check)) {
    }


    ~cleanOrphansThread() {
    }


    // One check covers the whole walk (begun by cleanOrphans()). Nothing
    // should be written meanwhile (see cleanOrphans()); if something is,
    // its files are claimed and kept (see Garbage::claim()).
    void threadFunction() {
        nftwDataBase = &mDataBase;
        nftwData = &mAsyncData;

        try {
            nftwCheck = mCheck.get();
            // depth-first so that directories are emptied prior to trying to remove
            // the directory itself
            nftw(mDataBase.getFileNamer().getRoot().c_str(),
                 handleFileNode,
                 maxNumberOpenFds,
                 FTW_PHYS | FTW_DEPTH);
            nftwCheck = NULL;
        } catch (const cor::Exception &err) {
            printf("\nError cleaning orphans: %s\n", err.what());
        }

        mCheck.reset();
        mAsyncData.setRunning(false);
    }


    DatabaseImp &mDataBase;
    AsyncStatus &mAsyncData;
    std::unique_ptr<GarbageCheck> mCheck;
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
        mAsyncData.setTotal(0);
        mAsyncData.setProcessed(0);
        nftwData = &mAsyncData;
        nftw(getFileNamer().getRoot().c_str(), countFileNode, maxNumberOpenFds, FTW_PHYS);

        // cleanOrphans() runs only when nothing else touches the database:
        // at startup, before collection and I/O begin, or at the end, after
        // collection has finished. The check and the lockout test below are
        // guards against misuse, not part of that design: called while
        // operations are in flight, the walk keeps their new files (which
        // are claimed) rather than silently deleting them, and it refuses to
        // run during a sync, whose copied files nothing uses yet. The check
        // is begun before the lockout is looked at, so a sync that takes it
        // after that has its copied files claimed, and the check sees the
        // claims even once released.
        std::unique_ptr<GarbageCheck> check = std::make_unique<GarbageCheck>(mGarbageCollector);
        if (mGarbageCollector.isLocked())
            throw cor::Exception("garbage collection is disabled (a sync is under way)");

        // now iterate all files and delete them
        mAsyncData.setCount(0);
        cleanOrphansThread *coThread = new cleanOrphansThread(*this, mAsyncData, std::move(check));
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


// 100 means the operation's thread has finished, not just that every file
// has been processed: the thread still has work after the last file
// (removing emptied directories, ending its garbage check), and a caller
// that stops polling at 100 goes on to read the final counts, and may
// destroy the database. Reading done() takes the status's mutex after the
// thread's last update of it, so everything the thread did comes before
// whatever the caller does next.
double DatabaseImp::percentDoneAsynchronous(AsyncStatus &stats) {
    stats = mAsyncData;
    if (stats.done())
        return 100.0;

    // DEFENSIVE -- avoid divide-by-zero
    if (stats.total() == 0)
        return 0.0;

    double percent = (double) stats.processed() * 100.0 / (double) stats.total();
    return (percent < 99.0) ? percent : 99.0;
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


// The results are zeroed field by field: assigning a fresh AsyncStatus
// would also clear the running flag just set, so that the operation would
// read as done while its thread still works.
void
DatabaseImp::countMissing() {
    if (mAsyncData.setRunning(true)) {
        throw cor::Exception("Operation is already in progress");
    }

    try {
        verifyInitialized();

        // zero out existing results
        mAsyncData.setTotal(0);
        mAsyncData.setProcessed(0);
        mAsyncData.setCount(0);

        // count the total nodes. Snapshot the LabelStatePtrs under the table
        // lock, then release it before touching any label's own mMutex
        // (getColumns()/getHead() each take it) -- holding mLabelTableMutex
        // across that, as before M5, risks an AB-BA deadlock against
        // anything that takes a label's mMutex before wanting
        // mLabelTableMutex (e.g. LabelState::tagHead()'s own claimLabel() call).
        size_t total = 0;
        std::vector<LabelStatePtr> labels;
        {
            cor::ObjectLocker ol(mLabelTableMutex, "countMissing");
            for (auto &kv : mLabelStateTable)
                labels.push_back(kv.second);
        }
        for (const LabelStatePtr &label : labels) {
            total += label->getHead()->rootTotalSize(*this);
        }
        mAsyncData.setTotal(total);

        // spawn a thread to test all nodes
        countMissingThread *thread = new countMissingThread(*this);
        thread->startDetached();
    } catch (...) {
        mAsyncData.setRunning(false);
        throw;
    }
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
    DEBUG_LOCAL("DatabaseImp::doCountMissing() -- %s\n", getFileNamer().getRoot().c_str());

    try {
        // snapshot under the table lock, then release it before calling
        // into any label's own mMutex -- see countMissing()'s comment
        //
        // The snapshot is let go before the running flag is cleared: once
        // it is, the database may be destroyed, and the snapshot may hold
        // the last reference to a deleted label.
        {
            std::vector<LabelStatePtr> labels;
            {
                cor::ObjectLocker rl(mLabelTableMutex, "DB " + getLiteral() + " countMissing");
                for (auto &kv : mLabelStateTable)
                    labels.push_back(kv.second);
            }
            for (const LabelStatePtr &label : labels)
                label->countMissing(mAsyncData);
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

        nftw(mDataBase.getFileNamer().getRoot().c_str(), updateFileNode, maxNumberOpenFds, FTW_PHYS);

        mAsyncData.setRunning(false);
    }


    DatabaseImp &mDataBase;
    AsyncStatus &mAsyncData;
};


// zeroes the results field by field -- see countMissing()
void DatabaseImp::updateFiles() {
    if (mAsyncData.setRunning(true)) {
        throw cor::Exception("Operation is already in progress");
    }

    try {
        // DEFENSIVE
        verifyInitialized();

        // zero out existing results
        mAsyncData.setTotal(0);
        mAsyncData.setProcessed(0);
        mAsyncData.setCount(0);

        // first, count the number of files
        nftwData = &mAsyncData;
        nftw(getFileNamer().getRoot().c_str(), countFileNode, maxNumberOpenFds, FTW_PHYS);

        // now iterate all files and delete them
        mAsyncData.setCount(0);
        mAsyncData.setProcessed(0);

        // spawn a thread to test all nodes
        UpdateFilesThread *thread = new UpdateFilesThread(*this, mAsyncData);
        thread->startDetached();
    } catch (...) {
        mAsyncData.setRunning(false);
        throw;
    }
}


ChunkRow DatabaseImp::getPath(const cor::Time &in) {
    return mAddressResolver.resolveRow(0, in);
}


cor::TimeRange DatabaseImp::getTime(const ChunkRow &in) {
    return cor::TimeRange(mAddressResolver.reconstruct(0, in));
}


void DatabaseImp::flushJournals() {
    //DEBUG_LOCAL("DatabaseImp::FlushJournals()%s\n","");

    // ignore if database is not initialized
    if (!isInitialized())
        return;

    // snapshot under the table lock, then release it before calling into
    // any label's own mMutex (flushJournals() commits, which takes it)
    // -- see countMissing()'s identical comment
    std::vector<LabelStatePtr> labels;
    {
        cor::ObjectLocker rl(mLabelTableMutex, "DB " + getLiteral() + " FlushJournals");
        for (auto &kv : mLabelStateTable)
            labels.push_back(kv.second);
    }
    for (const LabelStatePtr &label : labels)
        label->flushJournals(); // no-op for a tag
}


size_t DatabaseImp::deleteRoot(const NodeAddress &rootAddress, GarbageCheck &check) {
    DEBUG_LOCAL("DatabaseImp::DeleteRoot() %s\n", rootAddress.getLiteral().c_str());

    verifyInitialized();

    if (!rootAddress.isRoot()) {
        throw cor::Exception("DatabaseImp::DeleteRoot() -- '%s' is not a root\n", rootAddress.getLiteral().c_str());
    }

    // if this root is being used, go no further; nothing to delete.
    if (versionInUse(rootAddress))
        return 0;

    NodeAddress ta = rootAddress;
    ta.setLayer(AddressResolver::columnHashDepth());
    ta.setKind(AddressKind::eGeneric);
    MetaDataTable root = Cache::get().at(*this, ta);

    size_t r = 0;
    if (root) {
        // delete anything this root references that nothing else does --
        // every column in the root's own column directory, then the
        // column-hash layers themselves (versionInUse() checks each node
        // against every live label)
        r += root->rootDeleteUnused(*this, check);

        r += check.remove(root->getNodeAddress(), FileType::eMetaData);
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
        mainBranchName(), // doesn't matter which branch
        cor::TimeRange(cor::Time::negativeInf(), cor::Time::negativeInf()),
        eWrite
    );
    destinationAccess->disableGarbageCollection();

    CopyStats n;
    {
        cor::ContextScope cs("pull");

        // no lock held across this block: getBranch()/getTag()/
        // deleteTag()/createTagAtVersion() each manage mLabelTableMutex
        // themselves, briefly, and opening a label must never happen
        // while holding it (see openForRead()). The data-integrity
        // concern described above is handled by
        // disableGarbageCollection(), not by this lock.

        // get branch at given label
        {
            auto [isNew, remoteBranch] = remote->getBranch(label);
            if (remoteBranch) {
                n += syncBranch(label, remote.get(), this, ePull);
            }
        }

        // get tag at given label
        {
            LabelPtr remoteTag = remote->getTag(label);
            if (remoteTag) {
                MetaDataTable rootOfSync = remoteTag->getHead();
                n += rootOfSync->rootPullUniqueNodes(*remote, *this);

                // see the matching comment in pullAll()'s own tag loop
                {
                    // the open must be released before deleting -- deleteTag() waits
                    // for every open of the tag to close, including this one
                    bool stale = false;
                    {
                        LabelPtr existing = getTag(label);
                        stale = existing && (existing->getVersion() != remoteTag->getVersion());
                    }
                    if (stale)
                        deleteTag(label);
                }

                auto [isNew, newTag] = createTagAtVersion(label, remoteTag->getVersion(), false); // not internal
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
        mainBranchName(), // doesn't matter which branch
        cor::TimeRange(cor::Time::negativeInf(), cor::Time::negativeInf()),
        eWrite
    );
    destinationAccess->disableGarbageCollection();

    CopyStats n;
    {
        cor::ContextScope cs("pullAll");

        // no lock held across this block -- see pull()'s identical comment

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

                LabelPtr localTag = remote->getTag(tagName);
                if (!localTag) {
                    //printf("0x%lx : Skipping tag %s: it no longer exists\n", cor::Thread::Self(), tagName.c_str());
                    continue;
                }

                MetaDataTable rootOfSync = localTag->getHead();
                n += rootOfSync->rootPullUniqueNodes(*remote, *this);

                // if a tag of this name already exists here at a
                // DIFFERENT version, the source's tag of that name was
                // deleted and recreated (or otherwise retargeted) since
                // the last sync -- replace the stale local tag rather
                // than letting createTagAtVersion() throw, since the
                // whole point of pull is to make this look like remote
                {
                    // the open must be released before deleting -- deleteTag() waits
                    // for every open of the tag to close, including this one
                    bool stale = false;
                    {
                        LabelPtr existing = getTag(tagName);
                        stale = existing && (existing->getVersion() != localTag->getVersion());
                    }
                    if (stale)
                        deleteTag(tagName);
                }

                // the new tag's columns follow its head
                auto [isNew, newTag] = createTagAtVersion(tagName, localTag->getVersion(), false); // not internal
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
        mainBranchName(), // doesn't matter which branch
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
    {
        LabelStateTable::const_iterator i = mLabelStateTable.find(label);
        if ((i != mLabelStateTable.end()) && i->second->isTag())
            n += syncTag(i->second, this, remote.get(), ePush);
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
        mainBranchName(), // doesn't matter which branch
        cor::TimeRange(cor::Time::negativeInf(), cor::Time::negativeInf()),
        eWrite
    );
    destinationAccess->disableGarbageCollection();

    CopyStats n;

    {
        cor::ContextScope cs("BranchPush");

        // no lock held across this block -- syncBranch()/syncTag() each
        // recurse into createTagOfBranchHead()/deleteTag() on 'this',
        // which need mLabelTableMutex and a label's own mMutex
        // themselves; holding it here across all of them (as before M5)
        // risks the same deadlock pull()'s identical comment describes.
        // Snapshot under the table lock, then release it.
        std::vector<LabelStatePtr> branchLabels, tagLabels;
        {
            cor::ObjectLocker ol(mLabelTableMutex, "BranchPush");
            for (auto &kv : mLabelStateTable) {
                if (kv.second->isBranch())
                    branchLabels.push_back(kv.second);
                else
                    tagLabels.push_back(kv.second);
            }
        }

        for (const LabelStatePtr &label : branchLabels)
            n += syncBranch(label->getLiteral(), this, remote.get(), ePush);
        // remove all branches at destination (remote) that are not at source (here)
        std::set<std::string> branches;
        getBranches(branches);
        if (trim) {
            n += remote->trimBranches(branches);
        }

        for (const LabelStatePtr &label : tagLabels)
            n += syncTag(label, this, remote.get(), ePush);
        if (trim) {
            // remove all tags at destination (remote) that are not at source (here)
            std::set<std::string> tags;
            getTags(tags);
            n += remote->trimTags(tags);
        }
    }

    return n;
}


LabelStatePtr DatabaseImp::getMainBranch() {
    cor::ObjectLocker ol(mLabelTableMutex, "GetMainBranch");
    LabelStateTable::iterator it = mLabelStateTable.find(mainBranchName());
    if ((it != mLabelStateTable.end()) && it->second->isBranch())
        return it->second;

    return LabelStatePtr(); // database is not initialized
}


void DatabaseImp::initializeLabels() {
    DEBUG_LOCAL("DatabaseImp::InitializeLabels()%s\n", "");

    // not yet bootstrapped (loadGlobalRoot() left mGlobalRootVersion
    // invalid) -- nothing to enumerate yet; tryCreateNew() calls
    // initialize() before bootstrapGlobalRoot()
    if (!mGlobalRootVersion.valid())
        return;

    try {
        NodeAddress ta(ChunkRow(), mGlobalRootVersion);
        ta.setLayer(AddressResolver::globalRootLayer());
        ta.setKind(AddressKind::eGeneric);
        MetaDataTable root = Cache::get().findAndAssert(*this, ta);

        std::vector<DirectoryEntry> entries;
        root->rootEnumerateLabels(*this, entries);

        DEBUG_LOCAL("DatabaseImp::InitializeLabels() -- found %zu labels\n", entries.size());

        cor::ObjectLocker ol(mLabelTableMutex, "InitializeLabels");

        for (const DirectoryEntry &entry : entries) {
            try {
                LabelType labelType = stringToLabelType(entry.mPolicy["labelType"].asString());
                // (key name: see LabelState::persist())
                LabelLifetime lifetime = stringToLabelLifetime(entry.mPolicy["tagType"].asString());

                LabelStatePtr r = std::make_shared<LabelState>(*this, entry.mName, labelType, lifetime, entry.mVersion);
                addLabel(r);
                r->initialize();
            } catch (const cor::Exception &err) {
                printf("Database::InitializeLabels() -- error initializing label '%s' : %s\n",
                       entry.mName.c_str(), err.what());
            }
        }

        DEBUG_LOCAL("DatabaseImp::InitializeLabels() -- All labels are initialized%s\n", "");
    } catch (cor::Exception &err) {
        err.setWhat("Error initializing labels: %s\n", err.what());
        throw err;
    }
}


MetaDataTable DatabaseImp::getTagMetaData(const std::string &tagName) {
    // release mLabelTableMutex before calling getHead() -- it takes the
    // label's own mMutex; see countMissing()'s identical comment
    LabelStatePtr tag;
    {
        cor::ObjectLocker rl(mLabelTableMutex, "DB " + getLiteral() + " getTagMetaData");
        LabelStateTable::const_iterator i = mLabelStateTable.find(tagName);
        if ((i == mLabelStateTable.end()) || i->second->isBranch())
            return MetaDataTable();
        tag = i->second;
    }

    return tag->getHead();
}


size_t DatabaseImp::totalNodeCount() {
    // snapshot under the table lock, then release it before calling
    // totalSize() (which takes the label's own mMutex via getHead()) --
    // see countMissing()'s identical comment
    std::vector<LabelStatePtr> labels;
    {
        cor::ObjectLocker rl(mLabelTableMutex, "DB " + getLiteral() + " TotalNodeCount");
        for (auto &kv : mLabelStateTable)
            labels.push_back(kv.second);
    }

    size_t count = 0;
    for (const LabelStatePtr &label : labels)
        count += label->totalSize();

    return count;
}


void DatabaseImp::addLabel(LabelStatePtr newLabel) {
    DEBUG_LOCAL("DatabaseImp::AddLabel %s\n", newLabel->getLiteral().c_str());

    cor::ObjectLocker ol(mLabelTableMutex, "AddLabel");
    if (mLabelStateTable.find(newLabel->getLiteral()) != mLabelStateTable.end())
        throw nabu::FatalException(mUrl, "DatabaseImp::AddLabel() -- label %s already exists",
                                   newLabel->getLiteral().c_str());
    mLabelStateTable[newLabel->getLiteral()] = newLabel;
}


void DatabaseImp::bootstrapGlobalRoot() {
    DEBUG_LOCAL("DatabaseImp::BootstrapGlobalRoot%s\n", "");

    Version bootstrapVersion;
    NodeAddress ta(ChunkRow(), bootstrapVersion);
    ta.setLayer(AddressResolver::globalRootLayer());
    ta.setKind(AddressKind::eGeneric);
    // a shared pointer of its own -- see updateGlobalRoot()
    MetaDataTable root(new MetaDataTableImp(ta));

    GarbageIntentPtr intent = mGarbageCollector.newIntent();
    root->hashVersion();
    root->persist(*this, *intent);
    Cache::get().put(root);

    mGlobalRootVersion = root->getNodeAddress().getVersion();
    persistGlobalRoot();
    intent->finish();
}


void DatabaseImp::loadGlobalRoot() {
    DEBUG_LOCAL("DatabaseImp::LoadGlobalRoot%s\n", "");

    std::string symlinkName = mFileNamer.getRoot() + "/root.head";
    if (!cor::filesystem::exists(symlinkName))
        return; // not yet bootstrapped -- see tryCreateNew()/bootstrapGlobalRoot()

    std::string actualFile = cor::filesystem::followSymlink(symlinkName);
    mGlobalRootVersion = FileNamer::extractVersion(actualFile);
}


// The rename is the moment every change made since the last one becomes
// durable. The new link is made in the temporary directory, so one left
// by a process that died before the rename is cleared at startup.
void DatabaseImp::persistGlobalRoot() {
    std::string symlinkName = mFileNamer.getRoot() + "/root.head";
    std::string tempSymlinkName = mFileNamer.temporaryName();
    cor::filesystem::makePath(tempSymlinkName);
    std::string newRootPath = "root." + mGlobalRootVersion.getLiteral() + ".met";
    cor::filesystem::createSymlink(tempSymlinkName, newRootPath);
    crashPoint();
    cor::filesystem::rename(tempSymlinkName, symlinkName);
    crashPoint();
}


void DatabaseImp::updateGlobalRoot(const std::string &labelName, const Version &newLabelVersion, const Json::Value &policy,
                                   GarbageIntent &intent) {
    DEBUG_LOCAL("DatabaseImp::UpdateGlobalRoot %s -> %s\n", labelName.c_str(), newLabelVersion.getLiteral().c_str());

    cor::ObjectLocker ol(mGlobalRootMutex, "DB " + getLiteral() + " UpdateGlobalRoot");

    NodeAddress ta(ChunkRow(), mGlobalRootVersion);
    ta.setLayer(AddressResolver::globalRootLayer());
    ta.setKind(AddressKind::eGeneric);
    MetaDataTable root = Cache::get().findAndAssert(*this, ta);

    // held by a shared pointer of its own: another database in this
    // process can make a table with the same content at the same moment,
    // and its put() then displaces this one from the Cache
    MetaDataTable newRoot(root->replicate());
    Cache::get().remove(root);

    newRoot->rootCommitLabel(*this, labelName, newLabelVersion, policy, intent);
    newRoot->hashVersion();
    newRoot->persist(*this, intent);

    Cache::get().put(newRoot);

    // FileType::eRoot (not used here) tells Garbage::deleteSingleEntry()
    // to run the full per-label deleteRoot()/rootDeleteUnused() treatment,
    // which assumes per-label column-hash-layer semantics and would
    // misinterpret the global root as one, corrupting/crashing. The
    // global root's old version is just a stale ordinary metadata node --
    // nothing descends from it the way a label's own data does.
    intent.recordOld(Garbage::Entry(root->getNodeAddress(), FileType::eMetaData));

    Version previous = mGlobalRootVersion;
    mGlobalRootVersion = newRoot->getNodeAddress().getVersion();
    try {
        persistGlobalRoot();
    } catch (...) {
        mGlobalRootVersion = previous;
        throw;
    }
}


Version DatabaseImp::lookupGlobalLabel(const std::string &labelName) {
    cor::ObjectLocker ol(mGlobalRootMutex, "DB " + getLiteral() + " lookupGlobalLabel");

    NodeAddress ta(ChunkRow(), mGlobalRootVersion);
    ta.setLayer(AddressResolver::globalRootLayer());
    ta.setKind(AddressKind::eGeneric);
    MetaDataTable root = Cache::get().findAndAssert(*this, ta);

    return root->lookupLabel(*this, labelName);
}


std::pair<bool, LabelPtr> DatabaseImp::getBranch(const std::string &branchName, BranchFlag flag) {
    DEBUG_LOCAL("DatabaseImp::getBranch() -- %s%s\n",
                branchName.c_str(),
                flag == eExists ? "" : " (create)");

    // no lock needed here: openLabel()/createOrReturnBranch() each
    // manage mLabelTableMutex themselves, briefly
    LabelPtr r = openLabel(branchName);
    if (r && !r->isBranch())
        r.reset();
    if (!r && (flag == eCreate)) {
        return {true, createOrReturnBranch(branchName)};
    }
    return {false, r};
}


// The version of the node at 'nodeAddress' in 'head', or an invalid
// version if 'head' has no such node. A bare NodeAddress carries only
// its column's name, so the column's resolver is taken from that
// column's entry in 'head' itself -- the right one even when another
// label has a column of the same name created with a different resolver.
// A head without that column has no such node. Safe to resolve to a
// single column by name because nodeAddress.getColumn() is folded into
// the node's own content hash (see NodeAddress::getColumn()'s comment):
// a version can only have come from the one column named there.
Version DatabaseImp::lookupInHead(MetaDataTable head, const NodeAddress &nodeAddress) {
    const ColumnName &columnName = nodeAddress.getColumn();

    // a node of the column-hash layers themselves: any resolver will do (see
    // MetaDataTableImp::treeDepth())
    if (columnName.empty())
        return head->lookupVersion(*this, columnName, getAddressResolver(), nodeAddress.getTimePath());

    DirectoryEntry entry = head->lookupColumnEntry(*this, columnName);
    if (entry.mName.empty())
        return Version();
    AddressResolver resolver;
    resolver.fromJson(entry.mPolicy);
    return head->lookupVersion(*this, columnName, resolver, nodeAddress.getTimePath());
}


// The same lookup versionInUse() makes in each label's head.
bool DatabaseImp::headUses(const Version &head, const NodeAddress &nodeAddress) {
    if (!head.valid() || !nodeAddress.getVersion().valid())
        return false;
    NodeAddress ta(ChunkRow(), head);
    ta.setLayer(AddressResolver::columnHashDepth());
    ta.setKind(AddressKind::eGeneric);
    return lookupInHead(Cache::get().findAndAssert(*this, ta), nodeAddress) == nodeAddress.getVersion();
}


bool DatabaseImp::versionInUse(const NodeAddress &nodeAddress) {
    //printf("DatabaseImp::VersionInUse -- %s\n", nodeAddress.getLiteral().c_str());
    Trace::printf("%s DatabaseImp::VersionInUse -- %s\n", getLiteral().c_str(), nodeAddress.getLiteral().c_str());

    // an invalid version never corresponds to a real, in-use node (it is
    // only ever used as a placeholder 'old version' for a node that did
    // not previously exist); without this, an invalid version here would
    // spuriously match every lookup miss elsewhere (both being invalid)
    if (!nodeAddress.getVersion().valid())
        return false;

    // check the global root's own small, fixed-shape hash layers (the root
    // itself, its labelHashDepth() intermediate layer(s), and its leaf)
    // -- not reachable from any label's own head, so the per-label checks
    // below would otherwise never recognize these files as in use. This
    // is deliberately narrow (just these hash layers, not a full
    // reachability walk through every label into it) -- see M7 for that.
    {
        cor::ObjectLocker gl(mGlobalRootMutex, "DB " + getLiteral() + " VersionInUse (global root)");
        NodeAddress ta(ChunkRow(), mGlobalRootVersion);
        ta.setLayer(AddressResolver::globalRootLayer());
        ta.setKind(AddressKind::eGeneric);
        MetaDataTable globalRoot = Cache::get().findAndAssert(*this, ta);
        if (globalRoot->globalRootReaches(*this, nodeAddress))
            return true;
    }

    // check every label. Snapshot under the table lock, then release it
    // before calling getHead() -- it takes the label's own mMutex; see
    // countMissing()'s identical comment.
    std::vector<LabelStatePtr> labels;
    {
        cor::ObjectLocker rl(mLabelTableMutex, "DB " + getLiteral() + " VersionInUse");
        for (auto &kv : mLabelStateTable)
            labels.push_back(kv.second);
    }
    for (const LabelStatePtr &label : labels) {
        Version v = lookupInHead(label->getHead(), nodeAddress);
        if (v == nodeAddress.getVersion()) {
            Trace::printf("VersionInUse -- address '%s' is used by %s\n",
                          nodeAddress.getLiteral().c_str(),
                          label->getLiteral().c_str());
            return true;
        }
    }

    // not in use
    Trace::printf("   not in use\n");
    Trace::printf("   nodeAddress.v = %s\n",
                  nodeAddress.getVersion().getLiteral().c_str());
    return false;
}


void DatabaseImp::getUnusedVersions(const NodeAddress &ta, MetaDataMap diffs) {
    DEBUG_LOCAL("DatabaseImp::GetUnusedVersions -- %s\n", ta.getLiteral().c_str());
    Trace::printf("%s DatabaseImp::GetUnusedVersions\n", getLiteral().c_str());

    // snapshot under the table lock, then release it before calling
    // getHead() -- see versionInUse()'s identical comment
    std::vector<LabelStatePtr> labels;
    {
        cor::ObjectLocker rl(mLabelTableMutex, "DB " + getLiteral() + " getUnusedVersions");
        for (auto &kv : mLabelStateTable)
            labels.push_back(kv.second);
    }

    MetaDataMapImp::iterator j = diffs->begin();

    while (j != diffs->end()) {
        NodeAddress nodeAddress(j->second.mPath, j->second.mVersion);
        nodeAddress.setColumn(ta.getColumn());

        bool found = false;
        for (const LabelStatePtr &label : labels) {
            Version v = lookupInHead(label->getHead(), nodeAddress);
            if (v == nodeAddress.getVersion()) {
                Trace::printf("GetUnusedVersions -- address '%s' is used by %s\n",
                              nodeAddress.getLiteral().c_str(), label->getLiteral().c_str());
                // stay compatible with pre C++11
                MetaDataMapImp::iterator jc = j++;
                diffs->erase(jc);
                found = true;
                break;
            }
        }
        if (found)
            continue;

        Trace::printf("not in use\n");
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
    std::string s = FileNamer::uniqueLabelName();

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
            copied += rootOfSync->rootPushUniqueNodes(source->getImp(), *destination);
        } catch (const cor::Exception &err) {
            throw cor::Exception("Error pushing main: %s", err.what());
        }
    } else {
        try {
            copied += rootOfSync->rootPullUniqueNodes(*source, destination->getImp());
        } catch (const cor::Exception &err) {
            throw cor::Exception("Error pulling main: %s", err.what());
        }
    }

    // get the branch, or create it if it does not exist
    auto [isNew, destBranch] = destination->getBranch(branchName, eCreate);
    copied.mBranchesAdded += isNew;
    destBranch->moveHead(sourceTemporaryTag->getVersion());

    // release the open before deleting -- deleteTag() waits for every
    // open of the tag to close, including this one
    const std::string temporaryTagName = sourceTemporaryTag->getLiteral();
    sourceTemporaryTag.reset();
    source->deleteTag(temporaryTagName);

    return copied;
}


CopyStats DatabaseImp::syncTag(LabelStatePtr tag,
                     Database *source,
                     Database *destination,
                     SyncDirection syncDirection) {
    DEBUG_LOCAL("DatabaseImp::SyncTag() -- source '%s', destination '%s', tag '%s', %s\n",
                source->getLiteral().c_str(),
                destination->getLiteral().c_str(),
                tag->getLiteral().c_str(),
                syncDirection == ePush ? "Push" : "Pull");

    CopyStats copied;

    std::string tagName = tag->getLiteral();

    LabelPtr localTag = source->getTag(tagName);
    if (!localTag) {
        //printf("0x%lx : Skipping tag %s: it no longer exists\n", cor::Thread::Self(), tagName.c_str());
        return copied;
    }

    /*printf("0x%lx : Syncing tag %s (%s) from %s to %s\n",
        cor::Thread::Self(),
        localTag->getLiteral().c_str(),
        syncDirection == ePush ? "Push" : "Pull",
        source->getLiteral().c_str(),
        destination->getLiteral().c_str());*/

    MetaDataTable rootOfSync = localTag->getHead();

    if (syncDirection == ePush) {
        try {
            copied += rootOfSync->rootPushUniqueNodes(source->getImp(), *destination);
        } catch (const cor::Exception &err) {
            throw cor::Exception("0x%x: Error pushing tag %s: %s", cor::Thread::self(), tagName.c_str(), err.what());
        }
    } else {
        try {
            copied += rootOfSync->rootPullUniqueNodes(*source, destination->getImp());
        } catch (const cor::Exception &err) {
            throw cor::Exception("0x%lx: Error pulling tag %s: %s", cor::Thread::self(), tagName.c_str(), err.what());
        }
    }

    // see the matching comment in pullAll()'s own tag loop: a tag of
    // this name already on destination at a DIFFERENT version means the
    // source's tag was deleted and recreated since the last sync --
    // replace the stale destination tag rather than letting
    // createTagAtVersion() throw
    {
        // the open must be released before deleting -- deleteTag() waits
        // for every open of the tag to close, including this one
        bool stale = false;
        {
            LabelPtr existing = destination->getTag(tagName);
            stale = existing && (existing->getVersion() != localTag->getVersion());
        }
        if (stale)
            destination->deleteTag(tagName);
    }

    auto [isNew, newTag] = destination->createTagAtVersion(tagName, localTag->getVersion(), false); // not internal
    copied.mTagsAdded += isNew;
    //printf("tag %s synced to %s\n", tagName.c_str(), destination->getLiteral().c_str());

    return copied;
}


bool DatabaseImp::isInitialized() const {
    cor::ObjectLocker ol(mLabelTableMutex, "IsInitialized");
    return mLabelStateTable.find(mainBranchName()) != mLabelStateTable.end();
}


void DatabaseImp::verifyInitialized() const {
    if (!isInitialized())
        throw cor::Exception("DatabaseImp is not initialized");
}
} //  end namespace
