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
#include <utility>
#include <vector>

#include <mcor/mfile.h>
#include <mcor/mmutex.h>
#include <mcor/strutil.h>
#include <mcor/thread_analysis.h>

#include "access_imp.h"
#include "label_imp.h"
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
                                                             mGlobalRootMutex("global_root_mutex"),
                                                             mGarbageCollector(*this),
                                                             mLabelTableMutex("label_mutex") {
    DEBUG_LOCAL("DatabaseImp::DatabaseImp() -- root %s\n", rootDirectory.c_str());
    LeakDetector::get().increment("DatabaseImp");
}


DatabaseImp::~DatabaseImp() {
    DEBUG_LOCAL("DatabaseImp destructor%s\n", "");

    LeakDetector::get().decrement("DatabaseImp");
}


void DatabaseImp::getTags(std::set<std::string> &tags) {
    tags.clear();
    cor::ObjectLocker rl(mLabelTableMutex, "DB " + getLiteral() + " getTags");

    LabelImpTable::const_iterator i = mLabelImpTable.begin();
    for (; i != mLabelImpTable.end(); ++i) {
        if (i->second->isBranch())
            continue;
        // avoid local temporary tags
        if (i->second->isTemporary())
            continue;

        tags.insert(i->first);
    }
}


std::pair<bool, LabelPtr> DatabaseImp::createTagAtVersion(const std::string &tagName,
                                const Version &version,
                                bool internal,
                                const cor::TimeRange &limits) {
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

    // check for existing label of this name (branches and tags share one
    // namespace). Scoped briefly, rather than held for this whole
    // function: addLabel() below may need to wait on a concurrently-
    // draining same-named delete (see its own comment), which in turn
    // needs this mutex to finish -- holding it here for the whole
    // function (as before M5) would deadlock against that wait.
    {
        cor::ObjectLocker rl(mLabelTableMutex, "DB " + getLiteral() + " createTagAtVersion");
        LabelImpTable::const_iterator i = mLabelImpTable.find(tagName);
        if ((i != mLabelImpTable.end()) && !i->second->isDeleted()) {
            if (i->second->isBranch())
                throw cor::Exception("DatabaseImp::createTagAtVersion -- '%s' is already in use by a branch",
                                     tagName.c_str());
            if (i->second->getVersion() == version) {
                return {false, i->second}; //  tag exists already
            }
            throw cor::Exception("DatabaseImp:::createTagAtVersion -- tag '%s' already exists at different version\n",
                                 tagName.c_str());
        }
        // else: either genuinely free, or a same-named delete is still
        // draining -- either way, fall through and let addLabel() below
        // sort it out (it waits for a draining entry, then retries)
    }

    // create new tag
    NodeAddress ta(ChunkRow(), version);
    ta.setLayer(AddressResolver::columnChainDepth());
    ta.setKind(AddressKind::eGeneric);
    MetaDataTable tagHead = Cache::get().find(*this, ta);

    // corner case; empty database
    if (tagHead->empty()) {
        printf("DatabaseImp::createTagAtVersion() -- ignoring tag of empty database\n");
        return {false, LabelPtr()};
    }

    LabelImpPtr r;

    // if this tag is limited in time, remove out-of-bound data
    if (!limits.isInfinite()) {
        const std::string tempBranchName = tagName + "_branch";
        nabu::LabelPtr tempBranch = createOrReturnBranch(tempBranchName);

        if (limits.first() != cor::Time::negativeInf()) {
            cor::TimeRange deleteTr(cor::Time::negativeInf(), limits.first());
            AccessPtr access = createAccess(tempBranchName, deleteTr, eWrite);
            access->open();
            IOOperationPtr op = access.createIOOperation(deleteTr, eIterateForwards);
            if (op) {
                std::vector<ColumnName> columns;
                access->getColumns(ColumnName(), columns);
                for (const ColumnName &column : columns) {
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
                std::vector<ColumnName> columns;
                access->getColumns(ColumnName(), columns);
                for (const ColumnName &column : columns) {
                    op->write(column, RecordVector());
                }
                op->commit();
            }
        }

        r = tempBranch->getImp().tagHead(tagName, internal);
        // tagHead() already called addLabel(r) itself, under its own
        // branch's mMutex (see its comment) -- doing it again here would
        // throw "already exists"
    } else {
        r = std::make_shared<LabelImp>(*this,
                                       tagName,
                                       eTag,
                                       internal ? eTemporary : ePublic,
                                       version
        );
        addLabel(r);
    }

    r->persist();

    DEBUG_LOCAL("DatabaseImp::createTagAtVersion tag %s added at version %s\n",
                tagName.c_str(),
                r->getHead()->getNodeAddress().getVersion().getLiteral().c_str());

    return {true, r};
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

    // check for existing label of this name. Scoped briefly -- see
    // createTagAtVersion()'s identical comment for why this must not be
    // held for this whole function.
    {
        cor::ObjectLocker rl(mLabelTableMutex, "DB " + getLiteral() + " CreateTagFromTag");
        LabelImpTable::const_iterator i = mLabelImpTable.find(tagName);
        if ((i != mLabelImpTable.end()) && !i->second->isDeleted()) {
            if (i->second->isBranch())
                throw cor::Exception("DatabaseImp::createTagFromTag -- '%s' is already in use by a branch",
                                     tagName.c_str());
            return {false, i->second};
        }
    }

    // create new tag
    NodeAddress ta(ChunkRow(), sourceTag->getVersion());
    ta.setLayer(AddressResolver::columnChainDepth());
    ta.setKind(AddressKind::eGeneric);
    MetaDataTable tagHead = Cache::get().find(*this, ta);

    // corner case; empty database
    if (tagHead->empty()) {
        printf("DatabaseImp::CreateTagFromTag() -- ignoring tag of empty database\n");
        return {false, LabelPtr()};
    }

    LabelImpPtr r;

    // if this tag is limited in time, remove out-of-bound data
    if (!limits.isInfinite()) {
        const std::string tempBranchName = tagName + "_branch";
        nabu::LabelPtr tempBranch = createOrReturnBranch(tempBranchName);
        tempBranch->moveHead(tagHead->getNodeAddress().getVersion());

        if (limits.first() != cor::Time::negativeInf()) {
            cor::TimeRange deleteTr(cor::Time::negativeInf(), limits.first() - cor::Time::iota());
            AccessPtr access = createAccess(tempBranchName, deleteTr, eWrite);
            access->open();
            IOOperationPtr op = access.createIOOperation(deleteTr, eIterateForwards);
            if (op) {
                std::vector<ColumnName> columns;
                access->getColumns(ColumnName(), columns);
                for (const ColumnName &column : columns) {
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
                std::vector<ColumnName> columns;
                access->getColumns(ColumnName(), columns);
                for (const ColumnName &column : columns) {
                    op->write(column, RecordVector());
                }
                op->commit();
            }
        }

        r = tempBranch->getImp().tagHead(tagName, internal);
        // tagHead() already called addLabel(r) itself -- see
        // createTagAtVersion()'s identical comment above
    } else {
        r = std::make_shared<LabelImp>(*this,
                                       tagName,
                                       eTag,
                                       internal ? eTemporary : ePublic,
                                       sourceTag->getVersion()
        );
        addLabel(r);
    }

    r->persist();

    DEBUG_LOCAL("DatabaseImp::CreateTagFromTag tag %s added at version %s\n",
                tagName.c_str(),
                r->getHead()->getNodeAddress().getVersion().getLiteral().c_str());

    return {true, r};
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


    // check for existing label of this name. Scoped briefly -- see
    // createTagAtVersion()'s identical comment for why this must not be
    // held for this whole function.
    {
        cor::ObjectLocker rl(mLabelTableMutex, "DB " + getLiteral() + " createTagOfBranchHead");
        LabelImpTable::const_iterator i = mLabelImpTable.find(tagName);
        if ((i != mLabelImpTable.end()) && !i->second->isDeleted()) {
            if (i->second->isBranch())
                throw cor::Exception("DatabaseImp::createTagOfBranchHead -- '%s' is already in use by a branch",
                                     tagName.c_str());
            return {false, i->second};
        }
    }

    LabelImpPtr branch = getBranchImp(branchName);
    if (!branch) {
        //printf("DatabaseImp::CreateTagOfBranchHead() -- branch '%s' does not exist\n", branchName.c_str());
        return {false, LabelPtr()};
    }

    LabelImpPtr r;

    // if this tag is limited in time, remove out-of-bound data
    if (!limits.isInfinite()) {
        const std::string tempBranchName = tagName + "_branch";
        nabu::LabelPtr tempBranch = createOrReturnBranch(tempBranchName);

        if (limits.first() != cor::Time::negativeInf()) {
            cor::TimeRange deleteTr(cor::Time::negativeInf(), limits.first());
            AccessPtr access = createAccess(tempBranchName, deleteTr, eWrite);
            access->open();
            IOOperationPtr op = access.createIOOperation(deleteTr, eIterateForwards);
            if (op) {
                std::vector<ColumnName> columns;
                access->getColumns(ColumnName(), columns);
                for (const ColumnName &column : columns) {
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
                std::vector<ColumnName> columns;
                access->getColumns(ColumnName(), columns);
                for (const ColumnName &column : columns) {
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
    // tagHead() (both branches above go through it) already called
    // addLabel(r) itself -- see createTagAtVersion()'s identical comment
    r->persist();

    DEBUG_LOCAL("DatabaseImp::CreateTagOfBranchHead tag %s added at version %s\n",
                tagName.c_str(),
                r->getVersion().getLiteral().c_str());

    return {true, r};
}


LabelPtr DatabaseImp::getTag(const std::string &tagName) {
    cor::ObjectLocker ol(mLabelTableMutex, "DB " + getLiteral() + " getTag");
    LabelImpTable::iterator i = mLabelImpTable.find(tagName);
    if ((i == mLabelImpTable.end()) || i->second->isBranch() || i->second->isDeleted())
        return LabelPtr();

    return i->second;
}


bool DatabaseImp::deleteTag(const std::string &tagName, int timeout) {
    LabelImpPtr tag;
    {
        cor::ObjectLocker rl(mLabelTableMutex, "DB " + getLiteral() + " DeleteTag");

        // check for existing tag
        // (this can't be const_iterator for pre C++11)
        LabelImpTable::iterator i = mLabelImpTable.find(tagName);
        if ((i == mLabelImpTable.end()) || i->second->isBranch() || i->second->isDeleted()) {
            DEBUG_LOCAL("DatabaseImp::DeleteTag branch %s -- tag %s not found\n",
                        getLiteral().c_str(),
                        tagName.c_str());
            return false;
        }
        tag = i->second;
    }

    //printf("DatabaseImp::DeleteTag tag %s deleted\n", tagName.c_str());
    return drainAndEraseLabel(tagName, tag, timeout);
}


CopyStats DatabaseImp::trimTags(const std::set<std::string> &tags, int timeout) {
    DEBUG_LOCAL("DatabaseImp::TrimTags database %s\n", getLiteral().c_str());

    // collect the names to remove first, under a brief lock, then drain
    // and erase each one individually (drainAndEraseLabel() takes its own
    // table lock per call, and must not be called while this function's
    // own iteration still holds it -- draining can block)
    std::vector<std::pair<std::string, LabelImpPtr>> toRemove;
    {
        cor::ObjectLocker rl(mLabelTableMutex, "DB " + getLiteral() + " TrimTags");
        for (LabelImpTable::iterator i = mLabelImpTable.begin(); i != mLabelImpTable.end(); i++) {
            if (i->second->isBranch() || i->second->isDeleted())
                continue;
            // if non-temporary tag does not exist in other branch
            if (!i->second->isTemporary() && (tags.find(i->first) == tags.end()))
                toRemove.push_back(*i);
        }
    }

    CopyStats r;
    for (auto &entry : toRemove) {
        if (drainAndEraseLabel(entry.first, entry.second, timeout))
            r.mTagsRemoved++;
    }

    return r;
}


LabelImpPtr DatabaseImp::getTagImp(LabelPtr tag) {
    return getTagImp(tag->getLiteral());
}


LabelImpPtr DatabaseImp::getTagImp(const std::string &tagName) {
    cor::ObjectLocker rl(mLabelTableMutex, "DB " + getLiteral() + " getTagImp");
    LabelImpTable::iterator i = mLabelImpTable.find(tagName);

    // SANITY -- a tag mid-deletion (isDeleted()) is treated the same as
    // not found at all: it stays in mLabelImpTable only so GC-facing
    // scans still see it while draining (see mLabelTableMutex's comment),
    // never as something a new caller should be able to attach to
    if ((i == mLabelImpTable.end()) || i->second->isDeleted())
        throw cor::Exception("DatabaseImp::GetTagImp -- tag implementation for '%s' not found", tagName.c_str());

    return i->second;
}


LabelImpPtr DatabaseImp::getBranchImp(const std::string &branchName) {
    DEBUG_LOCAL("DatabaseImp::GetBranchImp() -- %s\n", branchName.c_str());

    verifyInitialized();

    cor::ObjectLocker rl(mLabelTableMutex, "DB " + getLiteral() + " getBranchImp");
    LabelImpTable::iterator i = mLabelImpTable.find(branchName);
    if ((i != mLabelImpTable.end()) && i->second->isBranch() && !i->second->isDeleted())
        return i->second;
    return LabelImpPtr();
}


LabelPtr DatabaseImp::getMain() {
    return getBranchImp(mainBranchName());
}


void DatabaseImp::getBranches(std::set<std::string> &branches) {
    branches.clear();
    cor::ObjectLocker rl(mLabelTableMutex, "DB " + getLiteral() + " getBranches");

    LabelImpTable::const_iterator i = mLabelImpTable.begin();
    for (; i != mLabelImpTable.end(); ++i) {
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

    // Check for an existing label of this name and, if none, atomically
    // claim the name by inserting a brand-new LabelImp right there in
    // the same critical section as the check -- otherwise two concurrent
    // callers could both pass the check and both try to create one,
    // with the second losing a race inside addLabel() (a real, if
    // harmless, regression this fix avoids). Only the slow work
    // (moveHead()/refreshColumnTable()/persist() below) happens outside
    // the lock -- holding it across that, as across addLabel() itself,
    // risks deadlocking against a concurrently-draining same-named
    // delete (see addLabel()'s own comment); a draining collision here
    // is handled the same way addLabel() does, by waiting then retrying.
    LabelImpPtr r;
    for (;;) {
        LabelImpPtr draining;
        {
            cor::ObjectLocker ol(mLabelTableMutex, "DB " + getLiteral() + " CreateBranch");
            LabelImpTable::iterator i = mLabelImpTable.find(newBranchName);
            if (i != mLabelImpTable.end()) {
                if (!i->second->isDeleted()) {
                    if (!i->second->isBranch())
                        throw cor::Exception("CreateBranch -- '%s' is already in use by a tag", newBranchName.c_str());
                    return i->second;
                }
                draining = i->second;
            } else {
                r = std::make_shared<LabelImp>(*this, newBranchName, eBranch, ePublic);
                mLabelImpTable[newBranchName] = r;
                break;
            }
        }
        draining->getExistenceLock().writeLock(0);
        draining->getExistenceLock().unlock();
    }

    LabelImpPtr origin = getBranchImp(originBranch);
    if (!origin) {
        // roll back the claim above
        cor::ObjectLocker ol(mLabelTableMutex, "DB " + getLiteral() + " CreateBranch (rollback)");
        mLabelImpTable.erase(newBranchName);
        throw cor::Exception("CreateBranch -- no such origin '%s'", originBranch.c_str());
    }

    r->moveHead(origin->getHead()->getNodeAddress().getVersion());
    // same local tree as origin, now at origin's own head version -- the
    // same tree walk finds the identical, already-shared column directory
    r->refreshColumnTable();
    r->persist();

    return r;
}


LabelPtr DatabaseImp::createBranchAtVersion(const std::string &newBranchName,
                                   const Version &version) {
    DEBUG_LOCAL("DatabaseImp::CreateBranchAtVersion() -- %s at %s\n", newBranchName.c_str(),
                version.getLiteral().c_str());

    LabelImpPtr r;
    // scoped briefly -- see createOrReturnBranch()'s identical comment
    // for why addLabel() below must not be called while this is held
    {
        cor::ObjectLocker ol(mLabelTableMutex, "DB " + getLiteral() + " CreateBranch");
        LabelImpTable::iterator i = mLabelImpTable.find(newBranchName);
        if ((i != mLabelImpTable.end()) && !i->second->isDeleted()) {
            if (!i->second->isBranch())
                throw cor::Exception("CreateBranchAtVersion -- '%s' is already in use by a tag", newBranchName.c_str());
            r = i->second;
        }
    }

    if (!r) {
        // make sure user is not asking for an illegal name (like "main" or ".mike")
        std::string nameViolation;
        if (!FileNamer::validateLabelName(newBranchName, nameViolation)) {
            throw cor::Exception("CreateBranchAtVersion -- branch name '%s' is invalid: %s", newBranchName.c_str(),
                                 nameViolation.c_str());
        }

        r = std::make_shared<LabelImp>(*this, newBranchName, eBranch, ePublic);
        addLabel(r);
    }

    r->moveHead(version);
    r->persist();

    return r;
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

    // atomically check-or-claim -- see createOrReturnBranch()'s identical comment
    LabelImpPtr r;
    for (;;) {
        LabelImpPtr draining;
        {
            cor::ObjectLocker ol(mLabelTableMutex, "DB " + getLiteral() + " CreateBranchFromTag");
            LabelImpTable::iterator i = mLabelImpTable.find(newBranchName);
            if (i != mLabelImpTable.end()) {
                if (!i->second->isDeleted()) {
                    if (!i->second->isBranch())
                        throw cor::Exception("CreateBranch -- '%s' is already in use by a tag", newBranchName.c_str());
                    return i->second;
                }
                draining = i->second;
            } else {
                r = std::make_shared<LabelImp>(*this, newBranchName, eBranch, ePublic);
                mLabelImpTable[newBranchName] = r;
                break;
            }
        }
        draining->getExistenceLock().writeLock(0);
        draining->getExistenceLock().unlock();
    }

    LabelImpPtr origin = getTagImp(tagName);
    if (!origin) {
        cor::ObjectLocker ol(mLabelTableMutex, "DB " + getLiteral() + " CreateBranchFromTag (rollback)");
        mLabelImpTable.erase(newBranchName);
        throw cor::Exception("CreateBranch -- no such tag '%s'", tagName.c_str());
    }

    r->moveHead(origin->getVersion());

    return r;
}


bool DatabaseImp::deleteBranch(const std::string &branchName, int timeout) {
    // delete of main branch is not allowed
    if (branchName == mainBranchName())
        throw cor::Exception("main branch cannot be deleted");

    LabelImpPtr branch;
    {
        cor::ObjectLocker rl(mLabelTableMutex, "DB " + getLiteral() + " DeleteBranch");

        // check for existing branch
        LabelImpTable::iterator i = mLabelImpTable.find(branchName);
        if ((i == mLabelImpTable.end()) || !i->second->isBranch() || i->second->isDeleted()) {
            DEBUG_LOCAL("DatabaseImp::DeleteBranch database %s -- branch %s not found\n",
                        getLiteral().c_str(),
                        branchName.c_str());
            return false;
        }
        branch = i->second;
    }

    //printf("DatabaseImp::DeleteBranch branch %s deleted\n", branchName.c_str());
    return drainAndEraseLabel(branchName, branch, timeout);
}


CopyStats DatabaseImp::trimBranches(const std::set<std::string> &branches, int timeout) {
    DEBUG_LOCAL("DatabaseImp::trimBranches database %s\n", getLiteral().c_str());

    // collect the names to remove first, under a brief lock, then drain
    // and erase each one individually -- see trimTags() for why
    std::vector<std::pair<std::string, LabelImpPtr>> toRemove;
    {
        cor::ObjectLocker rl(mLabelTableMutex, "DB " + getLiteral() + " trimBranches");
        for (LabelImpTable::iterator i = mLabelImpTable.begin(); i != mLabelImpTable.end(); i++) {
            if (!i->second->isBranch() || i->second->isDeleted())
                continue;
            // if non-temporary branch does not exist in other database
            if (!i->second->isTemporary() && (branches.find(i->first) == branches.end()))
                toRemove.push_back(*i);
        }
    }

    CopyStats r;
    for (auto &entry : toRemove) {
        if (drainAndEraseLabel(entry.first, entry.second, timeout))
            r.mBranchesRemoved++;
    }

    return r;
}


// marks 'label' deleted, acquires its getExistenceLock() write-side
// (waiting up to 'timeout' seconds -- see cor::RWLock::writeLock(int))
// to drain any Access already open against it, then erases 'labelName'
// from mLabelImpTable and the global root. On timeout, rolls back the
// deleted-mark and returns false, leaving 'label' exactly as it was.
bool DatabaseImp::drainAndEraseLabel(const std::string &labelName, LabelImpPtr label, int timeout) {
    label->remove();

    if (!label->getExistenceLock().writeLock(timeout)) {
        label->cancelRemove();
        return false;
    }

    {
        cor::ObjectLocker ol(mLabelTableMutex, "DB " + getLiteral() + " drainAndEraseLabel");
        size_t erased = mLabelImpTable.erase(labelName);
    }
    updateGlobalRoot(labelName, Version(), Json::Value());

    label->getExistenceLock().unlock();
    return true;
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

        LabelImpPtr main = std::make_shared<LabelImp>(*this, mainBranchName(), eBranch, ePublic);
        addLabel(main);

        // this creates an empty root table file, and the symlink to it.
        // The bootstrap Column's own resolver is never consulted (rootCommit()
        // returns immediately for an empty column), so the database default
        // is just a placeholder here.
        Column bootstrapColumn(ColumnName(), getAddressResolver());
        getMainBranch()->commit(bootstrapColumn, std::map<ChunkRow, Garbage::Entry>(), cor::TimeRange());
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

    cor::ObjectLocker ol(mLabelTableMutex, "Initialize");

    loadGlobalRoot();
    initializeLabels();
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
                          const cor::BigNumberRange &timeRangeIn,
                          AccessType type) {
    DEBUG_LOCAL("DatabaseImp::CreateAccess %s on branch %s\n", timeRangeIn.print().c_str(), branchName.c_str());

    verifyInitialized();

    AccessPtr newAccess;

    LabelImpPtr branch = getBranchImp(branchName);
    if (branch) {
        cor::BigNumberRange timeRange = timeRangeIn;

        try {
            newAccess.reset(new AccessImp(branch,
                                          muuid::uuid::random(),
                                          type,
                                          timeRange));
        } catch (const cor::Exception &err) {
            // can happen if the branch was deleted concurrently, between
            // getBranchImp() finding it above and AccessImp's constructor
            // acquiring its existence lock -- see the M5 writeup in the
            // rearch plan. Equivalent to "branch not found" for this call.
            printf("Could not create access at branch '%s': %s\n", branchName.c_str(), err.what());
        }
    } else {
        printf("Could not create access at branch '%s': branch not found\n", branchName.c_str());
    }

    return newAccess;
}


AccessPtr DatabaseImp::createInternalAccess(const std::string &branchName) {
    DEBUG_LOCAL("DatabaseImp::CreateInternalAccess on branch %s\n", branchName.c_str());

    verifyInitialized();

    AccessPtr newAccess;

    LabelImpPtr branch = getBranchImp(branchName);
    if (branch) {
        newAccess.reset(new AccessImp(branch,
                                      muuid::uuid::random()));
    } else {
        printf("Could not create internal access of branch '%s': branch not found\n", branchName.c_str());
    }

    return newAccess;
}


AccessPtr DatabaseImp::createTagAccess(const std::string &tagName,
                             const cor::BigNumberRange &timeRangeIn) {
    DEBUG_LOCAL("DatabaseImp::CreateTagAccess %s tag '%s'\n", timeRangeIn.print().c_str(), tagName.c_str());

    verifyInitialized();

    AccessPtr newAccess;
    cor::BigNumberRange timeRange = timeRangeIn;

    // getTagImp() throws if the tag doesn't exist, or (per the isDeleted()
    // check added there for M5) is concurrently being deleted; both, plus
    // a delete that lands between getTagImp() and AccessImp's own
    // existence-lock acquisition (see the M5 writeup), are expected,
    // non-atomic races here -- this whole call is effectively a trylock()
    // on tags.
    try {
        LabelImpPtr tag = getTagImp(tagName);
        newAccess.reset(new AccessImp(tag,
                                      muuid::uuid::random(),
                                      eRead,
                                      timeRange));
        //printf("DatabaseImp::CreateAccess %s on tag '%s'\n", newAccess->GetHandle().string().c_str(), tagName.c_str());
    } catch (const cor::Exception &err) {
        printf("Could not create access at tag '%s': %s\n", tagName.c_str(), err.what());
    }

    return newAccess;
}


void DatabaseImp::writeFile(const std::vector<unsigned char> &buffer,
                       const NodeAddress &tableAddress,
                       FileType fileType) {
    std::string destinationFile = getFileNamer().nameOf(tableAddress, fileType);

    cor::filesystem::makePath(destinationFile);
    cor::File file(destinationFile, O_WRONLY | O_CREAT | O_TRUNC);
    file.writeAll((const char *) buffer.data(), buffer.size());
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

    metaDataMap->persist(fn, ta.getLayer(), (size_t) ta.getKind(), ta.getColumn().getLiteral());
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

    directory->persist(fn, ta.getLayer(), (size_t) ta.getKind());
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
                            meta->persist(s, depth, kind, column);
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
            nftw(mDataBase.getFileNamer().getRoot().c_str(),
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
        mAsyncData.setTotal(0);
        mAsyncData.setProcessed(0);
        nftwData = &mAsyncData;
        nftw(getFileNamer().getRoot().c_str(), countFileNode, maxNumberOpenFds, FTW_PHYS);

        // now iterate all files and delete them
        mAsyncData.setCount(0);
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
    mAsyncData = AsyncStatus();

    // count the total nodes. Snapshot the LabelImpPtrs under the table
    // lock, then release it before touching any label's own mMutex
    // (getColumns()/getHead() each take it) -- holding mLabelTableMutex
    // across that, as before M5, risks an AB-BA deadlock against
    // anything that takes a label's mMutex before wanting
    // mLabelTableMutex (e.g. LabelImp::tagHead()'s own addLabel() call).
    size_t total = 0;
    std::vector<LabelImpPtr> labels;
    {
        cor::ObjectLocker ol(mLabelTableMutex, "countMissing");
        for (auto &kv : mLabelImpTable)
            labels.push_back(kv.second);
    }
    for (const LabelImpPtr &label : labels) {
        ColumnTable columnTable(nullptr);
        label->getColumns(columnTable);
        total += label->getHead()->rootTotalSize(*this, columnTable);
    }
    mAsyncData.setTotal(total);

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
    DEBUG_LOCAL("DatabaseImp::doCountMissing() -- %s\n", getFileNamer().getRoot().c_str());

    try {
        // snapshot under the table lock, then release it before calling
        // into any label's own mMutex -- see countMissing()'s comment
        std::vector<LabelImpPtr> labels;
        {
            cor::ObjectLocker rl(mLabelTableMutex, "DB " + getLiteral() + " countMissing");
            for (auto &kv : mLabelImpTable)
                labels.push_back(kv.second);
        }
        for (const LabelImpPtr &label : labels)
            label->countMissing(mAsyncData);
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


void DatabaseImp::updateFiles() {
    if (mAsyncData.setRunning(true)) {
        throw cor::Exception("Operation is already in progress");
    }

    // DEFENSIVE
    verifyInitialized();

    // zero out existing results
    mAsyncData = AsyncStatus();

    // first, count the number of files
    nftwData = &mAsyncData;
    nftw(getFileNamer().getRoot().c_str(), countFileNode, maxNumberOpenFds, FTW_PHYS);

    // now iterate all files and delete them
    mAsyncData.setCount(0);
    mAsyncData.setProcessed(0);

    // spawn a thread to test all nodes
    UpdateFilesThread *thread = new UpdateFilesThread(*this, mAsyncData);
    thread->startDetached();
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
    std::vector<LabelImpPtr> labels;
    {
        cor::ObjectLocker rl(mLabelTableMutex, "DB " + getLiteral() + " FlushJournals");
        for (auto &kv : mLabelImpTable)
            labels.push_back(kv.second);
    }
    for (const LabelImpPtr &label : labels)
        label->flushJournals(); // no-op for a tag
}


size_t DatabaseImp::deleteRoot(const NodeAddress &rootAddress) {
    DEBUG_LOCAL("DatabaseImp::DeleteRoot() %s\n", rootAddress.getLiteral().c_str());

    verifyInitialized();

    if (!rootAddress.isRoot()) {
        throw cor::Exception("DatabaseImp::DeleteRoot() -- '%s' is not a root\n", rootAddress.getLiteral().c_str());
    }

    // if this root is being used, go no further; nothing to delete.
    if (versionInUse(rootAddress))
        return 0;

    NodeAddress ta = rootAddress;
    ta.setLayer(AddressResolver::columnChainDepth());
    ta.setKind(AddressKind::eGeneric);
    MetaDataTable root = Cache::get().at(*this, ta);

    size_t r = 0;
    if (root) {
        // check each label (branch and tag) to delete anything
        // dereferenced by this root. Snapshot under the table lock, then
        // release it before calling getColumns() -- see countMissing()'s
        // identical comment.
        std::vector<LabelImpPtr> labels;
        {
            cor::ObjectLocker ol(mLabelTableMutex, "DB " + getLiteral() + " deleteRoot");
            for (auto &kv : mLabelImpTable)
                labels.push_back(kv.second);
        }
        for (const LabelImpPtr &label : labels) {
            ColumnTable columnTable(nullptr);
            label->getColumns(columnTable);
            r += root->rootDeleteUnused(*this, columnTable);
        }

        std::string s = mFileNamer.nameOf(root->getNodeAddress(), FileType::eMetaData);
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
        // themselves, briefly -- holding it here across all of them (as
        // before M5) risks deadlocking against addLabel()'s wait for a
        // concurrently-draining same name (see its own comment). The
        // data-integrity concern described above is handled by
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
                ColumnTable columnTable(nullptr);
                remoteTag->getColumns(columnTable);
                n += rootOfSync->rootPullUniqueNodes(*remote, *this, columnTable);

                // see the matching comment in pullAll()'s own tag loop
                {
                    LabelPtr existing = getTag(label);
                    if (existing && existing->getVersion() != remoteTag->getVersion())
                        deleteTag(label);
                }

                auto [isNew, newTag] = createTagAtVersion(label, remoteTag->getVersion(), false); // not internal
                n.mTagsAdded += isNew;

                if (newTag)
                    newTag->getImp().setColumns(columnTable);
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
                ColumnTable columnTable(nullptr);
                localTag->getColumns(columnTable);
                n += rootOfSync->rootPullUniqueNodes(*remote, *this, columnTable);

                // if a tag of this name already exists here at a
                // DIFFERENT version, the source's tag of that name was
                // deleted and recreated (or otherwise retargeted) since
                // the last sync -- replace the stale local tag rather
                // than letting createTagAtVersion() throw, since the
                // whole point of pull is to make this look like remote
                {
                    LabelPtr existing = getTag(tagName);
                    if (existing && existing->getVersion() != localTag->getVersion())
                        deleteTag(tagName);
                }

                auto [isNew, newTag] = createTagAtVersion(tagName, localTag->getVersion(), false); // not internal
                n.mTagsAdded += isNew;

                if (newTag)
                    newTag->getImp().setColumns(columnTable);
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
        LabelImpTable::const_iterator i = mLabelImpTable.find(label);
        if ((i != mLabelImpTable.end()) && i->second->isTag())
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
        std::vector<LabelImpPtr> branchLabels, tagLabels;
        {
            cor::ObjectLocker ol(mLabelTableMutex, "BranchPush");
            for (auto &kv : mLabelImpTable) {
                if (kv.second->isBranch())
                    branchLabels.push_back(kv.second);
                else
                    tagLabels.push_back(kv.second);
            }
        }

        for (const LabelImpPtr &label : branchLabels)
            n += syncBranch(label->getLiteral(), this, remote.get(), ePush);
        // remove all branches at destination (remote) that are not at source (here)
        std::set<std::string> branches;
        getBranches(branches);
        if (trim) {
            n += remote->trimBranches(branches);
        }

        for (const LabelImpPtr &label : tagLabels)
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


LabelImpPtr DatabaseImp::getMainBranch() {
    cor::ObjectLocker ol(mLabelTableMutex, "GetMainBranch");
    LabelImpTable::iterator it = mLabelImpTable.find(mainBranchName());
    if ((it != mLabelImpTable.end()) && it->second->isBranch())
        return it->second;

    return LabelImpPtr(); // database is not initialized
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
        MetaDataTable root = Cache::get().find(*this, ta);

        std::vector<DirectoryEntry> entries;
        root->rootEnumerateLabels(*this, entries);

        DEBUG_LOCAL("DatabaseImp::InitializeLabels() -- found %zu labels\n", entries.size());

        cor::ObjectLocker ol(mLabelTableMutex, "InitializeLabels");

        for (const DirectoryEntry &entry : entries) {
            try {
                LabelType labelType = stringToLabelType(entry.mPolicy["labelType"].asString());
                TagType tagType = stringToTagType(entry.mPolicy["tagType"].asString());

                LabelImpPtr r = std::make_shared<LabelImp>(*this, entry.mName, labelType, tagType, entry.mVersion);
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
    LabelImpPtr tag;
    {
        cor::ObjectLocker rl(mLabelTableMutex, "DB " + getLiteral() + " getTagMetaData");
        LabelImpTable::const_iterator i = mLabelImpTable.find(tagName);
        if ((i == mLabelImpTable.end()) || i->second->isBranch())
            return MetaDataTable();
        tag = i->second;
    }

    return tag->getHead();
}


size_t DatabaseImp::totalNodeCount() {
    // snapshot under the table lock, then release it before calling
    // totalSize() (which takes the label's own mMutex via getHead()) --
    // see countMissing()'s identical comment
    std::vector<LabelImpPtr> labels;
    {
        cor::ObjectLocker rl(mLabelTableMutex, "DB " + getLiteral() + " TotalNodeCount");
        for (auto &kv : mLabelImpTable)
            labels.push_back(kv.second);
    }

    size_t count = 0;
    for (const LabelImpPtr &label : labels)
        count += label->totalSize();

    return count;
}


void DatabaseImp::addLabel(LabelImpPtr newLabel) {
    DEBUG_LOCAL("DatabaseImp::AddLabel %s\n", newLabel->getLiteral().c_str());

    // a name collision with an isDeleted() entry means a concurrent
    // delete of this exact name is still draining (it stays in
    // mLabelImpTable, visible to GC, until drainAndEraseLabel() finishes
    // -- see mLabelTableMutex's comment and the M5 writeup in the rearch
    // plan). Rather than fail this create outright, wait for that drain
    // to actually finish (its own getExistenceLock() is the fence: once
    // acquirable, drainAndEraseLabel() has already erased the table
    // entry, by construction of its own lock ordering) and retry -- this
    // must release mLabelTableMutex while waiting, since the drain can
    // take a while and nothing else should stall on it.
    for (;;) {
        LabelImpPtr draining;
        {
            cor::ObjectLocker ol(mLabelTableMutex, "AddLabel");
            LabelImpTable::iterator i = mLabelImpTable.find(newLabel->getLiteral());
            if (i == mLabelImpTable.end()) {
                // still holding mLabelTableMutex: insert right here, so
                // nothing else can claim this name between the check and
                // the insert
                mLabelImpTable[newLabel->getLiteral()] = newLabel;
                return;
            }
            if (!i->second->isDeleted())
                throw nabu::FatalException(mUrl, "DatabaseImp::AddLabel() -- label %s already exists",
                                           newLabel->getLiteral().c_str());
            draining = i->second;
        }
        draining->getExistenceLock().writeLock(0);
        draining->getExistenceLock().unlock();
    }
}


void DatabaseImp::bootstrapGlobalRoot() {
    DEBUG_LOCAL("DatabaseImp::BootstrapGlobalRoot%s\n", "");

    Version bootstrapVersion;
    NodeAddress ta(ChunkRow(), bootstrapVersion);
    ta.setLayer(AddressResolver::globalRootLayer());
    ta.setKind(AddressKind::eGeneric);
    MetaDataTableImp *root = new MetaDataTableImp(ta);

    root->hashVersion();
    root->persist(*this);
    Cache::get().put(MetaDataTable(root));

    mGlobalRootVersion = root->getNodeAddress().getVersion();
    persistGlobalRoot();
}


void DatabaseImp::loadGlobalRoot() {
    DEBUG_LOCAL("DatabaseImp::LoadGlobalRoot%s\n", "");

    std::string symlinkName = mFileNamer.getRoot() + "/root.head";
    if (!cor::filesystem::exists(symlinkName))
        return; // not yet bootstrapped -- see tryCreateNew()/bootstrapGlobalRoot()

    std::string actualFile = cor::filesystem::followSymlink(symlinkName);
    mGlobalRootVersion = FileNamer::extractVersion(actualFile);
}


void DatabaseImp::persistGlobalRoot() {
    std::string symlinkName = mFileNamer.getRoot() + "/root.head";
    std::string tempSymlinkName = mFileNamer.getRoot() + "/" + muuid::uuid::random().string() + ".head";
    std::string newRootPath = "root." + mGlobalRootVersion.getLiteral() + ".met";
    cor::filesystem::createSymlink(tempSymlinkName, newRootPath);
    cor::filesystem::rename(tempSymlinkName, symlinkName);
}


void DatabaseImp::updateGlobalRoot(const std::string &labelName, const Version &newLabelVersion, const Json::Value &policy) {
    DEBUG_LOCAL("DatabaseImp::UpdateGlobalRoot %s -> %s\n", labelName.c_str(), newLabelVersion.getLiteral().c_str());

    cor::ObjectLocker ol(mGlobalRootMutex, "DB " + getLiteral() + " UpdateGlobalRoot");

    NodeAddress ta(ChunkRow(), mGlobalRootVersion);
    ta.setLayer(AddressResolver::globalRootLayer());
    ta.setKind(AddressKind::eGeneric);
    MetaDataTable root = Cache::get().find(*this, ta);

    MetaDataTableImp *newRoot = root->replicate();
    Cache::get().remove(root);

    newRoot->rootCommitLabel(*this, labelName, newLabelVersion, policy);
    newRoot->hashVersion();
    newRoot->persist(*this);

    Cache::get().put(MetaDataTable(newRoot));

    mGlobalRootVersion = newRoot->getNodeAddress().getVersion();
    persistGlobalRoot();

    // FileType::eRoot (not used here) tells Garbage::deleteSingleEntry()
    // to run the full per-label deleteRoot()/rootDeleteUnused() treatment,
    // which assumes per-label column-hash-chain semantics and would
    // misinterpret the global root as one, corrupting/crashing. The
    // global root's old version is just a stale ordinary metadata node --
    // nothing descends from it the way a label's own data does.
    mGarbageCollector.insert(Garbage::Entry(root->getNodeAddress(), FileType::eMetaData));
}


Version DatabaseImp::lookupGlobalLabel(const std::string &labelName) {
    cor::ObjectLocker ol(mGlobalRootMutex, "DB " + getLiteral() + " lookupGlobalLabel");

    NodeAddress ta(ChunkRow(), mGlobalRootVersion);
    ta.setLayer(AddressResolver::globalRootLayer());
    ta.setKind(AddressKind::eGeneric);
    MetaDataTable root = Cache::get().find(*this, ta);

    return root->lookupLabel(*this, labelName);
}


std::pair<bool, LabelPtr> DatabaseImp::getBranch(const std::string &branchName, BranchFlag flag) {
    DEBUG_LOCAL("DatabaseImp::getBranch() -- %s%s\n",
                branchName.c_str(),
                flag == eExists ? "" : " (create)");

    // no lock needed here: getBranchImp()/createOrReturnBranch() each
    // manage mLabelTableMutex themselves, briefly -- holding it across
    // both (as before M5) would deadlock against addLabel()'s wait for
    // a concurrently-draining same name (see its own comment)
    LabelPtr r = getBranchImp(branchName);
    if (!r && (flag == eCreate)) {
        return {true, createOrReturnBranch(branchName)};
    }
    return {false, r};
}


AddressResolver DatabaseImp::findColumnAddressResolver(const ColumnName &columnName) const {
    if (columnName.empty())
        return getAddressResolver();

    // check every live label. ColumnTable is itself keyed by name, so a
    // direct lookup suffices -- no linear scan needed now that a
    // column's identity is just its name (see column.h). Snapshot under
    // the table lock, then release it before calling getColumns() -- it
    // takes the label's own mMutex; see countMissing()'s identical
    // comment (this used to implicitly rely on its two callers already
    // holding mLabelTableMutex across this whole call -- now
    // self-contained).
    std::vector<LabelImpPtr> labels;
    {
        cor::ObjectLocker ol(mLabelTableMutex, "DB " + getLiteral() + " findColumnAddressResolver");
        for (auto &kv : mLabelImpTable)
            labels.push_back(kv.second);
    }

    for (const LabelImpPtr &label : labels) {
        ColumnTable columnTable(nullptr);
        label->getColumns(columnTable);
        ColumnTable::const_iterator ci = columnTable.find(columnName);
        if (ci != columnTable.end())
            return ci->second->getAddressResolver();
    }

    // not found in any live ColumnTable (e.g. a deleted column); nothing
    // else can determine its resolver, so fall back to the default
    return getAddressResolver();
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

    // check the global root's own small, fixed-shape chain (the root
    // itself, its labelChainDepth() intermediate layer(s), and its leaf)
    // -- not reachable from any label's own head, so the per-label checks
    // below would otherwise never recognize these files as in use. This
    // is deliberately narrow (just this one chain, not a full
    // reachability walk through every label into it) -- see M7 for that.
    {
        cor::ObjectLocker gl(mGlobalRootMutex, "DB " + getLiteral() + " VersionInUse (global root)");
        NodeAddress ta(ChunkRow(), mGlobalRootVersion);
        ta.setLayer(AddressResolver::globalRootLayer());
        ta.setKind(AddressKind::eGeneric);
        MetaDataTable globalRoot = Cache::get().find(*this, ta);
        if (globalRoot->globalRootReaches(*this, nodeAddress))
            return true;
    }

    // no live Column exists for a bare NodeAddress walked during garbage
    // collection -- reconstruct one (label-less; only its name and
    // resolver are used by lookupVersion()) so it can be passed the same
    // way a real Column is everywhere else. Safe to resolve to a single
    // column this way because nodeAddress.getColumn() is folded into this
    // node's own content hash (see NodeAddress::getColumn()'s comment) --
    // a version can only have come from the one column named here.
    Column nodeColumn(nodeAddress.getColumn(), findColumnAddressResolver(nodeAddress.getColumn()));

    // check every label. Snapshot under the table lock, then release it
    // before calling getHead() -- it takes the label's own mMutex; see
    // countMissing()'s identical comment.
    std::vector<LabelImpPtr> labels;
    {
        cor::ObjectLocker rl(mLabelTableMutex, "DB " + getLiteral() + " VersionInUse");
        for (auto &kv : mLabelImpTable)
            labels.push_back(kv.second);
    }
    for (const LabelImpPtr &label : labels) {
        Version v = label->getHead()->lookupVersion(*this, nodeColumn, nodeAddress.getTimePath());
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

    // no live Column exists for a bare NodeAddress here either -- see the
    // identical reconstruction in versionInUse()
    Column nodeColumn(ta.getColumn(), findColumnAddressResolver(ta.getColumn()));

    // snapshot under the table lock, then release it before calling
    // getHead() -- see versionInUse()'s identical comment
    std::vector<LabelImpPtr> labels;
    {
        cor::ObjectLocker rl(mLabelTableMutex, "DB " + getLiteral() + " getUnusedVersions");
        for (auto &kv : mLabelImpTable)
            labels.push_back(kv.second);
    }

    MetaDataMapImp::iterator j = diffs->begin();

    while (j != diffs->end()) {
        NodeAddress nodeAddress(j->second.mPath, j->second.mVersion);
        nodeAddress.setColumn(ta.getColumn());

        bool found = false;
        for (const LabelImpPtr &label : labels) {
            MetaDataTable head = label->getHead();
            Version v = head->lookupVersion(*this, nodeColumn, nodeAddress.getTimePath());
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
    ColumnTable columnTable(nullptr);
    sourceTemporaryTag->getColumns(columnTable);
    if (syncDirection == ePush) {
        try {
            copied += rootOfSync->rootPushUniqueNodes(source->getImp(), *destination, columnTable);
        } catch (const cor::Exception &err) {
            throw cor::Exception("Error pushing main: %s", err.what());
        }
    } else {
        try {
            copied += rootOfSync->rootPullUniqueNodes(*source, destination->getImp(), columnTable);
        } catch (const cor::Exception &err) {
            throw cor::Exception("Error pulling main: %s", err.what());
        }
    }

    // get the branch, or create it if it does not exist
    auto [isNew, destBranch] = destination->getBranch(branchName, eCreate);
    copied.mBranchesAdded += isNew;
    destBranch->setColumns(columnTable);
    destBranch->moveHead(sourceTemporaryTag->getVersion());
    destBranch->persist();

    source->deleteTag(sourceTemporaryTag->getLiteral());

    return copied;
}


CopyStats DatabaseImp::syncTag(LabelImpPtr tag,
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
    ColumnTable columnTable(nullptr);
    localTag->getColumns(columnTable);

    if (syncDirection == ePush) {
        try {
            copied += rootOfSync->rootPushUniqueNodes(source->getImp(), *destination, columnTable);
        } catch (const cor::Exception &err) {
            throw cor::Exception("0x%x: Error pushing tag %s: %s", cor::Thread::self(), tagName.c_str(), err.what());
        }
    } else {
        try {
            copied += rootOfSync->rootPullUniqueNodes(*source, destination->getImp(), columnTable);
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
        LabelPtr existing = destination->getTag(tagName);
        if (existing && existing->getVersion() != localTag->getVersion())
            destination->deleteTag(tagName);
    }

    auto [isNew, newTag] = destination->createTagAtVersion(tagName, localTag->getVersion(), false); // not internal
    copied.mTagsAdded += isNew;
    //printf("tag %s synced to %s\n", tagName.c_str(), destination->getLiteral().c_str());

    // see the matching comment in pullAll()'s own tag loop: createTagAtVersion()
    // never sets a column table of its own
    if (newTag)
        newTag->getImp().setColumns(columnTable);

    return copied;
}


bool DatabaseImp::isInitialized() const {
    cor::ObjectLocker ol(mLabelTableMutex, "IsInitialized");
    return mLabelImpTable.find(mainBranchName()) != mLabelImpTable.end();
}


void DatabaseImp::verifyInitialized() const {
    if (!isInitialized())
        throw cor::Exception("DatabaseImp is not initialized");
}
} //  end namespace
