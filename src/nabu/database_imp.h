//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//
#pragma once

#include "label_imp.h"
#include "label_state.h"
#include <mcor/muuid.h>

#include "async_status.h"

#include "address_resolver.h"
#include "database.h"
#include "garbage.h"
#include "io_op_imp.h"
#include "journal_thread.h"

namespace nabu
{

/** class DatabaseImp
 *
 */
class DatabaseImp : public Database
{
public:
    DatabaseImp(const std::string& rootDirectory);
    virtual ~DatabaseImp();

    // stops the garbage collector and waits for any asynchronous walk;
    // a subclass's destructor calls this first
    void shutdown();

    // ---- Database implementation
    const std::string& getInstanceName() const
    {
        throw cor::Exception("Database::GetInstanceName() -- called on concrete database object");
    }

    std::string getDescriptiveLiteral() const
    {
        return mUrl.getLiteral();
    }

    // ---- Tags
    void getTags(std::set<std::string>& tags);
    std::pair<bool, LabelPtr> createTagAtVersion(const std::string& tagName,
        const Version& version,
        bool internal,
        const cor::TimeRange& limits = cor::TimeRange(cor::Time::negativeInf(), cor::Time::positiveInf()));
    std::pair<bool, LabelPtr> createTagFromTag(const std::string& tagName,
        const std::string& sourceTagName,
        bool internal,
        const cor::TimeRange& limits = cor::TimeRange(cor::Time::negativeInf(), cor::Time::positiveInf()));
    std::pair<bool, LabelPtr> createTagOfBranchHead(const std::string& tagName,
       const std::string& branchName,
       bool internal,
       const cor::TimeRange& limits = cor::TimeRange(cor::Time::negativeInf(), cor::Time::positiveInf()));
    // see Database::deleteTag()/cor::RWLock::writeLock(int) for the
    // 'timeout' convention
    bool deleteTag(const std::string& tagName, int timeout = 0);
    CopyStats trimTags(const std::set<std::string>& tagSet, int timeout = 0);
    LabelStatePtr getTagState(LabelPtr tag);
    LabelStatePtr getTagState(const std::string& tagName);

    // ---- Branches
    std::pair<bool, LabelPtr> getBranch(const std::string& branchName, BranchFlag flag = eExists);
    LabelPtr getMain();
    void getBranches(std::set<std::string>& branches);
    LabelPtr createOrReturnBranch(const std::string& newBranchName,
        const std::string& originBranch = mainBranchName());
    LabelPtr createBranchFromTag(const std::string& newBranchName,
        const std::string& tagName);
    // see Database::deleteTag()/cor::RWLock::writeLock(int) for the
    // 'timeout' convention
    bool deleteBranch(const std::string& branchName, int timeout = 0);
    CopyStats trimBranches(const std::set<std::string> &branchSet, int timeout = 0);

    // ---- Synchronization
    static CopyStats syncBranch(const std::string& branchName,
        Database* source,
        Database* destination,
        SyncDirection direction);
    static CopyStats syncTag(LabelStatePtr tag,
        Database* source,
        Database* destination,
        SyncDirection direction);

    LabelStatePtr getBranchState(const std::string& branchName);

    // create a brand-new database
    // throws if one already exists
    void createNew(const nabu::AddressResolver& addressResolver);
    // tries to create a brand-new database
    // if fingerprint is zero, a random fingerprint will be assigned
    // returns false an database already exists
    bool tryCreateNew(const nabu::AddressResolver& addressResolver, muuid::uuid fingerprint = muuid::uuid());

    // make a brand-new database compatible with remote; transfers no branches
    void clone(const DatabasePtr remote);

    // initialize the database; must be called before operations can begin
    void initialize();

    // set the metadate cache limit, in number of entries
    void setCacheLimit(int entries);

    // returns whether there is a database at root
    bool exists();

    // Create an access of the given type on the branch
    virtual AccessPtr createAccess(const std::string& branchName,
                                   const cor::BigNumberRange& timeRange,
                                   AccessType type);

    // Create read access of a tag
    virtual AccessPtr createTagAccess(const std::string& tagName,
                               const cor::BigNumberRange& timeRange);

    LabelPtr openLabel(const std::string& labelName, AccessType mode = eRead, int timeout = 0);

    // constructs the Access for Label::createAccess(); overridden by the
    // server, which uses its own AccessImp subclass
    virtual AccessPtr makeAccess(std::shared_ptr<LabelImp> label,
                                 const muuid::uuid& handle,
                                 AccessType type,
                                 const cor::BigNumberRange& timeRange);

    // erases a label: removes it from mLabelStateTable and the global
    // root, marks it deleted, and puts its head in the garbage. Called
    // only by the destructor of a removed, write-opened LabelImp
    void eraseLabel(LabelStatePtr label);

    // returns whether the given node (data or metadata) is in use by any
    // branch or tag
    bool versionInUse(const NodeAddress& nodeAddress);

    // drops the intent shared by files copied in; called once no sync
    // is under way
    void releaseCopyIntent();

    void getUnusedVersions(const NodeAddress& ta, MetaDataMap diffs);
    // the version of the node at 'nodeAddress' in 'head'; invalid if none
    Version lookupInHead(MetaDataTable head, const NodeAddress& nodeAddress);
    // whether the label head of version 'head' uses the node
    bool headUses(const Version& head, const NodeAddress& nodeAddress);

    virtual void writeFile(const std::vector<unsigned char>& data,
                           const NodeAddress& tableAddress,
                           FileType fileType);
    virtual void readFile(std::vector<unsigned char>& data,
                          const NodeAddress& tableAddress,
                          FileType fileType) const;

    virtual bool getMetadata(MetaDataMap metaDataMap, const NodeAddress& ta) const;
    virtual void persistMetadata(MetaDataMap metaDataMap, const NodeAddress& ta) const;

    virtual bool getDirectory(Directory directory, const NodeAddress& ta) const;
    virtual void persistDirectory(Directory directory, const NodeAddress& ta) const;

    void waitForGarbageEmpty();

    // NOTE: only one asynchronous action can be performed at a time

    // Start asynchronous cleaning of orphans
    void cleanOrphans();
    // Clean orphans synchronously, printing progress to stream
    AsyncStatus cleanOrphans(std::ostream& os);

    // Start asynchronous count of references to files that do not exist
    void countMissing();
    // Count missing files synchronously, printing progress to stream
    AsyncStatus countMissing(std::ostream& os);
    // **** private, but public due to implementation details; do not use this.
    void doCountMissing();

    // Start asynchronous update of file names to current version
    void updateFiles();

    // returns percentage of total asynchrounous activity and updates stats
    double percentDoneAsynchronous(AsyncStatus& stats);

    ChunkRow getPath(const cor::Time& in);
    cor::TimeRange getTime(const ChunkRow& in);

    const AddressResolver& getAddressResolver() const { return mAddressResolver; }

    // send all data in journals to indexed storage; will block
    // until access is available to perform this action based on
    // data contents of all journals. This is not threadsafe, and
    // should only be called by the JournalThread.
    void flushJournals();

    Garbage& getGarbage() { return mGarbageCollector; }
    const Garbage& getGarbage() const { return mGarbageCollector; }

    // delete a root of the given version (probably a tag) though top-down
    // iteration; returns number of files deleted
    size_t deleteRoot(const NodeAddress& root, GarbageCheck& check);

    const FileNamer& getFileNamer() const { return mFileNamer; }

    // make branch or tag on this look like remote; returns number of files transferred
    CopyStats pull(const DatabasePtr remote, const std::string& label);

    // make this look like remote, optionally including trimming of tags and branches
    CopyStats pullAll(const DatabasePtr remote, bool trim = true);

    // make branch or tag on remote look like this; returns number of files transferred
    CopyStats push(const DatabasePtr remote, const std::string& label);

    // make remote look like this, optionally including trimming of tags and branches
    CopyStats pushAll(const DatabasePtr remote, bool trim = true);

    std::vector<unsigned int> getDefaultPeriods() const
    {
        return getAddressResolver().integerPeriods(0);
    }
    muuid::uuid getFingerprint() const { return mFingerprint; }

    LabelPtr getTag(const std::string& tagName);

    // fetch the named tag; if tag does not exit, table will be false
    MetaDataTable getTagMetaData(const std::string& tagName);

    size_t totalNodeCount();

    DatabaseImp& getImp() { return *this; }
    const DatabaseImp& getImp() const { return *this; }

    // adds a label (branch or tag) to the table, unlocked; throws if a
    // label of this name already exists (either kind -- branches and tags
    // share one namespace). For bootstrap and load only -- creation goes
    // through claimLabel()
    void addLabel(LabelStatePtr newLabel);

    // write-opens 'newLabel' and registers it, returning the creator's
    // open; null if a label of this name already exists, which is then
    // returned in 'existing'
    LabelImpPtr claimLabel(LabelStatePtr newLabel, LabelStatePtr& existing);

    // discards a label whose creation failed, erasing it through its
    // creator's write open
    static void abandonCreate(LabelImpPtr& creator);

    // propagates a single label's version change into the single,
    // database-wide global root (the label-hash layers), persisting the
    // new root's "root.head" pointer. newLabelVersion invalid means the
    // label was deleted -- its leaf entry is cleared, and 'policy' is
    // ignored. The files written and replaced are recorded in 'intent',
    // for the caller to queue once this returns (intent.committed()).
    void updateGlobalRoot(const std::string& labelName, const Version& newLabelVersion, const Json::Value& policy,
                          GarbageIntent& intent);

    // resolves labelName through the single global root; returns that
    // label's current head Version (matching its LabelState::getVersion()),
    // or an invalid Version if no such label exists in the global root.
    Version lookupGlobalLabel(const std::string& labelName);

protected:
    muuid::uuid mFingerprint;
    nabu::AddressResolver mAddressResolver;

    FileNamer mFileNamer;

    // the current version of the single, database-wide global root (the
    // top of the label-hash layers); see updateGlobalRoot()
    Version mGlobalRootVersion;
    // guards mGlobalRootVersion and the global root's commit. Deliberately
    // separate from mLabelTableMutex: updateGlobalRoot() is called from
    // LabelState::persist(), itself called while a label's own per-label
    // mMutex is held (see LabelState::commit()), and mLabelTableMutex is
    // already taken in the opposite order elsewhere (e.g. versionInUse(),
    // which holds mLabelTableMutex while calling a label's own getHead(),
    // which takes that label's mMutex) -- sharing mLabelTableMutex here
    // would deadlock. This mutex is never acquired together with
    // mLabelTableMutex, a label's own mMutex, or a label's
    // getExistenceLock() in any order, so no such cycle is possible.
    mutable cor::MMutex mGlobalRootMutex;
    // creates the brand-new, empty global root and its "root.head"
    // pointer; called once, from tryCreateNew()
    void bootstrapGlobalRoot();
    // reads the "root.head" pointer into mGlobalRootVersion; called from
    // initialize()
    void loadGlobalRoot();
    // (re)writes the top-level "root.head" pointer to mGlobalRootVersion's
    // file, via the same random-temp-symlink-then-rename approach
    // LabelState::persist() uses for a label's own ".head" pointer
    void persistGlobalRoot();

    Garbage mGarbageCollector;

    // the intent that files copied in by writeFile() are recorded in
    GarbageIntentPtr copyIntent();
    cor::MMutex mCopyIntentMutex;
    GarbageIntentPtr mCopyIntent;
    size_t mCopies;

    // guards only mLabelStateTable's own container operations (find/
    // insert/erase) -- brief critical sections. Does NOT provide any
    // "safe to keep using what I found" guarantee once released; that is
    // what opening the label (LabelImp) is for.
    mutable cor::MMutex mLabelTableMutex;

    typedef std::map<std::string, LabelStatePtr> LabelStateTable;
    LabelStateTable mLabelStateTable;

    // the label of this name, unopened; null if there is none
    LabelStatePtr findLabelState(const std::string& labelName);

    // opens 'existing' for read; null if it is null or was erased. Throws
    // if it is a branch, or (requiredVersion given) a tag at a different
    // version
    static LabelPtr openExistingTag(LabelStatePtr existing, const Version* requiredVersion,
                                    const char* caller);

    // opens 'existing' for read; null if it is null or was erased. Throws
    // if it is a tag
    static LabelPtr openExistingBranch(LabelStatePtr existing, const char* caller);

    // builds tag 'tagName' as 'version' (or, if 'origin' is given, as that
    // branch's head) with the data outside 'limits' removed; returns its
    // creator open, or null if the name was claimed first (then in
    // 'existing') or the result is empty
    LabelImpPtr createLimitedTag(const std::string& tagName, const Version& version, LabelState* origin,
                                 bool internal, const cor::TimeRange& limits, LabelStatePtr& existing);

    // deletes every record within 'range' in every column of a branch
    void eraseRange(const std::string& branchName, const cor::TimeRange& range);

    // releases and deletes a branch made by createLimitedTag()
    void deleteTemporaryBranch(LabelPtr& tempBranch);

    // deletes every temporary label; called at startup
    void removeTemporaryLabels();

    // shared by deleteBranch()/deleteTag(); see the definition
    bool deleteLabel(const std::string& labelName, LabelType type, int timeout);

    // opens 'state' for read, waiting indefinitely; null if 'state' is
    // null or was deleted
    static LabelPtr openForRead(LabelStatePtr state);

    // write-opens a brand-new, not-yet-registered label; never waits
    static LabelImpPtr openToCreate(LabelStatePtr newLabel);

    // releases a creator's write open and returns a read open of the
    // same label in its place; null if it was deleted in between
    static LabelPtr finishCreate(LabelImpPtr& creator);

    // persists a just-claimed label, if any, abandoning it on failure
    static void persistCreated(LabelImpPtr& creator);

    LabelStatePtr getMainBranch();

    // populates mLabelStateTable by walking the global root's label-hash
    // layers (MetaDataTableImp::rootEnumerateLabels()), reading each
    // entry's policy to decide branch-vs-tag -- replaces the old
    // per-label ".head" symlink glob-scan now that there is only the one
    // "root.head" symlink in the whole system
    void initializeLabels();

    // returns if database is initialized
    bool isInitialized() const;
    // throws an exception if the database is not initialized
    void verifyInitialized() const;

    // used by file-based recursion routines to track progress
    AsyncStatus mAsyncData;

private:
    DatabaseImp(const DatabaseImp&);
    void operator=(const DatabaseImp&);
};


typedef std::shared_ptr<DatabaseImp> DatabaseImpPtr;

} // end namespace

