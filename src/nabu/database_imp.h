//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//
#pragma once

#include "label_imp.h"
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
    bool deleteTag(LabelPtr tag, int timeout = 0) { return deleteTag(tag->getLiteral(), timeout); }
    // remove all labels (recursively) found in this that are not in source
    CopyStats trimLabels(Database& source);
    CopyStats trimTags(const std::set<std::string>& tagSet, int timeout = 0);
    LabelImpPtr getTagImp(LabelPtr tag);
    LabelImpPtr getTagImp(const std::string& tagName);

    // ---- Branches
    std::pair<bool, LabelPtr> getBranch(const std::string& branchName, BranchFlag flag = eExists);
    LabelPtr getMain();
    void getBranches(std::set<std::string>& branches);
    LabelPtr createOrReturnBranch(const std::string& newBranchName,
        const std::string& originBranch = mainBranchName());
    LabelPtr createBranchAtVersion(const std::string& newBranchName,
        const Version& version);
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
    static CopyStats syncTag(LabelImpPtr tag,
        Database* source,
        Database* destination,
        SyncDirection direction);

    LabelImpPtr getBranchImp(const std::string& branchName);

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

    // creates an access by use of the database internals
    AccessPtr createInternalAccess(const std::string& branchName);

    // Create read access of a tag
    virtual AccessPtr createTagAccess(const std::string& tagName,
                               const cor::BigNumberRange& timeRange);

    // returns whether the given node (data or metadata) is in use by any
    // branch or tag
    bool versionInUse(const NodeAddress& nodeAddress);

    void getUnusedVersions(const NodeAddress& ta, MetaDataMap diffs);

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

    // finds columnName's own AddressResolver by scanning every branch's and
    // tag's ColumnTable (a column's identity is just its name, not scoped
    // to one branch/tag). Returns this database's default if columnName is
    // empty, or if it is not found in any live ColumnTable (e.g. a deleted
    // column whose data is only now being garbage-collected -- its
    // resolver can no longer matter).
    AddressResolver findColumnAddressResolver(const ColumnName& columnName) const;

    // send all data in journals to indexed storage; will block
    // until access is available to perform this action based on
    // data contents of all journals. This is not threadsafe, and
    // should only be called by the JournalThread.
    void flushJournals();

    Garbage& getGarbage() { return mGarbageCollector; }
    const Garbage& getGarbage() const { return mGarbageCollector; }

    // delete a root of the given version (probably a tag) though top-down
    // iteration; returns number of files deleted
    size_t deleteRoot(const NodeAddress& root);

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

    // adds a new label (branch or tag); throws if a label of this name
    // already exists (either kind -- branches and tags share one namespace)
    void addLabel(LabelImpPtr newLabel);

    // propagates a single label's version change into the single,
    // database-wide global root (the label-hash chain), persisting the
    // new root's "root.head" pointer. newLabelVersion invalid means the
    // label was deleted -- its leaf entry is cleared, and 'policy' is
    // ignored. Called from LabelImp::persist() (every version-changing
    // path already must call persist() for the change to become durable)
    // and from the 4 places a label is erased from mLabelImpTable.
    void updateGlobalRoot(const std::string& labelName, const Version& newLabelVersion, const Json::Value& policy);

    // resolves labelName through the single global root; returns that
    // label's current head Version (matching its LabelImp::getVersion()),
    // or an invalid Version if no such label exists in the global root.
    Version lookupGlobalLabel(const std::string& labelName);

protected:
    muuid::uuid mFingerprint;
    nabu::AddressResolver mAddressResolver;

    FileNamer mFileNamer;

    // the current version of the single, database-wide global root (the
    // top of the label-hash chain); see updateGlobalRoot()
    Version mGlobalRootVersion;
    // guards mGlobalRootVersion and the global root's commit. Deliberately
    // separate from mLabelTableMutex: updateGlobalRoot() is called from
    // LabelImp::persist(), itself called while a label's own per-label
    // mMutex is held (see LabelImp::commit()), and mLabelTableMutex is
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
    // LabelImp::persist() uses for a label's own ".head" pointer
    void persistGlobalRoot();

    Garbage mGarbageCollector;

    // guards only mLabelImpTable's own container operations (find/
    // insert/erase) -- brief critical sections. Does NOT provide any
    // "safe to keep using what I found" guarantee once released; that is
    // LabelImp::getExistenceLock()'s job (see the M5 writeup in the
    // rearch plan). A label marked isDeleted() stays in this table,
    // visible to GC-facing scans, until its existence lock's write-side
    // has finished draining every Access that was already open against
    // it; only then is it actually erased (see deleteBranch()/deleteTag()).
    mutable cor::MMutex mLabelTableMutex;

    typedef std::map<std::string, LabelImpPtr> LabelImpTable;
    LabelImpTable mLabelImpTable;

    // shared by deleteBranch()/deleteTag()/trimBranches()/trimTags(); see
    // its definition for the full sequence
    bool drainAndEraseLabel(const std::string& labelName, LabelImpPtr label, int timeout);

    LabelImpPtr getMainBranch();

    // populates mLabelImpTable by walking the global root's label-hash
    // chain (MetaDataTableImp::rootEnumerateLabels()), reading each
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

