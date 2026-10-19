//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//
#pragma once

#include "branch_imp.h"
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
    std::pair<bool, TagPtr> createTagAtVersion(const std::string& tagName,
        const Version& version,
        bool internal,
        const cor::TimeRange& limits = cor::TimeRange(cor::Time::negativeInf(), cor::Time::positiveInf()));
    std::pair<bool, TagPtr> createTagFromTag(const std::string& tagName,
        const std::string& sourceTagName,
        bool internal,
        const cor::TimeRange& limits = cor::TimeRange(cor::Time::negativeInf(), cor::Time::positiveInf()));
    std::pair<bool, TagPtr> createTagOfBranchHead(const std::string& tagName,
       const std::string& branchName,
       bool internal,
       const cor::TimeRange& limits = cor::TimeRange(cor::Time::negativeInf(), cor::Time::positiveInf()));
    // delete the tag of the given name; returns whether tag was found.
    // This puts the root of the tag in the garbage, which will result
    // in all files unique to the tag being deleted.
    bool deleteTag(const std::string& tagName);
    bool deleteTag(TagPtr tag) { return deleteTag(tag->getLiteral()); }
    // remove all labels (recursively) found in this that are not in source
    CopyStats trimLabels(Database& source);
    CopyStats trimTags(const std::set<std::string>& tagSet);
    TagImpPtr getTagImp(TagPtr tag);
    TagImpPtr getTagImp(const std::string& tagName);

    // ---- Branches
    std::pair<bool, BranchPtr> getBranch(const std::string& branchName, BranchFlag flag = eExists);
    BranchPtr getMain();
    void getBranches(std::set<std::string>& branches);
    BranchPtr createBranch(const std::string& newBranchName,
        const std::string& originBranch = mainBranchName());
    BranchPtr createBranchAtVersion(const std::string& newBranchName,
        const Version& version);
    BranchPtr createBranchFromTag(const std::string& newBranchName,
        const std::string& tagName);
    bool deleteBranch(const std::string& branchName);
    CopyStats trimBranches(const std::set<std::string> &branchSet);

    // ---- Synchronization
    static CopyStats syncBranch(const std::string& branchName,
        Database* source,
        Database* destination,
        SyncDirection direction);
    static CopyStats syncTag(TagImpPtr tag,
        Database* source,
        Database* destination,
        SyncDirection direction);

    BranchImpPtr getBranchImp(const std::string& branchName);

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
    bool versionInUse(const TableAddress& nodeAddress);

    void getUnusedVersions(const TableAddress& ta, MetaDataMap diffs);

    virtual void writeFile(const std::vector<unsigned char>& data,
                           const TableAddress& tableAddress,
                           FileType fileType);
    virtual void readFile(std::vector<unsigned char>& data,
                          const TableAddress& tableAddress,
                          FileType fileType) const;

    virtual bool getMetadata(MetaDataMap metaDataMap, const TableAddress& ta) const;
    virtual void persistMetadata(MetaDataMap metaDataMap, const TableAddress& ta) const;

    virtual bool getColumnMap(ColumnHashMap columnHashMap, const TableAddress& ta) const;
    virtual void persistColumnMap(ColumnHashMap columnHashMap, const TableAddress& ta) const;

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

    // finds columnId's own AddressResolver by scanning every branch's and
    // tag's ColumnTable (columns are identified by a globally-unique
    // ColumnId, not scoped to one branch/tag). Returns this database's
    // default if columnId is empty, or if it is not found in any live
    // ColumnTable (e.g. a deleted column whose data is only now being
    // garbage-collected -- its resolver can no longer matter).
    AddressResolver findColumnAddressResolver(const ColumnId& columnId) const;

    // send all data in journals to indexed storage; will block
    // until access is available to perform this action based on
    // data contents of all journals. This is not threadsafe, and
    // should only be called by the JournalThread.
    void flushJournals();

    Garbage& getGarbage() { return mGarbageCollector; }
    const Garbage& getGarbage() const { return mGarbageCollector; }

    // delete a root of the given version (probably a tag) though top-down
    // iteration; returns number of files deleted
    size_t deleteRoot(const TableAddress& root);

    const FileNamer& getFileNamer() const { return mFileNamer; }

    // make branch or tag on this look like remote; returns number of files transferred
    CopyStats pull(const DatabasePtr remote, const std::string& label);

    // make this look like remote, optionally including trimming of tags and branches
    CopyStats pullAll(const DatabasePtr remote, bool trim = true);

    // make branch or tag on remote look like this; returns number of files transferred
    CopyStats push(const DatabasePtr remote, const std::string& label);

    // make remote look like this, optionally including trimming of tags and branches
    CopyStats pushAll(const DatabasePtr remote, bool trim = true);

    std::vector<unsigned int> getPeriods() const
    {
        return getAddressResolver().integerPeriods(0);
    }
    muuid::uuid getFingerprint() const { return mFingerprint; }

    TagPtr getTag(const std::string& tagName);

    // fetch the named tag; if tag does not exit, table will be false
    MetaDataTable getTagMetaData(const std::string& tagName);

    size_t totalNodeCount();

    DatabaseImp& getImp() { return *this; }
    const DatabaseImp& getImp() const { return *this; }

    void addTag(TagImpPtr newTag);
    void removeTagInternal(TagImp* erasedTag);

    void addBranch(BranchImpPtr newBranch);
    void removeBranchInternal(BranchImp* erasedBranch);

protected:
    muuid::uuid mFingerprint;
    nabu::AddressResolver mAddressResolver;

    FileNamer mFileNamer;

    Garbage mGarbageCollector;

    // must hold to access either tags or branches
    mutable cor::MMutex mLabelMutex;

    typedef std::map<std::string, TagImpPtr> TagImpTable;
    TagImpTable mTagImpTable;
    // this is the non-public set of tags used to determine
    // data lifetime, manipulated by the TagImp destructor so
    // that the TagImp's lifetime equates to the data lifetime
    typedef std::set<TagImp*> TagImpSet;
    TagImpSet mTagImpInternalTable;

    typedef std::map<std::string, BranchImpPtr> BranchTable;
    BranchTable mBranchTable;
    // this is the non-public set of branches used to determine
    // data lifetime, manipulated by the BranchImp destructor so
    // that the BranchImp's lifetime equates to the data lifetime
    typedef std::set<BranchImp*> BranchImpSet;
    BranchImpSet mBranchImpInternalTable;

    BranchImpPtr getMainBranch();

    // find the initial version of all branches,
    // and flush the journals for each branch
    void initializeBranches();

    // find the initial version of all tags
    void initializeTags();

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

