//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//

#ifndef GICM_NABU_DATABASE_IMP_H
#define GICM_NABU_DATABASE_IMP_H
#include "branch_imp.h"
#include <mcor/muuid.h>

#include "async_status.h"

#include "database.h"
#include "garbage.h"
#include "io_op_imp.h"
#include "journal.h"
#include "journal_thread.h"
#include "time_path.h"
#include "time_scheme.h"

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
    const std::string& GetInstanceName() const
    {
        throw cor::Exception("Database::GetInstanceName() -- called on concrete database object");
    }

    std::string GetDescriptiveLiteral() const
    {
        return mUrl.GetLiteral();
    }

    // ---- Tags
    void GetTags(std::set<std::string>& tags);
    std::pair<bool, TagPtr> createTagAtVersion(const std::string& tagName,
        const Version& version,
        bool internal,
        const cor::TimeRange& limits = cor::TimeRange(cor::Time::NegativeInf(), cor::Time::PositiveInf()));
    std::pair<bool, TagPtr> createTagFromTag(const std::string& tagName,
        const std::string& sourceTagName,
        bool internal,
        const cor::TimeRange& limits = cor::TimeRange(cor::Time::NegativeInf(), cor::Time::PositiveInf()));
    std::pair<bool, TagPtr> createTagOfBranchHead(const std::string& tagName,
       const std::string& branchName,
       bool internal,
       const cor::TimeRange& limits = cor::TimeRange(cor::Time::NegativeInf(), cor::Time::PositiveInf()));
    // delete the tag of the given name; returns whether tag was found.
    // This puts the root of the tag in the garbage, which will result
    // in all files unique to the tag being deleted.
    bool DeleteTag(const std::string& tagName);
    bool DeleteTag(TagPtr tag) { return DeleteTag(tag->GetLiteral()); }
    // remove all labels (recursively) found in this that are not in source
    CopyStats trimLabels(Database& source);
    CopyStats trimTags(const std::set<std::string>& tagSet);
    TagImpPtr GetTagImp(TagPtr tag);
    TagImpPtr GetTagImp(const std::string& tagName);

    // ---- Branches
    std::pair<bool, BranchPtr> getBranch(const std::string& branchName, BranchFlag flag = eExists);
    BranchPtr GetMain();
    void GetBranches(std::set<std::string>& branches);
    BranchPtr CreateBranch(const std::string& newBranchName,
        const std::string& originBranch = MetaKey::MainBranch());
    BranchPtr CreateBranchAtVersion(const std::string& newBranchName,
        const Version& version);
    BranchPtr CreateBranchFromTag(const std::string& newBranchName,
        const std::string& tagName);
    bool DeleteBranch(const std::string& branchName);
    CopyStats trimBranches(const std::set<std::string> &branchSet);

    // ---- Synchronization
    static CopyStats SyncBranch(const std::string& branchName,
        Database* source,
        Database* destination,
        SyncDirection direction);
    static CopyStats SyncTag(TagImpPtr tag,
        Database* source,
        Database* destination,
        SyncDirection direction);

    BranchImpPtr GetBranchImp(const std::string& branchName);

    // create a brand-new database
    // throws if one already exists
    void CreateNew(const nabu::UtcTimeScheme& timeScheme);
    // tries to create a brand-new database
    // if fingerprint is zero, a random fingerprint will be assigned
    // returns false an database already exists
    bool TryCreateNew(const nabu::UtcTimeScheme& timeScheme, muuid::uuid fingerprint = muuid::uuid());

    // make a brand-new database compatible with remote; transfers no branches
    void clone(const DatabasePtr remote);

    // initialize the database; must be called before operations can begin
    void Initialize();

    // set the metadate cache limit, in number of entries
    void SetCacheLimit(int entries);

    // returns whether there is a database at root
    bool Exists();

    // Create an access of the given type on the branch
    virtual AccessPtr CreateAccess(const std::string& branchName,
                                   const cor::TimeRange& timeRange,
                                   AccessType type);

    // creates an access by use of the database internals
    AccessPtr CreateInternalAccess(const std::string& branchName);

    // Create read access of a tag
    virtual AccessPtr CreateTagAccess(const std::string& tagName,
                               const cor::TimeRange& timeRange);

    // returns whether the given node (data or metadata) is in use by any
    // branch or tag
    bool VersionInUse(const TableAddress& nodeAddress);

    void GetUnusedVersions(const TableAddress& ta, MetaDataMap diffs);

    virtual void WriteFile(const std::vector<unsigned char>& data,
                           const TableAddress& tableAddress,
                           FileType fileType);
    virtual void ReadFile(std::vector<unsigned char>& data,
                          const TableAddress& tableAddress,
                          FileType fileType) const;

    virtual bool GetMetadata(MetaDataMap metaDataMap, const TableAddress& ta) const;
    virtual void PersistMetadata(MetaDataMap metaDataMap, const TableAddress& ta) const;

    void WaitForGarbageEmpty();

    // NOTE: only one asynchronous action can be performed at a time

    // Start asynchronous cleaning of orphans
    void CleanOrphans();
    // Clean orphans synchronously, printing progress to stream
    AsyncStatus CleanOrphans(std::ostream& os);

    // Start asynchronous count of references to files that do not exist
    void CountMissing();
    // Count missing files synchronously, printing progress to stream
    AsyncStatus CountMissing(std::ostream& os);
    // **** private, but public due to implementation details; do not use this.
    void DoCountMissing();

    // Start asynchronous update of file names to current version
    void UpdateFiles();

    // returns percentage of total asynchrounous activity and updates stats
    double PercentDoneAsynchronous(AsyncStatus& stats);

    TimePath GetPath(const cor::Time& in);
    cor::TimeRange GetTime(const TimePath& in);
    // get all paths contained in the time range
    void GetPaths(std::vector<TimePath>& paths, const cor::TimeRange& timeRange) const
    {
        return mTimeScheme.GetPaths(paths, timeRange);
    }

    const UtcTimeScheme& GetTimeScheme() const { return mTimeScheme; }

    // send all data in journals to indexed storage; will block
    // until access is available to perform this action based on
    // data contents of all journals. This is not threadsafe, and
    // should only be called by the JournalThread.
    void FlushJournals();

    Garbage& GetGarbage() { return mGarbageCollector; }
    const Garbage& GetGarbage() const { return mGarbageCollector; }

    // delete a root of the given version (probably a tag) though top-down
    // iteration; returns number of files deleted
    size_t DeleteRoot(const TableAddress& root);

    const FileNamer& GetFileNamer() const { return mFileNamer; }

    // make branch or tag on this look like remote; returns number of files transferred
    CopyStats pull(const DatabasePtr remote, const std::string& label);

    // make this look like remote, optionally including trimming of tags and branches
    CopyStats pullAll(const DatabasePtr remote, bool trim = true);

    // make branch or tag on remote look like this; returns number of files transferred
    CopyStats push(const DatabasePtr remote, const std::string& label);

    // make remote look like this, optionally including trimming of tags and branches
    CopyStats pushAll(const DatabasePtr remote, bool trim = true);

    std::vector<unsigned int> GetPeriods() const
    {
        return GetTimeScheme().GetPeriods();
    }
    muuid::uuid GetFingerprint() const { return mFingerprint; }

    TagPtr GetTag(const std::string& tagName);

    // fetch the named tag; if tag does not exit, table will be false
    MetaDataTable GetTagMetaData(const std::string& tagName);

    size_t TotalNodeCount();

    DatabaseImp& GetImp() { return *this; }
    const DatabaseImp& GetImp() const { return *this; }

    void AddTag(TagImpPtr newTag);
    void RemoveTagInternal(TagImp* erasedTag);

    void AddBranch(BranchImpPtr newBranch);
    void RemoveBranchInternal(BranchImp* erasedBranch);

protected:
    muuid::uuid mFingerprint;
    nabu::UtcTimeScheme mTimeScheme;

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

    BranchImpPtr GetMainBranch();

    // find the initial version of all branches,
    // and flush the journals for each branch
    void InitializeBranches();

    // find the initial version of all tags
    void InitializeTags();

    // returns if database is initialized
    bool IsInitialized() const;
    // throws an exception if the database is not initialized
    void VerifyInitialized() const;

    // used by file-based recursion routines to track progress
    AsyncStatus mAsyncData;

private:
    DatabaseImp(const DatabaseImp&);
    void operator=(const DatabaseImp&);
};


typedef std::shared_ptr<DatabaseImp> DatabaseImpPtr;

} // end namespace

#endif
