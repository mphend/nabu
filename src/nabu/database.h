//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//

#ifndef GICM_NABU_DATABASE_H
#define GICM_NABU_DATABASE_H

#include <memory>
#include <string>

#include <mcor/url.h>

#include "access.h"
#include "exception.h"
#include "metadata_map.h"
#include "metakey.h"
#include "private_types.h"
#include "table_address.h"

namespace nabu
{

class Tag;
class Branch;
class DatabaseImp;

/** class Database
 *
 */
class Database
{
public:
    // note this is URL proper: it can be 'file://' as well as 'http://'
    Database(const cor::Url& url);
    virtual ~Database();

    std::string GetLiteral() const;

    const cor::Url& GetUrl() const { return mUrl; }
    virtual const std::string& GetInstanceName() const = 0;

    // this returns the full descriptive name of the database:
    //   URL + instance for a remote instance
    //   pathname for a concrete instance
    // This has no formal use, it is for logging, etc.
    virtual std::string GetDescriptiveLiteral() const = 0;

    // ---- Tags
    virtual void GetTags(std::set<std::string>& tags) = 0;
    // create the tag at given version; returns tag, and if new tag was created or existing tag
    // (with no change) if not
    virtual std::pair<bool, std::shared_ptr<Tag>> createTagAtVersion(const std::string& tagName,
        const Version& version,
        bool internal,
        const cor::TimeRange& limits = cor::TimeRange(cor::Time::NegativeInf(), cor::Time::PositiveInf())) = 0;
    // create the tag from source tag; returns tag, and if new tag was created or existing tag
    // (with no change) if not
    virtual std::pair<bool, std::shared_ptr<Tag>> createTagFromTag(const std::string& tagName,
        const std::string& sourceTagName,
        bool internal,
        const cor::TimeRange& limits = cor::TimeRange(cor::Time::NegativeInf(), cor::Time::PositiveInf())) = 0;
    // create the tag at head of branch; returns tag, and if new tag was created or existing tag
    // (with no change) if not
    virtual std::pair<bool, std::shared_ptr<Tag>> createTagOfBranchHead(const std::string& tagName,
       const std::string& branchName,
       bool internal,
       const cor::TimeRange& limits = cor::TimeRange(cor::Time::NegativeInf(), cor::Time::PositiveInf())) = 0;
    // return the given Tag; if no such tag exists, object will be false
    virtual std::shared_ptr<Tag> GetTag(const std::string& tagName) = 0;
    // delete the tag of the given name; returns whether tag was found.
    // This puts the root of the tag in the garbage, which will result
    // in all files unique to the tag being deleted.
    virtual bool DeleteTag(const std::string& tagName) = 0;
    bool DeleteTag(std::shared_ptr<Tag> tag);
    // remove all tags from this that are not in tagSet
    virtual CopyStats trimTags(const std::set<std::string>& tagSet) = 0;
    // remove all tags found in this that are not in source
    CopyStats trimTags(Database& source);

    // ---- Branches
    // returns null pointer if no such branch exists, unless flag is eCreate; returns true if new branch was created
    virtual std::pair<bool, std::shared_ptr<Branch>> getBranch(const std::string& branchName, BranchFlag flag = eExists) = 0;
    virtual std::shared_ptr<Branch> GetMain() = 0;
    virtual void GetBranches(std::set<std::string>& branches) = 0;
    // create a new branch; if a branch already exists by this name, it is returned
    virtual std::shared_ptr<Branch> CreateBranch(const std::string& newBranchName,
        const std::string& originBranch = MetaKey::MainBranch()) = 0;
    // create a new branch from a tag; if a branch already exists by this name, it is returned
    virtual std::shared_ptr<Branch> CreateBranchFromTag(const std::string& newBranchName,
        const std::string& tagName) = 0;
    virtual bool DeleteBranch(const std::string& branchName) = 0;
    bool DeleteBranch(std::shared_ptr<Branch> branch);
    // remove all branches from this that are not in branchSet
    virtual CopyStats trimBranches(const std::set<std::string>& branchSet) = 0;
    // remove all branches found in this that are not in source
    CopyStats trimBranches(Database& source);

    virtual bool VersionInUse(const TableAddress& nodeAddress) = 0;

    // filter out the versions in 'diffs' that are in use in this database,
    // returning only those that are missing.
    virtual void GetUnusedVersions(const TableAddress& ta, MetaDataMap diffs) = 0;

    // print the tree of branches and labels
    void PrintLabels(std::ostream& os);

    virtual void CopyFileTo(Database& destination,
                            const TableAddress& tableAddress,
                            FileType fileType) const;
    virtual void CopyFileFrom(const Database& source,
                              const TableAddress& tableAddress,
                              FileType fileType);
    virtual void WriteFile(const std::vector<unsigned char>& data,
                           const TableAddress& tableAddress,
                           FileType fileType) = 0;
    virtual void ReadFile(std::vector<unsigned char>& data,
                          const TableAddress& tableAddress,
                          FileType fileType) const = 0;

    // loads metaDataMap
    virtual bool GetMetadata(MetaDataMap metaDataMap, const TableAddress& ta) const = 0;
    virtual void PersistMetadata(MetaDataMap metaDataMap, const TableAddress& ta) const = 0;

    virtual std::vector<unsigned int> GetPeriods() const = 0;
    virtual muuid::uuid GetFingerprint() const = 0;

    // remove any labels that exist in this but not in source
    CopyStats trimLabels(Database& source);

    // Create an access of the given type on the branch
    virtual AccessPtr CreateAccess(const std::string& branchName,
                                   const cor::TimeRange& timeRange,
                                   AccessType type) = 0;
    // Create read access of a tag
    virtual AccessPtr CreateTagAccess(const std::string& tagName,
                               const cor::TimeRange& timeRange) = 0;

    virtual DatabaseImp& GetImp()
    {
        throw nabu::FatalException(GetUrl(), "GetImp() called on a non-concrete Database instance");
    }

    virtual const DatabaseImp& GetImp() const
    {
        throw nabu::FatalException(GetUrl(), "GetImp() called on a non-concrete Database instance");
    }

    // used for testing only; wait for garbage to empty
    virtual void WaitForGarbageEmpty() = 0;

protected:
    // note this is URL proper: it can be 'file://' as well as 'http://'
    const cor::Url mUrl;

private:
    Database(const Database&);
    void operator=(const Database&);
};

typedef std::shared_ptr<Database> DatabasePtr;

} // end namespace

#endif
